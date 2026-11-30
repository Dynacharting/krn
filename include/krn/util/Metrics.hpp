#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include "krn/util/Logger.hpp"

namespace krn {
namespace util {

// A very small, thread-safe in-process metrics registry.
// - Counters are "add-only" numbers.
// - Gauges are "set" numbers.
// Optional: can run a background reporter thread.
class MetricRegistry {
public:
  static MetricRegistry& instance() {
    static MetricRegistry inst;
    return inst;
  }

  MetricRegistry() = default;

  // Stop reporter on shutdown (best effort).
  ~MetricRegistry() { stopReporter(); }

  MetricRegistry(const MetricRegistry&)            = delete;
  MetricRegistry& operator=(const MetricRegistry&) = delete;
  MetricRegistry(MetricRegistry&&)                 = delete;
  MetricRegistry& operator=(MetricRegistry&&)      = delete;

  // Start/stop a background reporter that prints counters every N seconds.
  void startReporter(unsigned int intervalSeconds = 10) {
    if (intervalSeconds == 0) intervalSeconds = 1;

    std::lock_guard<std::mutex> lk(thrMu_);
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
      return; // already running

    thr_ = std::thread([this, intervalSeconds]() { reporterLoop(intervalSeconds); });
  }

  void stopReporter() {
    std::thread toJoin;
    {
      std::lock_guard<std::mutex> lk(thrMu_);
      if (!running_.load(std::memory_order_acquire)) return;
      // Signal stop under cvMu_ to prevent lost wake-up.
      {
        std::lock_guard<std::mutex> cvLk(cvMu_);
        running_.store(false, std::memory_order_release);
        cv_.notify_all();
      }
      if (thr_.joinable()) {
        toJoin = std::move(thr_);
      }
    }
    if (toJoin.joinable()) {
      toJoin.join();
    }
  }

  // Simple API: increment a named counter or set a gauge.
  void increment(const std::string& name, double v = 1.0) {
    std::lock_guard<std::mutex> lk(mu_);
    counters_[name] += v;
  }

  void setGauge(const std::string& name, double v) {
    std::lock_guard<std::mutex> lk(mu_);
    gauges_[name] = v;
  }

  // Snapshots (cheap copies) for debug/admin endpoints.
  std::unordered_map<std::string, double> snapshotCounters() const {
    std::lock_guard<std::mutex> lk(mu_);
    return counters_;
  }

  std::unordered_map<std::string, double> snapshotGauges() const {
    std::lock_guard<std::mutex> lk(mu_);
    return gauges_;
  }

private:
  void reporterLoop(unsigned int intervalSeconds) {
    while (running_.load(std::memory_order_acquire)) {
      std::unique_lock<std::mutex> lk(cvMu_);
      cv_.wait_for(lk, std::chrono::seconds(intervalSeconds), [this]() {
        return !running_.load(std::memory_order_acquire);
      });
      lk.unlock();
      if (!running_.load(std::memory_order_acquire)) break;

      // Report counters and gauges via Logger
      auto c = snapshotCounters();
      auto g = snapshotGauges();
      if (!c.empty() || !g.empty()) {
        std::vector<krn::util::Field> fields;
        for (const auto& [k, v] : c) fields.push_back({"c:" + k, std::to_string(static_cast<int64_t>(v))});
        for (const auto& [k, v] : g) fields.push_back({"g:" + k, std::to_string(v)});
        krn::util::logger().log(krn::util::LogLevel::Info, "metrics.report", fields);
      }
    }
  }

private:
  mutable std::mutex mu_;
  std::unordered_map<std::string, double> counters_;
  std::unordered_map<std::string, double> gauges_;

  std::mutex thrMu_;                 // protects thr_ start/stop
  std::mutex cvMu_;                  // protects cv_ wait predicate
  std::condition_variable cv_;       // signaled on stop for prompt shutdown
  std::atomic<bool> running_{false};
  std::thread thr_;
};

} // namespace util

// -----------------------------------------------------------------------------
// Optional convenience macros
// -----------------------------------------------------------------------------
#define KRN_METRIC_INC(name, d) ::krn::util::MetricRegistry::instance().increment((name), (d))
#define KRN_METRIC_HIT(name)    ::krn::util::MetricRegistry::instance().increment((name), 1.0)
#define KRN_METRIC_SET(name, v) ::krn::util::MetricRegistry::instance().setGauge((name), (v))

} // namespace krn

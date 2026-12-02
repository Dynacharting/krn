#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include "krn/nodes/INode.hpp"
#include "krn/AtomicStore.hpp"

namespace krn {

class AtomicAccessor final : public INode {
public:
  // ENC-1839 (chart-fill D-p, M4): whether a store value of a stream at an
  // event time is warm (Dispatcher::derivedWarmAt): a key an event computer
  // writes holds a partial-history value until the computers' declared
  // warm-up was ingested. The accessor cannot tell a computer's key from a raw
  // field's, so every sample waits for it (conservative: a fill may widen
  // further, never fill a cold value). Without a gate every sample is cold.
  using WarmGate = std::function<bool(const std::string&, std::int64_t)>;

  AtomicAccessor(std::string symbol,
                 std::string field,
                 AtomicStore* store,
                 std::shared_ptr<INode> downstream,
                 WarmGate derivedWarm = {});

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1335. See the contract on `INode::samplesAtClock`. This node's output
  // is read from the `AtomicStore` and has nothing to do with the value handed
  // to it, so the read must happen at the clock.
  bool samplesAtClock() const noexcept override { return true; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;

  // ENC-1841: the sample is taken as of the clock's event time, so the store
  // keeps this key's versions back as far as the clock asks.
  // Only an accessor a clock declared to reads as of a time; any other reads
  // the latest arrival, as before. Called at build, before any value.
  // ENC-1869: and the clock watches the key, so a timed write it never sees
  // as a clock value still re-samples the bars it changes.
  // ENC-1870: each declaration is withdrawn again by `shutdown`, so a torn-
  // down tree's history goes with it. One per call: a node two clocks bind
  // (a `Let` read through two `Ref`s) holds two.
  void declareAsOfLookback(const AsOfDemand& demand) override;
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override {
    if (!store_ || !asOf_.load(std::memory_order_acquire))
      return std::numeric_limits<std::int64_t>::max();
    return store_->asOfChangedUntil(symbol_, field_, sinceNs);
  }
  // ENC-1764: warmed up once its key has a value — the store's last value of
  // a field may be arbitrarily old, so no span or count can plan it.
  std::optional<bool> warmupSatisfied() const noexcept override;

private:
  std::string symbol_;
  std::string field_;
  AtomicStore* store_;
  WarmGate derivedWarm_;   // ENC-1839

  std::atomic<bool> stopping_{false};
  std::atomic<bool> asOf_{false};   // ENC-1841
  mutable std::mutex mx_;
  std::shared_ptr<INode> downstream_;
  // ENC-1870: under mx_; withdrawn at shutdown. ENC-1871: with each floor.
  std::vector<std::pair<std::int64_t, std::shared_ptr<const AsOfFloor>>> lookbacks_;
};

} // namespace krn

#include "krn/nodes/Responder.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"
#include <algorithm>
#include <cmath>
#include <limits>

using namespace krn::nodes;

namespace {

constexpr std::int64_t kNsPerMs = 1'000'000;

// The value of declared key `k` on `sv`, in the key's own units, or nothing
// (rule on the Responder class comment).
std::optional<krn::OutputKeyScalar> keyValueOf(const krn::OutputKey& k,
                                               const krn::StreamValue& sv) {
  const auto want = k.dtype == krn::OutputKey::Dtype::Int64
                      ? krn::OutputKeyScalar::Arm::Int64
                      : krn::OutputKeyScalar::Arm::Float64;
  for (const auto& kv : sv.keys) {
    if (kv.name != k.name) continue;
    if (kv.value.arm != want) return std::nullopt;
    if (want == krn::OutputKeyScalar::Arm::Float64 && !std::isfinite(kv.value.f64))
      return std::nullopt;
    return kv.value;
  }
  if (k.eventTime && sv.bucketStartMs != 0) {
    constexpr std::int64_t lim = std::numeric_limits<std::int64_t>::max() / kNsPerMs;
    if (sv.bucketStartMs > lim || sv.bucketStartMs < -lim) return std::nullopt;
    return krn::OutputKeyScalar::ofInt64(sv.bucketStartMs * kNsPerMs);
  }
  return std::nullopt;
}

} // namespace

Responder::Responder(SendFn send, krn::server::RequestKey key)
  : send_(std::move(send))
  , key_(std::move(key))
{}

void Responder::setOutputKeys(std::vector<OutputKey> keys) {
    outKeys_ = std::move(keys);
}

void Responder::onValue(const StreamValue& sv) {
    // Early-out on stopped_ is an optimization; correctness is guaranteed by
    // the mutex: if shutdown() races, the lock ensures we see send_==nullptr.
    if (stopped_.load(std::memory_order_acquire)) return;

    // Copy send_ under lock to avoid TOCTOU race with shutdown().
    SendFn fn;
    {
        std::lock_guard<std::mutex> lk(mx_);
        fn = send_;
    }
    if (!fn) return;

    // ENC-1762: stamp the stream's watermark (rule on the class comment).
    std::lock_guard<std::mutex> lk(sendMx_);
    StreamValue out = sv;
    Mark& m = marks_[sv.symbol];
    m.seen = std::max(m.seen, sv.eventTimeNs);
    if (m.seen > 0) m.last = std::max(m.seen, m.last + 1);
    out.watermarkNs = m.last;

    // ENC-1834: the full key tuple in the declared order, or nothing (rule on
    // the class comment).
    out.keys.clear();
    if (!outKeys_.empty()) {
        out.keys.reserve(outKeys_.size());
        for (const auto& k : outKeys_) {
            auto v = keyValueOf(k, sv);
            if (!v) {
                out.keys.clear();
                KRN_METRIC_HIT("responder.key_missing");
                if (!warnedMissing_.exchange(true, std::memory_order_relaxed))
                    krn::util::logger().log(krn::util::LogLevel::Warn,
                        "Responder: a declared output key has no value on this "
                        "output; it is sent with no keyValues (a join or Worker "
                        "does not carry a non-event-time key)",
                        { {"key", k.name}, {"streamKey", sv.symbol} });
                break;
            }
            out.keys.push_back(KeyValue{k.name, *v});
        }
    }

    try {
        fn(key_, out);
    } catch (const std::exception& ex) {
        krn::util::logger().log(krn::util::LogLevel::Error,
                                "Responder send failed",
                                { {"err", ex.what()} });
    }
}

void Responder::shutdown() noexcept {
    stopped_.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> lk(mx_);
    send_ = nullptr;
}

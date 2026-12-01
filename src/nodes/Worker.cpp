#include "krn/nodes/Worker.hpp"
#include "krn/util/Logger.hpp"

namespace krn {

Worker::Worker(Fn fn, std::shared_ptr<INode> downstream)
  : fn_(std::move(fn)), downstream_(std::move(downstream)) {}

void Worker::onValue(const StreamValue& sv) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by
  // the mutex: if shutdown() races, the lock ensures we see downstream_==nullptr.
  if (stopping_.load(std::memory_order_acquire)) return;

  ArgType out;
  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    // Cap distinct symbol count to prevent unbounded map growth from
    // pathological inputs (e.g. millions of unique symbol strings).
    if (acc_.find(sv.symbol) == acc_.end() && acc_.size() >= MAX_SYMBOLS) {
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "Worker: max symbols reached, dropping",
        {{"symbol", sv.symbol}});
      return;
    }
    auto& vec = acc_[sv.symbol];
    vec.push_back(sv.value);
    if (vec.size() > MAX_ACC) {
      vec.erase(vec.begin(), vec.begin() + static_cast<std::ptrdiff_t>(vec.size() - MAX_ACC));
    }
    try {
      out = fn_(Span<const ArgType>(vec.data(), vec.size()));
    } catch (const std::exception& ex) {
      // fn_ threw — pop the value we just pushed so the accumulator stays
      // consistent (the value was never processed).
      vec.pop_back();
      krn::util::logger().log(krn::util::LogLevel::Error,
                              "worker.fn_exception",
                              {{"symbol", sv.symbol}, {"err", ex.what()}});
      return;
    }
    ds = downstream_;
  }

  if (ds) {
    // ENC-1280: the emit is triggered by `sv`, so it belongs to `sv`'s
    // bucket even though the accumulator spans several inputs.
    ds->onValue(StreamValue{ sv.symbol, out, sv.bucketStartMs, sv.eventTimeNs });
  }
}

void Worker::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
  acc_.clear();
}

// ENC-1764: see Worker.hpp. Read on the replay thread between values.
std::optional<bool> Worker::warmupSatisfied() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  if (acc_.empty()) return false;
  for (const auto& [sym, vec] : acc_)
    if (vec.size() < MAX_ACC) return false;
  return true;
}

} // namespace krn

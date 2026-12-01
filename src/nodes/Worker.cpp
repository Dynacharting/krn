#include "krn/nodes/Worker.hpp"
#include "krn/util/Logger.hpp"

#include <cstddef>
#include <optional>
#include <utility>

namespace krn {

Worker::Worker(Fn fn, std::shared_ptr<INode> downstream)
  : fn_(std::move(fn)), downstream_(std::move(downstream)) {}

void Worker::onValue(const StreamValue& sv) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by
  // the mutex: if shutdown() races, the lock ensures we see downstream_==nullptr.
  if (stopping_.load(std::memory_order_acquire)) return;

  std::vector<StreamValue> outs;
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
    Acc& a = acc_[sv.symbol];
    const std::int64_t key = sv.bucketStartMs;

    // ENC-1840 (chart-fill D-g): where this value goes. Unkeyed: appended.
    // Keyed: it replaces the entry holding the same key (a re-sent bucket is a
    // newer view of it), else it is inserted in key order.
    std::size_t i = a.vals.size();
    std::optional<ArgType> replaced;   // the old view, to undo on a throw
    std::int64_t replacedEt = 0;
    if (key != 0) {
      bool found = false;
      for (std::size_t j = a.keys.size(); j > 0; --j) {
        if (a.keys[j - 1] == key) { i = j - 1; found = true; break; }
      }
      if (found) {
        replaced   = std::move(a.vals[i]);
        replacedEt = a.ets[i];
        a.vals[i]  = sv.value;
        a.ets[i]  = sv.eventTimeNs;
      } else {
        // Before every trailing entry with a later key. An unkeyed entry
        // (0) stops the walk: keys order only the keyed run they are in.
        while (i > 0 && a.keys[i - 1] > key) --i;
      }
    }
    if (!replaced) {
      a.vals.insert(a.vals.begin() + static_cast<std::ptrdiff_t>(i), sv.value);
      a.keys.insert(a.keys.begin() + static_cast<std::ptrdiff_t>(i), key);
      a.ets.insert(a.ets.begin() + static_cast<std::ptrdiff_t>(i), sv.eventTimeNs);
    }

    if (a.vals.size() > MAX_ACC) {
      const std::size_t drop = a.vals.size() - MAX_ACC;
      a.vals.erase(a.vals.begin(), a.vals.begin() + static_cast<std::ptrdiff_t>(drop));
      a.keys.erase(a.keys.begin(), a.keys.begin() + static_cast<std::ptrdiff_t>(drop));
      a.ets.erase(a.ets.begin(), a.ets.begin() + static_cast<std::ptrdiff_t>(drop));
      // The new value itself fell off the front (an old key inserted into a
      // full accumulator): no output's prefix holds it, so nothing changes.
      if (i < drop) return;
      i -= drop;
    }

    // Recompute this entry's output and, when it was not appended, every later
    // keyed entry's: their prefix changed with it. In key order, each under
    // its own key and event time — what the Worker emits for those keys had it
    // seen only this (newer) copy.
    try {
      for (std::size_t j = i; j < a.vals.size(); ++j) {
        if (j != i && a.keys[j] == 0) continue;   // an unkeyed output has no key to re-send
        ArgType out = fn_(Span<const ArgType>(a.vals.data(), j + 1));
        // ENC-1280: the emit belongs to its entry's bucket even though the
        // accumulator spans several inputs.
        outs.push_back(StreamValue{ sv.symbol, std::move(out), a.keys[j], a.ets[j] });
      }
    } catch (const std::exception& ex) {
      // fn_ threw — undo this value so the accumulator stays consistent (the
      // value was never processed).
      if (replaced) {
        a.vals[i] = std::move(*replaced);
        a.ets[i]  = replacedEt;
      } else {
        a.vals.erase(a.vals.begin() + static_cast<std::ptrdiff_t>(i));
        a.keys.erase(a.keys.begin() + static_cast<std::ptrdiff_t>(i));
        a.ets.erase(a.ets.begin() + static_cast<std::ptrdiff_t>(i));
      }
      krn::util::logger().log(krn::util::LogLevel::Error,
                              "worker.fn_exception",
                              {{"symbol", sv.symbol}, {"err", ex.what()}});
      return;
    }
    ds = downstream_;
  }

  if (ds)
    for (const auto& o : outs) ds->onValue(o);
}

void Worker::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
  acc_.clear();
}

} // namespace krn

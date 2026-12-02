#include "krn/nodes/Worker.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <cstddef>
#include <optional>
#include <utility>

namespace krn {

Worker::Worker(Fn fn, std::shared_ptr<INode> downstream, std::size_t resendKeys)
  : fn_(std::move(fn)), downstream_(std::move(downstream)),
    hold_(MAX_ACC + resendKeys) {}

std::size_t Worker::held(const std::string& symbol) const {
  std::lock_guard<std::mutex> lk(mx_);
  auto it = acc_.find(symbol);
  return it == acc_.end() ? 0 : it->second.vals.size();
}

void Worker::onValue(const StreamValue& sv) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by
  // the mutex: if shutdown() races, the lock ensures we see downstream_==nullptr.
  if (stopping_.load(std::memory_order_acquire)) return;

  std::vector<StreamValue> outs;
  std::shared_ptr<INode> ds;
  bool tooLate = false;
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
    bool replacedWarm = false;
    if (key != 0) {
      bool found = false;
      for (std::size_t j = a.keys.size(); j > 0; --j) {
        if (a.keys[j - 1] == key) { i = j - 1; found = true; break; }
      }
      if (found) {
        replaced   = std::move(a.vals[i]);
        replacedEt = a.ets[i];
        replacedWarm = a.warm[i] != 0;
        a.vals[i]  = sv.value;
        a.ets[i]  = sv.eventTimeNs;
        a.warm[i] = sv.warm ? 1 : 0;
      } else {
        // Before every trailing entry with a later key. An unkeyed entry
        // (0) stops the walk: keys order only the keyed run they are in.
        while (i > 0 && a.keys[i - 1] > key) --i;
      }
    }
    // A value whose output window reaches back past what was already trimmed
    // cannot be recomputed as the newer-only run would (that run still held
    // those entries). Only a re-send further back than MAX_ACC entries gets
    // here: drop it, loudly, rather than emit a miscounted view.
    if (a.trimmed && i + 1 < MAX_ACC) {
      if (replaced) {
        a.vals[i] = std::move(*replaced);
        a.ets[i]  = replacedEt;
        a.warm[i] = replacedWarm ? 1 : 0;
      }
      tooLate = true;
    }
    if (!tooLate && !replaced) {
      a.vals.insert(a.vals.begin() + static_cast<std::ptrdiff_t>(i), sv.value);
      a.keys.insert(a.keys.begin() + static_cast<std::ptrdiff_t>(i), key);
      a.ets.insert(a.ets.begin() + static_cast<std::ptrdiff_t>(i), sv.eventTimeNs);
      a.warm.insert(a.warm.begin() + static_cast<std::ptrdiff_t>(i),
                    static_cast<char>(sv.warm ? 1 : 0));
    }

    // Recompute this entry's output and, when it was not appended, every later
    // keyed entry's: their prefix changed with it. In key order, each under
    // its own key and event time — what the Worker emits for those keys had it
    // seen only this (newer) copy.
    // Each output runs over its own last MAX_ACC entries, as it did when it
    // was first emitted.
    if (!tooLate) try {
      for (std::size_t j = i; j < a.vals.size(); ++j) {
        if (j != i && a.keys[j] == 0) continue;   // an unkeyed output has no key to re-send
        const std::size_t from = (j + 1 > MAX_ACC) ? j + 1 - MAX_ACC : 0;
        ArgType out = fn_(Span<const ArgType>(a.vals.data() + from, j + 1 - from));
        // ENC-1280: the emit belongs to its entry's bucket even though the
        // accumulator spans several inputs.
        StreamValue o{ sv.symbol, std::move(out), a.keys[j], a.ets[j] };
        // ENC-1839 (D-p, M4): warm only when `fn_` ran over the window live
        // would have — MAX_ACC entries, every one of them warm. A shorter
        // window is cold: live held older entries this run never saw.
        o.warm = windowWarm(a, from, j + 1);
        outs.push_back(std::move(o));
      }
    } catch (const std::exception& ex) {
      // fn_ threw — undo this value so the accumulator stays consistent (the
      // value was never processed).
      if (replaced) {
        a.vals[i] = std::move(*replaced);
        a.ets[i]  = replacedEt;
        a.warm[i] = replacedWarm ? 1 : 0;
      } else {
        a.vals.erase(a.vals.begin() + static_cast<std::ptrdiff_t>(i));
        a.keys.erase(a.keys.begin() + static_cast<std::ptrdiff_t>(i));
        a.ets.erase(a.ets.begin() + static_cast<std::ptrdiff_t>(i));
        a.warm.erase(a.warm.begin() + static_cast<std::ptrdiff_t>(i));
      }
      krn::util::logger().log(krn::util::LogLevel::Error,
                              "worker.fn_exception",
                              {{"symbol", sv.symbol}, {"err", ex.what()}});
      return;
    }
    if (tooLate) {
      // fall through to the warning below, outside the lock
    } else {
      // Hold MAX_ACC entries of history behind every re-sendable one. Trim
      // only after the outputs are computed, so a throw above undoes cleanly.
      if (a.vals.size() > hold_) {
        const auto drop = static_cast<std::ptrdiff_t>(a.vals.size() - hold_);
        a.vals.erase(a.vals.begin(), a.vals.begin() + drop);
        a.keys.erase(a.keys.begin(), a.keys.begin() + drop);
        a.ets.erase(a.ets.begin(), a.ets.begin() + drop);
        a.warm.erase(a.warm.begin(), a.warm.begin() + drop);
        a.trimmed = true;
      }
      ds = downstream_;
    }
  }

  if (tooLate) {
    lateDropped_.fetch_add(1, std::memory_order_relaxed);
    krn::util::MetricRegistry::instance().increment("worker.late_dropped");
    if (!warnedLate_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "Worker: dropping a re-sent bucket older than its held history "
        "(past the declared lateness); counted in worker.late_dropped",
        {{"symbol", sv.symbol}});
    return;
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

bool Worker::windowWarm(const Acc& a, std::size_t from, std::size_t to) {
  if (to - from < MAX_ACC) return false;
  for (std::size_t k = from; k < to; ++k)
    if (!a.warm[k]) return false;
  return true;
}

// ENC-1764, ENC-1839: see Worker.hpp. Read on the replay thread between values.
// The next output's window is the newest MAX_ACC - 1 entries held plus the
// next value; it is warm (given a warm next value) when those entries are.
std::optional<bool> Worker::warmupSatisfied() const noexcept {
  std::lock_guard<std::mutex> lk(mx_);
  if (acc_.empty()) return false;
  for (const auto& [sym, a] : acc_) {
    const std::size_t n = a.vals.size();
    if (n + 1 < MAX_ACC) return false;
    for (std::size_t k = n + 1 - MAX_ACC; k < n; ++k)
      if (!a.warm[k]) return false;
  }
  return true;
}

} // namespace krn

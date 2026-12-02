#include "krn/nodes/TumblingWindow.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <algorithm>
#include <cstdint>
#include <utility>
#include <variant>

namespace krn {

namespace {

// File-local mirror of TreeBuilder.cpp's toDouble — that one lives in an
// anonymous namespace and isn't exported. Keep the variant cases identical
// (bool/int/double mapped numerically; vector cases drop to 0 since a
// TumblingWindow is fed scalar streams).
double toDouble(const ArgType& v) {
  return std::visit(
    [](auto&& x) -> double {
      using T = std::decay_t<decltype(x)>;
      if constexpr (std::is_same_v<T, bool>)        return x ? 1.0 : 0.0;
      else if constexpr (std::is_same_v<T, int>)    return static_cast<double>(x);
      else if constexpr (std::is_same_v<T, double>) return x;
      else                                          return 0.0;
    },
    v
  );
}

} // namespace

TumblingWindow::TumblingWindow(std::chrono::milliseconds period,
                               std::shared_ptr<INode> downstream,
                               std::chrono::milliseconds lateness)
  : periodMs_(period.count()), downstream_(std::move(downstream))
{
  late_.latenessNs = (lateness.count() < 0 ? period.count() : lateness.count())
                     * 1'000'000;
}

// Event-time order, arrival order among equal times: insert after every value
// whose time is <= this one. In-order data is a push_back. A keyed value first
// removes the earlier view of its key (see `SymBucket`).
void TumblingWindow::SymBucket::insert(double x, std::int64_t et, std::int64_t key,
                                       bool w) {
  if (key != 0) {
    for (std::size_t i = 0; i < keys.size(); ++i) {
      if (keys[i] != key) continue;
      vals.erase(vals.begin() + i);
      ts.erase(ts.begin() + i);
      keys.erase(keys.begin() + i);
      warm.erase(warm.begin() + i);
      break;
    }
  }
  if (ts.empty() || ts.back() <= et) {
    vals.push_back(x);
    ts.push_back(et);
    keys.push_back(key);
    warm.push_back(w ? 1 : 0);
  } else {
    const auto pos = std::upper_bound(ts.begin(), ts.end(), et) - ts.begin();
    vals.insert(vals.begin() + pos, x);
    ts.insert(ts.begin() + pos, et);
    keys.insert(keys.begin() + pos, key);
    warm.insert(warm.begin() + pos, static_cast<char>(w ? 1 : 0));
  }
  lastNs = ts.back();   // sorted by event time
}

bool TumblingWindow::SymBucket::allWarm() const {
  for (char w : warm)
    if (!w) return false;
  return true;
}

// ENC-1839: a bucket at or before the first one this window saw may have
// begun before the replay's first record, so its values may be a part of
// live's: cold. Every later bucket lies wholly after that first value.
bool TumblingWindow::bucketWarm(std::int64_t idx, const SymBucket& sb) const {
  return firstIdx_ && idx > *firstIdx_ && sb.allWarm();
}

void TumblingWindow::onValue(const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return;

  struct Emit {
    std::string         sym;
    std::vector<double> vec;
    std::int64_t        bucketStartMs;
    std::int64_t        eventTimeNs;
    bool                warm;
  };
  std::vector<Emit> emits;
  std::shared_ptr<INode> ds;

  // An untimed value (eventTimeNs == 0) has no place on an event-time grid:
  // it cannot say which bucket it belongs to, and nothing it carries can ever
  // close one. Buffering it would grow without bound on a feed that stamps no
  // time at all (every bucket stays open forever), so it is dropped — loudly,
  // once per window, so a source that forgot to stamp event time is visible.
  if (sv.eventTimeNs == 0) {
    if (!warnedUntimed_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "TumblingWindow: dropping values with no event time; the window runs "
        "on event time only (chart-fill D-f) — stamp Event::eventTimeNs at ingress",
        {{"symbol", sv.symbol}});
    return;
  }

  bool droppedLate = false;
  {
    std::lock_guard<std::mutex> lk(mx_);
    if (!downstream_) return;   // shut down

    const std::int64_t idx = eventtime::bucketIndex(sv.eventTimeNs, periodMs_);
    if (!firstIdx_) firstIdx_ = idx;   // ENC-1839: the first bucket is cold
    const bool inClosed = clock_.started && idx < clock_.bucket;

    if (inClosed) {
      // ENC-1823 (D-g): a value in a bucket the clock has passed updates THAT
      // bucket, which goes out again whole. Older than the declared lateness,
      // it cannot be placed correctly any more: drop it, never miscount it.
      if (!late_.accepts(sv.eventTimeNs)) {
        droppedLate = true;
      } else {
        // Accepted => idx >= oldestKept, so the bucket is kept (or was a
        // closed bucket with no data, which this value now opens).
        Bucket& b = closed_[idx];
        auto it = b.find(sv.symbol);
        if (it == b.end() && b.size() >= MAX_SYMBOLS) {
          krn::util::logger().log(krn::util::LogLevel::Warn,
            "TumblingWindow: max symbols reached, dropping",
            {{"symbol", sv.symbol}});
        } else {
          SymBucket& sb = (it == b.end()) ? b[sv.symbol] : it->second;
          sb.insert(toDouble(sv.value), sv.eventTimeNs, sv.bucketStartMs, sv.warm);
          ds = downstream_;
          emits.push_back(Emit{sv.symbol, sb.vals,
                               eventtime::bucketStartMs(idx, periodMs_), sb.lastNs,
                               bucketWarm(idx, sb)});
        }
      }
    } else {
      // 1. Does this value's event time close the open bucket? Close BEFORE
      //    buffering it: the arriving value belongs to the bucket it opens.
      //    Only the open bucket can hold anything, so however many boundaries
      //    the data skipped there is at most one bucket to emit.
      std::int64_t firstClosed = 0;
      const bool closes = clock_.advance(sv.eventTimeNs, periodMs_, firstClosed) > 0;
      late_.observe(sv.eventTimeNs);
      const std::int64_t oldestKept = late_.oldestKept(periodMs_);
      if (closes) {
        const std::int64_t startMs = eventtime::bucketStartMs(firstClosed, periodMs_);
        ds = downstream_;
        emits.reserve(acc_.size());
        for (auto& kv : acc_) {
          if (kv.second.vals.empty()) continue;   // empty bucket: no emit
          emits.push_back(Emit{kv.first, kv.second.vals, startMs, kv.second.lastNs,
                               bucketWarm(firstClosed, kv.second)});
        }
        // Keep the closed bucket only if a value can still reach it.
        if (firstClosed >= oldestKept) closed_[firstClosed] = std::move(acc_);
        acc_.clear();
      }
      // Forget every closed bucket that can no longer receive a value.
      closed_.erase(closed_.begin(), closed_.lower_bound(oldestKept));

      // 2. Buffer the value into the (now) open bucket. Refuse unbounded growth
      //    from pathological inputs (mirrors Worker's MAX_SYMBOLS guard).
      if (acc_.find(sv.symbol) == acc_.end() && acc_.size() >= MAX_SYMBOLS) {
        krn::util::logger().log(krn::util::LogLevel::Warn,
          "TumblingWindow: max symbols reached, dropping",
          {{"symbol", sv.symbol}});
      } else {
        acc_[sv.symbol].insert(toDouble(sv.value), sv.eventTimeNs, sv.bucketStartMs,
                               sv.warm);
      }
    }
  }

  if (droppedLate) {
    lateDropped_.fetch_add(1, std::memory_order_relaxed);
    krn::util::MetricRegistry::instance().increment("window.late_dropped");
    if (!warnedLate_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "TumblingWindow: dropping a value older than the declared lateness "
        "(latenessMs); counted in window.late_dropped",
        {{"symbol", sv.symbol}});
    return;
  }

  // 3. Emit with the lock released, so a re-entrant downstream (e.g. routed
  //    back into another TumblingWindow) can't deadlock.
  for (auto& e : emits) {
    try {
      ds->onValue(StreamValue{e.sym, ArgType{std::move(e.vec)}, e.bucketStartMs,
                              e.eventTimeNs, 0, {}, e.warm});
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Error,
        "TumblingWindow::onValue: downstream exception",
        {{"symbol", e.sym}, {"err", ex.what()}});
    }
  }
}

void TumblingWindow::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  // Drop downstream + buffers under the lock so any in-flight onValue racing
  // with shutdown sees no downstream, and the memory is released promptly.
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
  acc_.clear();
  closed_.clear();
}

} // namespace krn

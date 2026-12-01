#include "krn/nodes/TumblingWindow.hpp"
#include "krn/util/Logger.hpp"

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
                               std::shared_ptr<INode> downstream)
  : periodMs_(period.count()), downstream_(std::move(downstream))
{
}

void TumblingWindow::onValue(const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return;

  struct Emit {
    std::string         sym;
    std::vector<double> vec;
    std::int64_t        eventTimeNs;
  };
  std::vector<Emit> emits;
  std::shared_ptr<INode> ds;
  std::int64_t closedStartMs = 0;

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

  {
    std::lock_guard<std::mutex> lk(mx_);
    if (!downstream_) return;   // shut down

    // 1. Does this value's event time close the open bucket? Close BEFORE
    //    buffering it: the arriving value belongs to the bucket it opens.
    //    Only the open bucket can hold anything, so however many boundaries
    //    the data skipped there is at most one bucket to emit.
    std::int64_t firstClosed = 0;
    if (clock_.advance(sv.eventTimeNs, periodMs_, firstClosed) > 0) {
      closedStartMs = eventtime::bucketStartMs(firstClosed, periodMs_);
      ds = downstream_;
      emits.reserve(acc_.size());
      for (auto& kv : acc_) {
        if (kv.second.empty()) continue;   // empty bucket: no emit
        std::vector<double> out;
        out.swap(kv.second);               // move out, keep the entry
        std::int64_t et = 0;
        if (auto it = accEventNs_.find(kv.first); it != accEventNs_.end()) {
          et = it->second;
          it->second = 0;                  // the next bucket starts undated
        }
        emits.push_back(Emit{kv.first, std::move(out), et});
      }
    }

    // 2. Buffer the value into the (now) open bucket. Refuse unbounded growth
    //    from pathological inputs (mirrors Worker's MAX_SYMBOLS guard).
    if (acc_.find(sv.symbol) == acc_.end() && acc_.size() >= MAX_SYMBOLS) {
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "TumblingWindow: max symbols reached, dropping",
        {{"symbol", sv.symbol}});
    } else {
      acc_[sv.symbol].push_back(toDouble(sv.value));
      // ENC-1760: the bucket is as late as its latest event. `max`, not "last
      // arrived", so an out-of-order value cannot date the bucket backwards.
      auto& et = accEventNs_[sv.symbol];
      if (sv.eventTimeNs > et) et = sv.eventTimeNs;
    }
  }

  // 3. Emit the closed bucket with the lock released, so a re-entrant
  //    downstream (e.g. routed back into another TumblingWindow) can't
  //    deadlock.
  for (auto& e : emits) {
    try {
      ds->onValue(StreamValue{e.sym, ArgType{std::move(e.vec)}, closedStartMs,
                              e.eventTimeNs});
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
  accEventNs_.clear();
}

} // namespace krn

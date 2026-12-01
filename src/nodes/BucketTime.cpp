#include "krn/nodes/BucketTime.hpp"
#include "EventTimePulse.hpp"
#include "krn/util/Logger.hpp"

namespace krn {

BucketTime::BucketTime(std::chrono::milliseconds period, std::shared_ptr<INode> child)
  : periodMs_(period.count()),
    child_(std::move(child)),
    childSamplesAtClock_(child_ && child_->samplesAtClock())
{
}

// Same driver as `Interval::bindAtClock`; the one difference is the bucket
// stamp on each pulse.
std::function<void()> BucketTime::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};
  if (clock.eventTimeNs == 0) {
    // No event time, no clock movement (chart-fill D-f). Say so once, so a
    // source that forgot to stamp Event::eventTimeNs is not silent in silence.
    if (!warnedUntimed_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "BucketTime: input carries no event time; it runs on event time only "
        "(chart-fill D-f) — stamp Event::eventTimeNs at ingress",
        {{"symbol", clock.symbol}});
    return {};
  }
  std::int64_t first = 0, count = 0;
  {
    std::lock_guard<std::mutex> lk(mx_);
    count = clock_.advance(clock.eventTimeNs, periodMs_, first);
  }
  // Called inline on the ingress thread by a Listener / CompositeRoot, which
  // has no handler of its own: a child's bind must not throw into onTick.
  try {
    return eventtime::bindPulses(child_, childSamplesAtClock_, first, count,
                                 periodMs_, /*stampBucket=*/true,
                                 clock.eventTimeNs);
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "BucketTime::bindAtClock: child exception", {{"err", ex.what()}});
    return {};
  }
}

void BucketTime::onValue(const StreamValue& sv) {
  try {
    if (auto deliver = bindAtClock(sv)) deliver();
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "BucketTime::onValue: child exception", {{"err", ex.what()}});
  }
}

void BucketTime::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
}

} // namespace krn

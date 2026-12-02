#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/EventTimeSampler.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <stdexcept>

namespace krn {

BucketTime::BucketTime(std::chrono::milliseconds period, std::shared_ptr<INode> child,
                       bool ownsChild, std::chrono::milliseconds lateness)
  : periodMs_(period.count()),
    child_(std::move(child)),
    childSamplesAtClock_(child_ && child_->samplesAtClock()),
    ownsChild_(ownsChild),
    sampler_(periodMs_, /*stampBucket=*/true,
             lateness.count() < 0 ? period.count() : lateness.count())
{
  // A timer (or a clock hop binding one) on the bind path would be re-bound
  // on every value with only the latest bind kept: its pulses would be lost
  // and the tree would emit nothing. Refuse it at build time instead.
  if (childSamplesAtClock_ && child_->bindAdvancesClock())
    throw std::invalid_argument("BucketTime: its child is sampled at the clock but is "
      "itself an event-time timer (Interval/BucketTime, directly or through a "
      "join's input) — nest one timer only; bucket once");
  // ENC-1841 (chart-fill D-g): every sample is taken as of an event time no
  // older than the newest seen minus the lateness (an accepted straggler's
  // own time, or the open bucket's last event), so the pull child must keep
  // that much history to answer as of it.
  if (childSamplesAtClock_)
    child_->declareAsOfLookback(
        (lateness.count() < 0 ? period.count() : lateness.count()) * 1'000'000);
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
  // Called inline on the ingress thread by a Listener / CompositeRoot, which
  // has no handler of its own: the sampler never lets a child's bind throw
  // into onTick.
  std::string err;
  bool dropped = false;
  auto closed = sampler_.onClock(child_, childSamplesAtClock_, clock.eventTimeNs, err,
                                 &dropped);
  if (dropped) {
    // ENC-1823: older than the declared lateness — it can no longer be placed
    // in its own bucket, and it must never be counted in the open one.
    lateDropped_.fetch_add(1, std::memory_order_relaxed);
    krn::util::MetricRegistry::instance().increment("window.late_dropped");
    if (!warnedLate_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "BucketTime: dropping a value older than the declared lateness "
        "(latenessMs); counted in window.late_dropped",
        {{"symbol", clock.symbol}});
  }
  if (!err.empty())
    krn::util::logger().log(krn::util::LogLevel::Error,
      "BucketTime::bindAtClock: child exception", {{"err", err}});
  return closed;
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
  sampler_.reset();
  if (ownsChild_ && child_) child_->shutdown();
}

} // namespace krn

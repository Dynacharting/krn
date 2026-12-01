#include "krn/nodes/Interval.hpp"
#include "krn/nodes/EventTimeSampler.hpp"
#include "krn/util/Logger.hpp"

#include <stdexcept>

namespace krn {

Interval::Interval(std::chrono::milliseconds period, std::shared_ptr<INode> child,
                   bool ownsChild)
  : periodMs_(period.count()),
    child_(std::move(child)),
    childSamplesAtClock_(child_ && child_->samplesAtClock()),
    ownsChild_(ownsChild),
    sampler_(periodMs_, /*stampBucket=*/false)
{
  // A timer (or a clock hop binding one) on the bind path would be re-bound
  // on every value with only the latest bind kept: its pulses would be lost
  // and the tree would emit nothing. Refuse it at build time instead.
  if (childSamplesAtClock_ && child_->bindAdvancesClock())
    throw std::invalid_argument("Interval: its child is sampled at the clock but is "
      "itself an event-time timer (Interval/BucketTime, directly or through a "
      "join's input) — nest one timer only; bucket once");
}

// The clock advances HERE, on whichever thread delivers the value: the clock's
// own when the child samples at the clock (Listener / CompositeRoot call
// `bindAtClock`), the executor's otherwise (they call `onValue`). One instance
// only ever takes one of the two paths, because `samplesAtClock()` is fixed at
// construction.
std::function<void()> Interval::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};
  if (clock.eventTimeNs == 0) {
    // No event time, no clock movement (chart-fill D-f). Say so once, so a
    // source that forgot to stamp Event::eventTimeNs is not silent in silence.
    if (!warnedUntimed_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "Interval: input carries no event time; it runs on event time only "
        "(chart-fill D-f) — stamp Event::eventTimeNs at ingress",
        {{"symbol", clock.symbol}});
    return {};
  }
  // Called inline on the ingress thread by a Listener / CompositeRoot, which
  // has no handler of its own: the sampler never lets a child's bind throw
  // into onTick.
  std::string err;
  auto closed = sampler_.onClock(child_, childSamplesAtClock_, clock.eventTimeNs, err);
  if (!err.empty())
    krn::util::logger().log(krn::util::LogLevel::Error,
      "Interval::bindAtClock: child exception", {{"err", err}});
  return closed;
}

void Interval::onValue(const StreamValue& sv) {
  try {
    if (auto deliver = bindAtClock(sv)) deliver();
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Error,
      "Interval::onValue: child exception", {{"err", ex.what()}});
  }
}

void Interval::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  sampler_.reset();
  if (ownsChild_ && child_) child_->shutdown();
}

} // namespace krn

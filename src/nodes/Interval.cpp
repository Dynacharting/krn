#include "krn/nodes/Interval.hpp"
#include "EventTimePulse.hpp"
#include "krn/util/Logger.hpp"

namespace krn {

Interval::Interval(std::chrono::milliseconds period, std::shared_ptr<INode> child)
  : periodMs_(period.count()),
    child_(std::move(child)),
    childSamplesAtClock_(child_ && child_->samplesAtClock())
{
}

// The clock advances HERE, on whichever thread delivers the value: the clock's
// own when the child samples at the clock (Listener / CompositeRoot call
// `bindAtClock`), the executor's otherwise (they call `onValue`). One instance
// only ever takes one of the two paths, because `samplesAtClock()` is fixed at
// construction.
std::function<void()> Interval::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};
  std::int64_t first = 0, count = 0;
  {
    std::lock_guard<std::mutex> lk(mx_);
    eventtime::PulseClock pc{started_, bucket_};
    count     = pc.advance(clock.eventTimeNs, periodMs_, first);
    started_  = pc.started;
    bucket_   = pc.bucket;
  }
  return eventtime::bindPulses(child_, childSamplesAtClock_, first, count,
                               periodMs_, /*stampBucket=*/false,
                               clock.eventTimeNs);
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
}

} // namespace krn

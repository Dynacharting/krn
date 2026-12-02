#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/EventTimeSampler.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <stdexcept>
#include <string>

namespace krn {

// ENC-1869. The store calls it on the writer's thread with its own lock
// released. `owner_` is cleared under `mx_` by the destructor, which therefore
// waits out a call in flight.
class BucketTime::Watcher final : public AsOfWatcher {
public:
  explicit Watcher(BucketTime* owner) : owner_(owner) {}
  void onVersionWritten(std::int64_t eventTimeNs) override {
    std::lock_guard<std::mutex> lk(mx_);
    if (owner_) owner_->onSampledWrite(eventTimeNs);
  }
  void detach() noexcept {
    std::lock_guard<std::mutex> lk(mx_);
    owner_ = nullptr;
  }
private:
  std::mutex mx_;
  BucketTime* owner_;
};

BucketTime::~BucketTime() {
  if (watcher_) watcher_->detach();
}

// One counter and one warning for every late drop, whichever path found it.
void BucketTime::countLateDrop(const std::string& symbol, std::int64_t eventTimeNs) {
  lateDropped_.fetch_add(1, std::memory_order_relaxed);
  krn::util::MetricRegistry::instance().increment("window.late_dropped");
  if (!warnedLate_.exchange(true, std::memory_order_relaxed))
    krn::util::logger().log(krn::util::LogLevel::Warn,
      "BucketTime: dropping a value older than the declared lateness "
      "(latenessMs); counted in window.late_dropped",
      {{"symbol", symbol}, {"eventTimeNs", std::to_string(eventTimeNs)}});
}

void BucketTime::onSampledWrite(std::int64_t eventTimeNs) {
  if (stopping_.load(std::memory_order_acquire)) return;
  std::string err;
  bool dropped = false;
  sampler_.onSampledWrite(child_, eventTimeNs, err, &dropped);
  // ENC-1872: a write whose own bar is no longer kept — the same drop, the
  // same counter, as a clock value past the bound.
  if (dropped) countLateDrop("(sampled write)", eventTimeNs);
  if (!err.empty())
    krn::util::logger().log(krn::util::LogLevel::Error,
      "BucketTime: child exception re-sampling for a late write", {{"err", err}});
}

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
  // ENC-1869: and watch what it reads, so a late write the clock never sees
  // (a quote-only straggler, another symbol's key) still re-samples bars.
  // ENC-1871: the history is kept back from THIS clock (its floor: the start
  // of the oldest bar it may still re-send), not from the read key's own
  // newest version, which may run ahead of the clock by any amount.
  if (childSamplesAtClock_) {
    watcher_ = std::make_shared<Watcher>(this);
    auto floor = std::make_shared<AsOfFloor>();
    sampler_.setFloor(floor);
    try {
      child_->declareAsOfLookback(AsOfDemand{
          (lateness.count() < 0 ? period.count() : lateness.count()) * 1'000'000,
          watcher_, std::move(floor)});
    } catch (...) {
      // A partial declaration may have handed the watcher to someone who keeps
      // it strongly (GroupSplit, for children built later). This object never
      // finishes constructing, so its destructor will not detach: do it here.
      watcher_->detach();
      throw;
    }
  }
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
  // ENC-1823: older than the declared lateness — it can no longer be placed
  // in its own bucket, and it must never be counted in the open one.
  if (dropped) countLateDrop(clock.symbol, clock.eventTimeNs);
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

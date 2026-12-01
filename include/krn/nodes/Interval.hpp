#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"

namespace krn {

// Periodic pulse source on EVENT time (ENC-1761, SPEC
// specs/2026-12-01-chart-fill D-f: "`Interval` fires every N seconds of event
// time. That makes it deterministic and fillable.").
//
// It reads no clock and owns no thread. Its upstream — the head `Listener`, or
// a fan-in's clock — is what moves time forward: every value that arrives
// carries the data's own `eventTimeNs`, and each epoch-aligned multiple of
// `period` that the data's time reaches fires one pulse into `child`. A gap in
// the data that spans k boundaries fires k pulses when the next value proves
// the time has passed — the pulses the wall clock would have fired over the
// gap, now fired by the data. Nothing fires before the first timed value, and
// nothing fires during a quiet stretch: closing quiet time is a data question
// (join a time-message or heartbeat source), not a timer's (D-f, P1).
//
// THE GRID IS EPOCH-ALIGNED, not "period after the first value". A grid
// anchored on the first value would move with wherever a replay began, so a
// fill and the live run would pulse at different instants on the same data;
// aligned to the epoch, they cannot. That makes `Interval`'s pulses the same
// instants as `BucketTime`'s; the one difference is that a `BucketTime` pulse
// carries the identity of the bucket it closed, and an `Interval` pulse does
// not (`bucketStartMs` 0, as before).
//
// Every pulse carries the event time of the value that fired it (ENC-1760's
// rule for a step triggered by an input). A value with no event time (0)
// carries no time and moves nothing; a value older than the clock does not
// move it backwards.
//
// SAMPLING AT THE CLOCK (ENC-1335). The canonical child is an
// `AtomicAccessor`, which reads the store; it must read it on the clock's
// thread, where the store is coherent with the value that fired the pulse. So
// this node is a clock hop like `TreeBuilder`'s `CompositeRoot`: it answers
// `samplesAtClock()` with its child's answer, and `bindAtClock` advances the
// clock and binds the child's sample for each pulse right there. The only work
// it adds on the clock's thread is the boundary arithmetic.
class Interval final : public INode {
public:
  Interval(std::chrono::milliseconds period, std::shared_ptr<INode> child);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  bool samplesAtClock() const noexcept override { return childSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;

private:
  const std::int64_t periodMs_;
  const std::shared_ptr<INode> child_;
  const bool childSamplesAtClock_;

  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};
  std::mutex mx_;                    // guards clock_
  eventtime::BucketClock clock_;
};

} // namespace krn

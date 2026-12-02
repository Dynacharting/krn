#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/EventTimeSampler.hpp"
#include "krn/nodes/INode.hpp"

namespace krn {

// Periodic pulse source on EVENT time (ENC-1761, SPEC
// specs/2026-12-01-chart-fill D-f: "`Interval` fires every N seconds of event
// time. That makes it deterministic and fillable.").
//
// It reads no clock and owns no thread. Its upstream — the head `Listener`, or
// a fan-in's clock — is what moves time forward: every value that arrives
// carries the data's own `eventTimeNs`, which places it in an epoch-aligned
// `period` bucket. ONE PULSE PER BUCKET THAT HAD DATA, sampled as of that
// bucket's last value and delivered when a later value proves the bucket is
// over (Nick's ruling, 2026-12-01). So a bar never shows a value from after its
// own bucket, and a gap of k boundaries fires one pulse, not k: the empty
// buckets fire nothing, exactly as `TumblingWindow` emits nothing for them.
// Flat bars across a quiet stretch, and closing a quiet final bucket, are a
// data question (join a time-message or heartbeat source), not a timer's
// (D-f, P1). Nothing fires before the second bucket's first value.
//
// THE GRID IS EPOCH-ALIGNED, not "period after the first value". A grid
// anchored on the first value would move with wherever a replay began, so a
// fill and the live run would pulse at different instants on the same data;
// aligned to the epoch, they cannot. That makes `Interval`'s pulses the same
// instants as `BucketTime`'s; the one difference is that a `BucketTime` pulse
// carries the identity of the bucket it closed, and an `Interval` pulse does
// not (`bucketStartMs` 0, as before).
//
// Every pulse carries the latest event time of the bucket it reports (the
// data it sampled; ENC-1760's rule). A value with no event time (0) is
// dropped with one warning; a value older than the clock joins the open bucket
// and does not move the clock backwards.
//
// SAMPLING AT THE CLOCK (ENC-1335). The canonical child is an
// `AtomicAccessor`, which reads the store; it must read it on the clock's
// thread, where the store is coherent with the value being sampled. So this
// node is a clock hop like `TreeBuilder`'s `CompositeRoot`: it answers
// `samplesAtClock()` with its child's answer, and `bindAtClock` binds the
// child's sample for EVERY value right there, keeping the latest as the open
// bucket's pending pulse (`eventtime::BucketSampler`). That is one store read
// per value rather than per period — the price of no look-ahead. That holds
// on the clock's thread; a timer fed by a push node in a pooled session is
// clocked on the executor and samples whatever the store holds then.
//
// AS OF THE OPEN BAR'S LAST EVENT (ENC-1883, chart-fill D-f / D-g; the same
// rule as `BucketTime`'s ENC-1841 option B). Each sample reads its pull child
// as of the bar's last event time, not the latest arrival, so a field that
// runs ahead of this clock (another symbol's) is never read ahead of the bar,
// and live equals a fill replaying in event-time order. The constructor
// declares it (`AsOfDemand::floor`); the floor is the open bar's last event,
// since with no lateness nothing older is sampled again. A version the store
// could not keep answers unknown (counted, `store.asof_unknown_reads`), never
// a later value (ENC-1871). That covers what the store versions by event
// time: raw fields, builtin atomics and (ENC-1843) computer-written keys — a
// computer that does not write by event time is refused while an as-of reader
// exists. Provider keys (`ob.*`) are asked as of the same time when the
// provider registered an as-of resolve (ENC-1844), as for `BucketTime`; a
// provider without one still answers from its live state.
//
// A LATE WRITE TO A READ KEY RE-TAKES THE OPEN BAR (ENC-1885). The pull
// child's keys are watched in the store (`AsOfDemand::watcher`), so a timed
// write at or before the open bar's last event that arrives after that bar's
// last sample — another symbol's key on a second feed connection, say — re-takes
// the open bar's pending sample as of its last event, as a fill replaying in
// event-time order would have read it. It moves no clock and fires nothing.
// There is NO lateness and NO re-send of a closed bar (SPEC §2.7 B2 refuses
// `latenessMs` here): an `Interval` pulse is unkeyed (M2, ENC-1857), so a
// re-sent bar would have no key to replace under and would be counted twice
// downstream. THE KNOWN LIMIT: a write that arrives after its bar has CLOSED
// leaves that bar with the earlier value it was sent with — earlier than a
// fill, never later. Use `BucketTime` (keyed, with a declared lateness) where
// revisions matter.
//
// A provider key (`ob.*`) read BESIDE a watched key (a `Tee` child) is asked
// as of the bar's last event on a re-take too (ENC-1844): the re-take runs on
// the late writer's thread, and with two ingress threads the clock symbol's
// next tick may already have moved the provider's live state. That closes
// the window for both timers (`BucketTime` had it since ENC-1869) for a
// provider with an as-of resolve; one without still reads its live state
// there. Pinned by AsOfProviderTest's re-take cases.
//
// ONE TIMER PER BIND PATH. A child that is itself a timer, or a join that binds
// one, would be re-bound on every value with only the latest bind kept, losing
// its pulses; the constructor refuses it (`INode::bindAdvancesClock`).
class Interval final : public INode {
public:
  // `ownsChild`: the child is a subtree this node was built with (a JSON
  // "child"), so `shutdown()` shuts it down too — it may hold Listeners
  // subscribed to the Dispatcher. False for a pipeline's downstream, which
  // its builder tears down.
  Interval(std::chrono::milliseconds period, std::shared_ptr<INode> child,
           bool ownsChild = false);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  bool samplesAtClock() const noexcept override { return childSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  bool bindAdvancesClock() const noexcept override { return true; }
  // ENC-1854: a value only moves the clock; a bucket is handed on later.
  bool withholdsValue() const noexcept override { return true; }

  ~Interval() override;

private:
  // ENC-1885: the store's handle on this clock (held weakly there); the
  // destructor detaches it before the sampler goes.
  void onSampledWrite(std::int64_t eventTimeNs);
  std::shared_ptr<eventtime::SampledWriteWatcher> watcher_;

  const std::int64_t periodMs_;
  const std::shared_ptr<INode> child_;
  const bool childSamplesAtClock_;
  const bool ownsChild_;

  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};
  eventtime::BucketSampler sampler_;   // the clock and the open bucket's sample
};

} // namespace krn

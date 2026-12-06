#pragma once
// The shared body of the two event-time pulse sources,
// `Interval` and `BucketTime` (ENC-1761). One copy, so the two cannot drift on
// when a bucket fires, what its pulse samples, or how it reaches the child.

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <exception>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "krn/StreamValue.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"

namespace krn::eventtime {

// ONE PULSE PER BUCKET THAT HAD DATA, SAMPLED AT THAT BUCKET'S LAST DATA
// (ENC-1761; Nick's ruling on the gap question, 2026-12-01).
//
// Every timed value re-binds the bucket's pending pulse: a pull child (an
// `AtomicAccessor`) is sampled NOW, on the clock's thread, where the store is
// coherent with that value (ENC-1335); a push child gets its `onValue`
// deferred into the closure. The pending pulse is delivered when a later
// value proves the bucket is over — and that value only re-binds the NEXT
// bucket's pending pulse after the old one has been handed out, so a bar never
// shows a price from after its own bucket (no look-ahead).
//
// A gap of k boundaries fires ONE pulse — the bucket that had data. The empty
// buckets fire nothing, as `TumblingWindow` emits nothing for them; flat bars
// across a quiet stretch come from joining a heartbeat source (gaps are data
// problems first). So the work per value is bounded whatever the jump.
//
// The pulse carries the bucket's latest event time and, when `stampBucket`,
// that bucket's start (`bucketStartMs`). Untimed values never reach `onClock`.
//
// A VALUE OLDER THAN THE CLOCK. With a lateness bound (`BucketTime`, ENC-1823,
// chart-fill D-g; the rule is `eventtime::Lateness`): a value in the open
// bucket re-samples it as before, and a value in a CLOSED bucket updates THAT
// bucket. For a PUSH child: if it is the bucket's latest event, the bucket
// fires again at once with its own `bucketStartMs`; otherwise nothing fires.
// For a PULL child every pulse is sampled AS OF its bucket's last event time
// (ENC-1841, Nick's option B: live equals the fill): the store keeps a
// declared key's versions by event time, and the straggler changes that answer
// for every bar whose last event is at or after it. So its own bucket and
// every later kept closed bucket fire again, oldest first, each sampled as of
// its own last event, and the open bucket's pending sample is re-taken as of
// its own (see `onLate`). That holds for raw fields (ENC-1841), builtin
// atomics (ENC-1842), computer keys (ENC-1843) and provider keys with an as-of
// resolve (ENC-1844). So ENC-1823's second known limit — a re-fired bar
// reading a field newer than itself, and a straggler's field leaking into the
// open bar — is retired for those; the end-to-end gate is
// `tests/dispatch/LiveEqualsFillGateTest.cpp` (ENC-1845). Still not covered: a
// provider without an as-of resolve (read live), and a provider whose state
// changes at a past time without a store write or clock value (it re-fires no
// bar by itself; `AtomicProviderRegistry.hpp`). A late write
// to a sampled key that
// never reaches the clock takes the same re-sample through the store's
// watcher (`onSampledWrite`, ENC-1869); its closed bars ride the clock's next
// value.
// A value older than the bound is
// dropped and counted — on either path: a clock value older than the cutoff,
// or a sampled write whose own bucket is older than every kept bar (ENC-1872). Without a bound (`Interval`, which stamps no bucket and
// so has no key to re-emit under) a late value joins the open bucket, as
// before ENC-1823, and a late sampled write re-takes only the open bar's
// pending sample (ENC-1885): no closed bar is kept or re-sent.

// ENC-1869 / ENC-1885: a timer's handle in the store, which holds it weakly
// and calls it on the writer's thread with its own lock released. The owner
// detaches it in its destructor (and on a failed construction); `detach()`
// takes the same lock as a call, so it waits out a call in flight and no call
// starts after it. One copy for `BucketTime` and `Interval`.
class SampledWriteWatcher final : public AsOfWatcher {
public:
  explicit SampledWriteWatcher(std::function<void(std::int64_t)> onWrite)
    : onWrite_(std::move(onWrite)) {}
  void onVersionWritten(std::int64_t eventTimeNs) override {
    std::lock_guard<std::mutex> lk(mx_);
    if (onWrite_) onWrite_(eventTimeNs);
  }
  void detach() noexcept {
    std::lock_guard<std::mutex> lk(mx_);
    onWrite_ = nullptr;
  }
private:
  std::mutex mx_;
  std::function<void(std::int64_t)> onWrite_;
};

class BucketSampler {
public:
  // `latenessMs < 0`: no lateness handling (a late value joins the open
  // bucket). `>= 0`: the declared bound (ENC-1823).
  // `offsetMs` (ENC-1911): the grid's declared additive offset, any value;
  // normalized here into [0, periodMs). 0 is the natural epoch alignment.
  BucketSampler(std::int64_t periodMs, bool stampBucket,
                std::int64_t latenessMs = -1,
                std::int64_t offsetMs = 0) noexcept
    : periodMs_(periodMs), offsetMs_(normalizeOffsetMs(offsetMs, periodMs)),
      stampBucket_(stampBucket), keepsLate_(latenessMs >= 0) {
    late_.latenessNs = keepsLate_ ? latenessMs * 1'000'000 : 0;
  }

  // Returns the closed bucket's delivery when `eventTimeNs` crossed a
  // boundary, else empty. Never throws: a child's bind that throws (it runs
  // inline on the ingress thread) sets `bindError` and leaves the open bucket
  // with no new sample, and the closed bucket is still handed out.
  std::function<void()> onClock(const std::shared_ptr<INode>& child,
                                bool childSamplesAtClock,
                                std::int64_t eventTimeNs,
                                bool clockWarm,
                                std::string& bindError,
                                bool* droppedLate = nullptr) {
    if (!child || eventTimeNs == 0 || periodMs_ <= 0) return {};
    std::lock_guard<std::mutex> lk(mx_);
    if (stopped_) return {};   // nothing binds or fires after reset()
    // ENC-1839: the first bucket this clock sees, and every older one, is
    // cold: data before the replay's first record may have belonged to it.
    if (!firstIdx_) firstIdx_ = bucketIndex(eventTimeNs, periodMs_, offsetMs_);

    // ENC-1823: a value in a bucket the clock has passed.
    if (keepsLate_ && clock_.started &&
        bucketIndex(eventTimeNs, periodMs_, offsetMs_) < clock_.bucket)
      return onLate(child, childSamplesAtClock, eventTimeNs, clockWarm, bindError,
                    droppedLate);

    // ENC-1869: bars re-sampled for a write the clock never saw ride this
    // clock value, ahead of anything it closes (they are older buckets).
    std::vector<std::function<void()>> steps = takeRefires();
    std::int64_t firstClosed = 0;
    if (clock_.advance(eventTimeNs, periodMs_, firstClosed, offsetMs_) > 0) {
      if (pending_) steps.push_back(std::move(pending_));
      pending_ = nullptr;
      if (keepsLate_) {
        closedLastNs_[firstClosed] = bucketEventNs_;
        closedWarm_[firstClosed]   = bucketWarm_;
      }
      bucketEventNs_ = 0;
      bucketWarm_    = true;
    }
    bucketWarm_ = bucketWarm_ && clockWarm;
    std::function<void()> closed = sequence(std::move(steps));
    if (keepsLate_) {
      late_.observe(eventTimeNs);
      // Forget every closed bucket that can no longer receive a value.
      const std::int64_t oldest = late_.oldestKept(periodMs_, offsetMs_);
      closedLastNs_.erase(closedLastNs_.begin(), closedLastNs_.lower_bound(oldest));
      closedWarm_.erase(closedWarm_.begin(), closedWarm_.lower_bound(oldest));
      // ENC-1871: and tell the store how far back this clock can still ask.
      // Every sample from here on is as of an accepted straggler's time (at
      // or after the cutoff), the open bar's last event (likewise), or a kept
      // closed bar's last event — at or after the cutoff too, except the
      // oldest kept bar's, which may lie before it in the cutoff's own
      // bucket (a later bar's start is past the cutoff). That last event only
      // grows, and a kept empty bar's first value is an accepted one, so the
      // floor is monotone. Published after the erase, so it never passes a
      // time this clock may still sample.
      if (floor_) {
        std::int64_t floorNs = late_.cutoffNs();
        for (const auto& [idx, lastNs] : closedLastNs_) {
          (void)idx;
          if (lastNs == 0) continue;   // a kept bar with no data yet
          floorNs = std::min(floorNs, lastNs);
          break;                       // later bars' last events are later
        }
        floor_->advanceTo(floorNs);
      }
    }
    bucketEventNs_ = std::max(bucketEventNs_, eventTimeNs);
    // ENC-1883: with no lateness (`Interval`) every sample from here on is as
    // of the open bar's last event or a later bar's: a value older than the
    // clock joins the open bar without moving its last event, and a new bar's
    // last event is past the old one's. So that last event is the floor, and
    // it only grows. Published before the bind, which reads as of it exactly.
    if (floor_ && !keepsLate_) floor_->advanceTo(bucketEventNs_);
    StreamValue pulse{"", 0.0,
                      stampBucket_ ? bucketStartMs(clock_.bucket, periodMs_, offsetMs_) : 0,
                      bucketEventNs_, 0, {}, pulseWarm(clock_.bucket, bucketWarm_)};
    // Bound under the lock so two clock calls cannot leave an older sample
    // pending. The child is a leaf read (or a deferred push): it never calls
    // back into this node.
    try {
      if (childSamplesAtClock) {
        pending_ = child->bindAtClock(pulse);
      } else {
        pending_ = [c = child, p = std::move(pulse)]() { c->onValue(p); };
      }
    } catch (const std::exception& ex) {
      bindError = ex.what();
    } catch (...) {
      bindError = "unknown exception";
    }
    return closed;
  }

  // Shut down: drop the open bucket's sample (a quiet final bucket never
  // fires) and refuse every later clock, including one already past its
  // owner's stopping check.
  void reset() noexcept {
    std::lock_guard<std::mutex> lk(mx_);
    stopped_ = true;
    pending_ = nullptr;
    closedLastNs_.clear();
    closedWarm_.clear();
    refires_.clear();
  }

  // ENC-1869: a timed write at `eventTimeNs` to a key the pull child reads,
  // reported by the store (`AsOfWatcher`) — including one the clock never
  // sees as a value, such as a quote-only straggler under a trade clock or
  // another symbol's key. It moves no clock and is no bucket's event: it only
  // changes the as-of answer of bars whose last event is at or after it (up
  // to the key's next version, `asOfChangedUntil`), as a fill replaying in
  // event-time order would have seen before sampling them. So each such kept
  // closed bar is re-sampled NOW (as of its own last event) and QUEUED; the
  // queue is delivered with the clock's next value, on the clock's own
  // delivery path (manager ruling A, 2026-12-01: data-driven, no new
  // plumbing). The open bar's pending sample is re-taken now. A write newer
  // than every bar's last event changes nothing — the in-order common case.
  // Never throws: a bind that throws sets `bindError`, and the rest still run.
  //
  // ENC-1872: a write whose own bucket is older than every kept bar can no
  // longer be placed in its own bar, so `droppedLate` is set — the same drop
  // as a clock value past the bound (ENC-1823), counted by the owner. The
  // kept bars it changes are still re-sampled. The rule is by BUCKET (its own
  // bar is gone), not the clock path's time cutoff: a write into a kept bar
  // older than the cutoff still corrects that bar, so it is no drop.
  //
  // ENC-1885: with no lateness (`Interval`) no closed bar is kept, so only the
  // open bar's pending sample is re-taken, as of its last event — the write's
  // own bucket may be the open one or an older one, and either way a fill
  // would have read it before sampling the open bar. Nothing is dropped or
  // counted: a write after its bar has CLOSED is the known limit (that bar
  // keeps the earlier value it was sent with, never a later one; an unkeyed
  // bar cannot be re-sent, SPEC M2 / §2.7 B2 — use `BucketTime` where
  // revisions matter).
  //
  // Each path counts its own drop: a straggler that carries the clock's field
  // too, and reaches the node both ways past the bound, counts once per path.
  // A per-value dedupe would need the tick's identity on both paths; keyed on
  // event time alone it miscounts whenever the clock value is delivered after
  // another (a strand hop, two ingress threads), so there is none.
  void onSampledWrite(const std::shared_ptr<INode>& child, std::int64_t eventTimeNs,
                      std::string& bindError, bool* droppedLate = nullptr) {
    if (!child || eventTimeNs == 0 || periodMs_ <= 0) return;
    std::lock_guard<std::mutex> lk(mx_);
    if (stopped_ || !clock_.started || eventTimeNs > bucketEventNs_) return;
    if (keepsLate_ && droppedLate &&
        bucketIndex(eventTimeNs, periodMs_, offsetMs_) < late_.oldestKept(periodMs_, offsetMs_))
      *droppedLate = true;
    // Without lateness `closedLastNs_` is empty: `resample` re-takes the open
    // bar's pending sample only (ENC-1885).
    resample(child, eventTimeNs, /*ownIdx=*/std::nullopt, bindError);
  }

  // ENC-1871: the floor this sampler publishes to the store (see `AsOfFloor`):
  // the start of the oldest bucket it may still re-send. Set once, before the
  // first clock value. With a lateness bound it is that cutoff (lowered to the
  // oldest kept bar's last event); without one (`Interval`, ENC-1883) it is
  // the open bar's last event.
  void setFloor(std::shared_ptr<AsOfFloor> floor) noexcept {
    std::lock_guard<std::mutex> lk(mx_);
    floor_ = std::move(floor);
  }

  // How many re-sampled bars wait for the clock's next value (tests).
  std::size_t queuedRefires() const {
    std::lock_guard<std::mutex> lk(mx_);
    return refires_.size();
  }

  // How many closed buckets are kept for late values (tests pin the bound).
  std::size_t keptClosedBuckets() const {
    std::lock_guard<std::mutex> lk(mx_);
    return closedLastNs_.size();
  }

private:
  // A value whose bucket the clock has passed. Called under `mx_`.
  std::function<void()> onLate(const std::shared_ptr<INode>& child,
                               bool childSamplesAtClock,
                               std::int64_t eventTimeNs,
                               bool clockWarm,
                               std::string& bindError,
                               bool* droppedLate) {
    if (!late_.accepts(eventTimeNs)) {
      if (droppedLate) *droppedLate = true;
      return sequence(takeRefires());   // ENC-1869: still a clock value
    }
    const std::int64_t idx = bucketIndex(eventTimeNs, periodMs_, offsetMs_);
    // An accepted value's bucket is >= oldestKept, so a missing entry is a
    // closed bucket that had no data: this value is its first and its last.
    std::int64_t& last = closedLastNs_[idx];
    const bool newestOfItsBucket = last == 0 || eventTimeNs >= last;
    if (newestOfItsBucket) last = eventTimeNs;
    // ENC-1839: a closed bucket with no data yet starts warm; this value joins.
    auto [cw, cwNew] = closedWarm_.try_emplace(idx, true);
    (void)cwNew;
    cw->second = cw->second && clockWarm;

    if (!childSamplesAtClock) {
      // A push child's pulse carries no sampled data: only the bucket whose
      // last event this value now is has anything new to say (ENC-1823).
      std::vector<std::function<void()>> steps = takeRefires();
      if (newestOfItsBucket) {
        StreamValue pulse{"", 0.0, stampBucket_ ? bucketStartMs(idx, periodMs_, offsetMs_) : 0,
                          eventTimeNs, 0, {}, pulseWarm(idx, cw->second)};
        steps.push_back([c = child, p = std::move(pulse)]() { c->onValue(p); });
      }
      return sequence(std::move(steps));
    }

    // ENC-1841 (chart-fill D-g, Nick's option B): a pull child samples each
    // bar AS OF the bar's last event time. A value at `eventTimeNs` changes
    // that answer for bars whose last event is at or after it — up to the
    // child's next version of what it reads (`INode::asOfChangedUntil`; a
    // child that cannot tell says "forever") — exactly as a fill replaying
    // in event-time order would have seen it before sampling them. So each
    // kept closed bucket whose last event is in that range fires again,
    // oldest first, sampled now as of its own last event (its own bucket also
    // when this value is its newest event, as under ENC-1823); the open
    // bucket's pending sample is re-taken as of its own last event. A bar
    // that re-fires unchanged is absorbed by the consumer's per-key merge (D-g:
    // identical overlap is harmless). The work is bounded by the closed
    // buckets kept, i.e. by the lateness span. Each bind is isolated: one
    // that throws is reported and the rest still run.
    //
    // ENC-1869: the re-samples join the queue a sampled write the clock never
    // saw may have filled (a bar both re-sample is bound once, now, the newer
    // sample replacing the queued one), and the whole queue is delivered with
    // this clock value, oldest bucket first.
    resample(child, eventTimeNs,
             newestOfItsBucket ? std::optional<std::int64_t>(idx) : std::nullopt,
             bindError);
    return sequence(takeRefires());
  }

  // Under `mx_`. Re-sample, as of its own last event, each kept closed bar
  // whose as-of answer a change at `sinceNs` may have moved — last event at
  // or after `sinceNs` and before the child's `asOfChangedUntil(sinceNs)` —
  // plus bucket `ownIdx` (a late clock value that is now that bucket's last
  // event) whatever `until` says, and queue each in `refires_` (replacing an
  // older queued sample of the same bar). Re-take the open bar's pending
  // sample. Each bind is isolated.
  void resample(const std::shared_ptr<INode>& child, std::int64_t sinceNs,
                std::optional<std::int64_t> ownIdx, std::string& bindError) {
    std::int64_t until = std::numeric_limits<std::int64_t>::max();
    try {
      until = child->asOfChangedUntil(sinceNs);
    } catch (const std::exception& ex) {
      bindError = ex.what();
    } catch (...) {
      bindError = "unknown exception";
    }
    auto bindOne = [&](const StreamValue& pulse) -> std::function<void()> {
      try {
        return child->bindAtClock(pulse);
      } catch (const std::exception& ex) {
        bindError = ex.what();
      } catch (...) {
        bindError = "unknown exception";
      }
      return {};
    };
    // A bar whose last event is at or after `sinceNs` lies in its bucket or later.
    for (auto it = closedLastNs_.lower_bound(bucketIndex(sinceNs, periodMs_, offsetMs_));
         it != closedLastNs_.end(); ++it) {
      const std::int64_t lastNs = it->second;
      if (lastNs == 0 || lastNs < sinceNs) continue;
      const bool changed = lastNs < until || (ownIdx && it->first == *ownIdx);
      if (!changed) continue;
      StreamValue pulse{"", 0.0, stampBucket_ ? bucketStartMs(it->first, periodMs_, offsetMs_) : 0,
                        lastNs, 0, {}, pulseWarm(it->first, closedBucketWarm(it->first))};
      // An empty bind is an answer ("nothing then"): it replaces, too.
      refires_[it->first] = bindOne(pulse);
    }
    if (clock_.started && bucketEventNs_ != 0) {
      StreamValue open{"", 0.0,
                       stampBucket_ ? bucketStartMs(clock_.bucket, periodMs_, offsetMs_) : 0,
                       bucketEventNs_, 0, {}, pulseWarm(clock_.bucket, bucketWarm_)};
      pending_ = bindOne(open);
    }
  }

  // Under `mx_`. The queued re-samples, oldest bucket first; empties dropped.
  std::vector<std::function<void()>> takeRefires() {
    std::vector<std::function<void()>> out;
    out.reserve(refires_.size());
    for (auto& [_, d] : refires_)
      if (d) out.push_back(std::move(d));
    refires_.clear();
    return out;
  }

  // ENC-1839 (chart-fill D-p, M4): a pulse is warm when its bucket is later
  // than the first one this clock saw and every clock value in it was warm.
  // Under mx_.
  bool pulseWarm(std::int64_t idx, bool bucketWarm) const {
    return firstIdx_ && idx > *firstIdx_ && bucketWarm;
  }
  bool closedBucketWarm(std::int64_t idx) const {
    auto it = closedWarm_.find(idx);
    return it != closedWarm_.end() && it->second;
  }

  static std::function<void()> sequence(std::vector<std::function<void()>> steps) {
    if (steps.empty()) return {};
    if (steps.size() == 1) return std::move(steps.front());
    return [steps = std::move(steps)]() { for (auto& s : steps) s(); };
  }

  const std::int64_t periodMs_;
  const std::int64_t offsetMs_;   // ENC-1911: normalized, in [0, periodMs_)
  const bool stampBucket_;
  const bool keepsLate_;
  mutable std::mutex mx_;
  BucketClock clock_;
  Lateness late_;
  // ENC-1823: per kept closed bucket, the event time its pulse sampled at
  // (0 for a closed bucket that had no data). Bounded by the lateness span.
  std::map<std::int64_t, std::int64_t> closedLastNs_;
  // ENC-1869: closed bars re-sampled and not yet delivered, by bucket index.
  // Delivered with the next clock value; bounded by the kept closed buckets.
  std::map<std::int64_t, std::function<void()>> refires_;
  std::shared_ptr<AsOfFloor> floor_;   // ENC-1871; null: publishes none
  std::function<void()> pending_;   // the open bucket's latest sample
  std::int64_t bucketEventNs_{0};   // the open bucket's latest event time
  // ENC-1839: whether every clock value in the open bucket was warm, the same
  // per kept closed bucket, and the first bucket index this clock saw.
  bool bucketWarm_{true};
  std::map<std::int64_t, bool> closedWarm_;
  std::optional<std::int64_t> firstIdx_;
  bool stopped_{false};
};

} // namespace krn::eventtime

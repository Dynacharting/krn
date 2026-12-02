#pragma once
// The shared body of the two event-time pulse sources,
// `Interval` and `BucketTime` (ENC-1761). One copy, so the two cannot drift on
// when a bucket fires, what its pulse samples, or how it reaches the child.

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <exception>
#include <mutex>
#include <string>
#include <utility>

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
// bucket — if it is the bucket's latest event, the bucket's sample is now this
// value's, so the bucket fires again at once with its own `bucketStartMs` and
// the child sampled now (an AtomicAccessor reads the store the Dispatcher just
// wrote this value into); if an event later than it already sampled the
// bucket, the bucket's output is unchanged and nothing fires. The open
// bucket's pending pulse is never re-bound by a late value. That keeps the
// straggler's own field out of the bar being built only as far as the store
// allows: the Dispatcher has already written the straggler's fields, which the
// store keeps by arrival, so the open bucket's NEXT sample of a field the
// straggler carries but later ticks do not reads the straggler's value (a
// pre-existing property of the latest-arrival store). A value older than the bound is
// dropped and counted. Without a bound (`Interval`, which stamps no bucket and
// so has no key to re-emit under) a late value joins the open bucket, as
// before ENC-1823.
class BucketSampler {
public:
  // `latenessMs < 0`: no lateness handling (a late value joins the open
  // bucket). `>= 0`: the declared bound (ENC-1823).
  BucketSampler(std::int64_t periodMs, bool stampBucket,
                std::int64_t latenessMs = -1) noexcept
    : periodMs_(periodMs), stampBucket_(stampBucket),
      keepsLate_(latenessMs >= 0) {
    late_.latenessNs = keepsLate_ ? latenessMs * 1'000'000 : 0;
  }

  // Returns the closed bucket's delivery when `eventTimeNs` crossed a
  // boundary, else empty. Never throws: a child's bind that throws (it runs
  // inline on the ingress thread) sets `bindError` and leaves the open bucket
  // with no new sample, and the closed bucket is still handed out.
  std::function<void()> onClock(const std::shared_ptr<INode>& child,
                                bool childSamplesAtClock,
                                std::int64_t eventTimeNs,
                                std::string& bindError,
                                bool* droppedLate = nullptr) {
    if (!child || eventTimeNs == 0 || periodMs_ <= 0) return {};
    std::lock_guard<std::mutex> lk(mx_);
    if (stopped_) return {};   // nothing binds or fires after reset()

    // ENC-1823: a value in a bucket the clock has passed.
    if (keepsLate_ && clock_.started &&
        bucketIndex(eventTimeNs, periodMs_) < clock_.bucket)
      return onLate(child, childSamplesAtClock, eventTimeNs, bindError, droppedLate);

    std::int64_t firstClosed = 0;
    std::function<void()> closed;
    if (clock_.advance(eventTimeNs, periodMs_, firstClosed) > 0) {
      closed = std::move(pending_);
      pending_ = nullptr;
      if (keepsLate_) closedLastNs_[firstClosed] = bucketEventNs_;
      bucketEventNs_ = 0;
    }
    if (keepsLate_) {
      late_.observe(eventTimeNs);
      // Forget every closed bucket that can no longer receive a value.
      const std::int64_t oldest = late_.oldestKept(periodMs_);
      closedLastNs_.erase(closedLastNs_.begin(), closedLastNs_.lower_bound(oldest));
    }
    bucketEventNs_ = std::max(bucketEventNs_, eventTimeNs);
    StreamValue pulse{"", 0.0,
                      stampBucket_ ? bucketStartMs(clock_.bucket, periodMs_) : 0,
                      bucketEventNs_};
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
                               std::string& bindError,
                               bool* droppedLate) {
    if (!late_.accepts(eventTimeNs)) {
      if (droppedLate) *droppedLate = true;
      return {};
    }
    const std::int64_t idx = bucketIndex(eventTimeNs, periodMs_);
    // An accepted value's bucket is >= oldestKept, so a missing entry is a
    // closed bucket that had no data: this value is its first and its last.
    std::int64_t& last = closedLastNs_[idx];
    if (last != 0 && eventTimeNs < last) return {};   // its sample is unchanged
    last = eventTimeNs;
    StreamValue pulse{"", 0.0, stampBucket_ ? bucketStartMs(idx, periodMs_) : 0,
                      eventTimeNs};
    try {
      if (childSamplesAtClock) return child->bindAtClock(pulse);
      return [c = child, p = std::move(pulse)]() { c->onValue(p); };
    } catch (const std::exception& ex) {
      bindError = ex.what();
    } catch (...) {
      bindError = "unknown exception";
    }
    return {};
  }

  const std::int64_t periodMs_;
  const bool stampBucket_;
  const bool keepsLate_;
  mutable std::mutex mx_;
  BucketClock clock_;
  Lateness late_;
  // ENC-1823: per kept closed bucket, the event time its pulse sampled at
  // (0 for a closed bucket that had no data). Bounded by the lateness span.
  std::map<std::int64_t, std::int64_t> closedLastNs_;
  std::function<void()> pending_;   // the open bucket's latest sample
  std::int64_t bucketEventNs_{0};   // the open bucket's latest event time
  bool stopped_{false};
};

} // namespace krn::eventtime

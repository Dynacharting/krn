#pragma once
// Private to src/nodes: the shared body of the two event-time pulse sources,
// `Interval` and `BucketTime` (ENC-1761). One copy, so the two cannot drift on
// when a bucket fires, what its pulse samples, or how it reaches the child.

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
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
// that bucket's start (`bucketStartMs`). A value older than the clock joins
// the open bucket (re-samples it; the clock and the pulse's time do not go
// backwards). Untimed values never reach `onClock`.
class BucketSampler {
public:
  BucketSampler(std::int64_t periodMs, bool stampBucket) noexcept
    : periodMs_(periodMs), stampBucket_(stampBucket) {}

  // Returns the closed bucket's delivery when `eventTimeNs` crossed a
  // boundary, else empty. Throws whatever the child's bind throws; the
  // bucket's previous sample is then kept.
  std::function<void()> onClock(const std::shared_ptr<INode>& child,
                                bool childSamplesAtClock,
                                std::int64_t eventTimeNs) {
    if (!child || eventTimeNs == 0) return {};
    std::lock_guard<std::mutex> lk(mx_);
    std::int64_t firstClosed = 0;
    std::function<void()> closed;
    if (clock_.advance(eventTimeNs, periodMs_, firstClosed) > 0) {
      closed = std::move(pending_);
      pending_ = nullptr;
      bucketEventNs_ = 0;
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
    } catch (...) {
      // Hand out the closed bucket anyway; the caller logs.
      if (closed) { pendingThrowDelivery_ = std::move(closed); }
      throw;
    }
    return closed;
  }

  // A closed bucket whose delivery was held back because binding the next
  // bucket threw; the caller delivers it after logging.
  std::function<void()> takeHeldDelivery() {
    std::lock_guard<std::mutex> lk(mx_);
    auto d = std::move(pendingThrowDelivery_);
    pendingThrowDelivery_ = nullptr;
    return d;
  }

  void reset() noexcept {
    std::lock_guard<std::mutex> lk(mx_);
    pending_ = nullptr;
    pendingThrowDelivery_ = nullptr;
  }

private:
  const std::int64_t periodMs_;
  const bool stampBucket_;
  std::mutex mx_;
  BucketClock clock_;
  std::function<void()> pending_;              // the open bucket's latest sample
  std::function<void()> pendingThrowDelivery_; // see takeHeldDelivery
  std::int64_t bucketEventNs_{0};              // the open bucket's latest event time
};

} // namespace krn::eventtime

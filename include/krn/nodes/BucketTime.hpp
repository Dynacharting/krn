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

// Bucket-close pulse source on EVENT time (ENC-1761, SPEC
// specs/2026-12-01-chart-fill D-f: "Time buckets use the event timestamp.").
//
// One pulse per epoch-aligned `period` bucket that had data — with
// period=60000, one pulse per minute of data, whatever the node's construction
// time — sampled as of that minute's last value. Each pulse carries
// `bucketStartMs`, the epoch-ms start of the bucket it reports (ENC-1280,
// timestamps-on-the-wire D9), so a "1m bar" means the same minute of DATA to
// every consumer, in live and in a fill alike.
//
// It reads no clock and owns no thread: its upstream's values move the clock
// (see `Interval`, which is the same driver without the bucket stamp, for the
// full rules — the epoch-aligned grid, one pulse per bucket with data and none
// for an empty one, no look-ahead, untimed values dropped, and sampling the
// child at the clock). A bucket nobody's data has passed stays open: a quiet
// final minute closes when a later value or a joined time-message source
// arrives, never on a timer (D-f, P1).
class BucketTime final : public INode {
public:
  // `ownsChild`: the child is a subtree this node was built with (a JSON
  // "child"), so `shutdown()` shuts it down too — it may hold Listeners
  // subscribed to the Dispatcher. False for a pipeline's downstream, which
  // its builder tears down.
  BucketTime(std::chrono::milliseconds period, std::shared_ptr<INode> child,
             bool ownsChild = false);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  bool samplesAtClock() const noexcept override { return childSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  bool bindAdvancesClock() const noexcept override { return true; }

private:
  const std::int64_t periodMs_;
  const std::shared_ptr<INode> child_;
  const bool childSamplesAtClock_;
  const bool ownsChild_;

  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};
  eventtime::BucketSampler sampler_;   // the clock and the open bucket's sample
};

} // namespace krn

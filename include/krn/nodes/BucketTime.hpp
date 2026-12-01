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

// Bucket-close pulse source on EVENT time (ENC-1761, SPEC
// specs/2026-12-01-chart-fill D-f: "Time buckets use the event timestamp.").
//
// One pulse per epoch-aligned `period` boundary the data's own time crosses —
// with period=60000, one pulse as the data passes each minute, whatever the
// node's construction time. Each pulse carries `bucketStartMs`, the epoch-ms
// start of the bucket it closed (ENC-1280, timestamps-on-the-wire D9), so a
// "1m bar" means the same minute of DATA to every consumer, in live and in a
// fill alike.
//
// It reads no clock and owns no thread: its upstream's values move the clock
// (see `Interval`, which is the same driver without the bucket stamp, for the
// full rules — the epoch-aligned grid, k pulses for a gap of k boundaries, the
// first value only starting the clock, untimed and older values moving
// nothing, and sampling the child at the clock). A bucket nobody's data has
// passed stays open: a quiet final minute closes when a later value or a
// joined time-message source arrives, never on a timer (D-f, P1).
class BucketTime final : public INode {
public:
  BucketTime(std::chrono::milliseconds period, std::shared_ptr<INode> child);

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

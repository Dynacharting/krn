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
// THE GRID MAY BE SHIFTED (ENC-1911). `offsetMs` on the tree is an additive
// offset on the epoch grid, declared by the view manifest (Nick, 2026-12-03):
// a weekly bar is Thursday-aligned when nothing is declared, Monday-aligned
// with `offsetMs: 345600000`. Undeclared is never refused.
//
// It reads no clock and owns no thread: its upstream's values move the clock
// (see `Interval`, which is the same driver without the bucket stamp, for the
// full rules — the epoch-aligned grid, one pulse per bucket with data and none
// for an empty one, no look-ahead, untimed values dropped, and sampling the
// child at the clock). A bucket nobody's data has passed stays open: a quiet
// final minute closes when a later value or a joined time-message source
// arrives, never on a timer (D-f, P1).
//
// A LATE VALUE (ENC-1823, chart-fill D-g) updates its OWN bucket, not the open
// one: when it is that bucket's latest event, the bucket fires again at once,
// under its own `bucketStartMs`, sampled now. The bound is `lateness`, declared
// on the node (`latenessMs`; default one period); a value older than the
// latest event time seen minus the lateness is dropped, warned once and
// counted (`lateDropped()`, metric `window.late_dropped`). Rule:
// `eventtime::Lateness`; mechanics: `eventtime::BucketSampler`.
//
// EVERY SAMPLE IS AS OF ITS BAR'S OWN LAST EVENT TIME (ENC-1841..ENC-1844,
// chart-fill M6, Nick's option B): a pull child reads raw fields, builtins,
// computer writes and providers with an as-of resolve as of that time, the
// open bar and every re-fired bar alike, so live equals the fill within the
// lateness. ENC-1823's second known limit (a re-fired bar reading a newer
// field; a straggler's field leaking into the open bar) is retired for those.
// Not covered: a provider without an as-of resolve, or one whose state changes
// at a past time with no clock value or store write to re-fire a bar
// (`AtomicProviderRegistry.hpp`). End-to-end gate:
// tests/dispatch/LiveEqualsFillGateTest.cpp (ENC-1845).
//
// A LATE WRITE TO A SAMPLED KEY THAT NEVER REACHES THE CLOCK (ENC-1869): a
// pull child's keys are watched in the store, so a timed write to one at or
// before the clock's latest event — a quote-only straggler under a trade
// clock, or another symbol's key — re-samples every kept bar it changes and
// the open bar's pending sample, without moving the clock. The re-sampled
// closed bars are delivered WITH THE CLOCK'S NEXT VALUE, not at once: a bar
// corrected that way waits for the next clock tick, exactly as a quiet open
// bar does. A feed that may go quiet joins a heartbeat source (D-f, P1).
// Such a write whose own bucket is older than every kept bar cannot correct
// that bar: it is counted in `lateDropped()` / `window.late_dropped` like a
// clock value past the bound (ENC-1872). Each path counts its own drop, so a
// straggler that reaches the node both ways past the bound counts twice.
class BucketTime final : public INode {
public:
  // `ownsChild`: the child is a subtree this node was built with (a JSON
  // "child"), so `shutdown()` shuts it down too — it may hold Listeners
  // subscribed to the Dispatcher. False for a pipeline's downstream, which
  // its builder tears down. `lateness` < 0 means "one period" (the default).
  // `offset` (ENC-1911): the grid's declared additive offset — buckets start
  // at `offset + k * period` (epoch ms). 0, the default, is the natural epoch
  // alignment (a weekly bucket starts Thursday); 4 days starts it on Monday.
  // Any value; it is reduced modulo the period (`eventtime::normalizeOffsetMs`).
  BucketTime(std::chrono::milliseconds period, std::shared_ptr<INode> child,
             bool ownsChild = false,
             std::chrono::milliseconds lateness = std::chrono::milliseconds(-1),
             std::chrono::milliseconds offset = std::chrono::milliseconds(0));

  // Values dropped for being older than the lateness bound.
  std::uint64_t lateDropped() const noexcept {
    return lateDropped_.load(std::memory_order_relaxed);
  }
  std::size_t keptClosedBuckets() const { return sampler_.keptClosedBuckets(); }

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  bool samplesAtClock() const noexcept override { return childSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  bool bindAdvancesClock() const noexcept override { return true; }
  // ENC-1854: a value only moves the clock; a bucket is handed on later.
  bool withholdsValue() const noexcept override { return true; }

  // ENC-1869: re-sampled closed bars waiting for the clock's next value.
  std::size_t queuedRefires() const { return sampler_.queuedRefires(); }

  ~BucketTime() override;

private:
  // ENC-1869: the store's handle on this clock (held weakly there). It
  // outlives nothing: the destructor detaches it before the sampler goes.
  void onSampledWrite(std::int64_t eventTimeNs);
  void countLateDrop(const std::string& symbol, std::int64_t eventTimeNs);
  std::shared_ptr<eventtime::SampledWriteWatcher> watcher_;

  const std::int64_t periodMs_;
  const std::shared_ptr<INode> child_;
  const bool childSamplesAtClock_;
  const bool ownsChild_;

  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};
  std::atomic<bool> warnedLate_{false};
  std::atomic<std::uint64_t> lateDropped_{0};
  eventtime::BucketSampler sampler_;   // the clock and the open bucket's sample
};

} // namespace krn

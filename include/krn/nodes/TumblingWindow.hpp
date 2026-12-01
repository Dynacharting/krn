#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"

namespace krn {

// Per-period accumulator on EVENT time (ENC-1761, SPEC
// specs/2026-12-01-chart-fill D-f: "Every window keys off the data. No wall
// clock, ever.").
//
// For each `(streamKey)` seen on `onValue`, push the incoming scalar into a
// per-symbol buffer. The window's clock is the data's own
// `StreamValue::eventTimeNs`: when a value arrives whose event time lies in a
// later epoch-aligned `period` bucket than the open one, the open bucket
// CLOSES — each non-empty per-symbol buffer is emitted downstream as one
// `StreamValue{symbol, std::vector<double>}` stamped with that bucket's start
// (`bucketStartMs`, ENC-1280) — and the arriving value opens the new bucket.
// Empty buckets are not emitted, so a gap in the data that skips buckets emits
// nothing for them. A day of data through a 1-minute window therefore yields
// one bucket per minute of event time that held data.
//
// The clock is the window's, not each symbol's: the latest event time any
// value has shown (the same single clock the wall-clock timer was). So a value
// of one symbol closes the open bucket for every symbol. Nothing else closes
// one: with no later data, the last bucket stays open. The data-side answer to
// "quiet buckets never close" (D-f, P1) is a joined time-message or heartbeat
// source — but the tree shape that routes one into a window is manifest
// authoring this node does not provide, and a heartbeat value that does reach
// the window today is buffered and emitted under its own symbol like any other.
//
// A value older than the clock (out of order) does not move the clock; it is
// buffered into the OPEN bucket, exactly as a value arriving late was buffered
// into the open bucket under the wall clock. This node keeps no closed
// bucket, so it never re-emits one: a late value is counted in the OPEN
// bucket and stamped with it. So no straggler that passes through a window
// ever reaches an older bucket downstream; Pack's onBucketClose re-emission
// (ENC-1762) fires only when every field re-delivers an old bucket's stamp.
// Keying a late value to its own bucket is ENC-1823. A value with NO event time (0) is dropped, with
// one warning per window: it cannot be placed on the grid, and on a feed that
// stamps no time at all buffering it would grow without bound (no bucket
// would ever close).
//
// It reads no clock and owns no thread. The close runs inline, on whichever
// thread delivered the closing value — the request DAG's strand in
// production, the ingress thread on a pool-less Dispatcher — so the window
// emits in the order its input arrived. Buffers are swapped out under the lock
// and emitted after it is released, so a re-entrant downstream cannot
// deadlock.
//
// Per-symbol buffer growth is capped by `MAX_SYMBOLS` (matches Worker's
// constant) to refuse unbounded map growth from pathological inputs.
class TumblingWindow final : public INode {
public:
  TumblingWindow(std::chrono::milliseconds period,
                 std::shared_ptr<INode> downstream);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

private:
  static constexpr std::size_t MAX_SYMBOLS = 10000;

  const std::int64_t periodMs_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};

  // mx_ guards everything below. `downstream_` is guarded (not const) because
  // shutdown() drops it so the buffers and the downstream chain are released
  // promptly.
  std::mutex mx_;
  std::shared_ptr<INode> downstream_;
  eventtime::BucketClock clock_;
  std::unordered_map<std::string, std::vector<double>> acc_;
  // ENC-1760: per symbol, the latest event time among the values buffered in
  // the open bucket — the event time the bucket's emit carries. Reset to 0 on
  // close; kept (like `acc_`'s entry) so the next bucket allocates nothing.
  std::unordered_map<std::string, std::int64_t> accEventNs_;
};

} // namespace krn

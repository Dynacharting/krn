#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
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
// A VALUE OLDER THAN THE CLOCK (ENC-1823, chart-fill D-g: a closed bucket is
// only logical) does not move the clock. It joins ITS OWN bucket: the open one
// if that is where its event time lies, else the closed bucket it belongs to,
// which is emitted again at once — that symbol's whole bucket, every value it
// holds, under the bucket's own `bucketStartMs` (the Responder stamps it with
// a strictly higher watermark, so the consumer's per-key merge replaces the
// earlier emission). To do that the window KEEPS closed buckets, bounded by a
// lateness span the tree declares on the node (`latenessMs`, default one
// period; Nick, 2026-12-01): a value older than the latest event time seen
// minus the lateness is dropped, warned once and counted (`lateDropped()`,
// metric `window.late_dropped`) — it is never counted in the wrong bucket.
// The rule is `eventtime::Lateness`. Within a bucket the values are kept in
// EVENT-TIME order (arrival order among equal times), so a live bucket that
// received a straggler holds exactly what a fill replaying L1 in event-time
// order puts there. A value with NO event time (0) is dropped, with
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
  // `lateness` < 0 means "one period" (the default).
  TumblingWindow(std::chrono::milliseconds period,
                 std::shared_ptr<INode> downstream,
                 std::chrono::milliseconds lateness = std::chrono::milliseconds(-1));

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;
  // ENC-1854: bucket N is handed on when a later bucket's value arrives.
  bool withholdsValue() const noexcept override { return true; }

  // Values dropped for being older than the lateness bound.
  std::uint64_t lateDropped() const noexcept {
    return lateDropped_.load(std::memory_order_relaxed);
  }
  // Closed buckets currently kept for late values (tests pin the bound).
  std::size_t keptClosedBuckets() const {
    std::lock_guard<std::mutex> lk(mx_);
    return closed_.size();
  }

private:
  static constexpr std::size_t MAX_SYMBOLS = 10000;

  // One symbol's values in one bucket, in event-time order (`ts` and `keys`
  // parallel to `vals`), and the latest event time among them.
  //
  // `keys` is the value's own upstream bucket key (`bucketStartMs`, 0 = none).
  // A keyed value is a VIEW of that upstream bucket, and an upstream window
  // re-emits a bucket when a straggler updates it (ENC-1823). So a keyed value
  // REPLACES the earlier view of the same key instead of joining it — chart-fill
  // D-g's per-key rule ("the newer view of a key wins") applied at a rollup, so
  // a 1m → 5m chain counts a re-emitted minute once, as a fill does.
  struct SymBucket {
    std::vector<double>       vals;
    std::vector<std::int64_t> ts;
    std::vector<std::int64_t> keys;
    std::vector<char>         warm;   // ENC-1839: each value's warm bit
    std::int64_t              lastNs{0};
    void insert(double x, std::int64_t et, std::int64_t key, bool warm);
    bool allWarm() const;
  };
  // ENC-1839 (chart-fill D-p, M4): a bucket's emit is warm when it is later
  // than the first bucket this window saw and every value in it is warm.
  bool bucketWarm(std::int64_t idx, const SymBucket& sb) const;
  using Bucket = std::unordered_map<std::string, SymBucket>;

  const std::int64_t periodMs_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> warnedUntimed_{false};
  std::atomic<bool> warnedLate_{false};
  std::atomic<std::uint64_t> lateDropped_{0};

  // mx_ guards everything below. `downstream_` is guarded (not const) because
  // shutdown() drops it so the buffers and the downstream chain are released
  // promptly.
  mutable std::mutex mx_;
  std::shared_ptr<INode> downstream_;
  eventtime::BucketClock clock_;
  eventtime::Lateness late_;
  // The open bucket. ENC-1760: each symbol's `lastNs` is the latest event time
  // among its values — the event time the bucket's emit carries.
  Bucket acc_;
  // ENC-1823: the closed buckets that can still receive a late value, by
  // bucket index. Bounded by the lateness span; pruned as the data advances.
  std::map<std::int64_t, Bucket> closed_;
  // ENC-1839: the bucket index of the first value this window received. It
  // and every older bucket are cold: data before the replay's first record
  // may have belonged to them.
  std::optional<std::int64_t> firstIdx_;
};

} // namespace krn

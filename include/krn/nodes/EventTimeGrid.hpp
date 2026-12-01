#pragma once
#include <cstdint>

namespace krn::eventtime {

// ENC-1761 / SPEC specs/2026-12-01-chart-fill D-f — THE EVENT-TIME GRID.
//
// The three window drivers (`TumblingWindow`, `BucketTime`, `Interval`) used to
// wake on the wall clock. They now read no clock at all: time is the DATA's
// own `StreamValue::eventTimeNs`, and a bucket boundary is crossed only when a
// value whose event time lies at or past it arrives. These two functions are
// the whole grid, shared so the three nodes cannot disagree about where a
// boundary is.
//
// The grid is the epoch-aligned multiples of `periodMs` — the same grid the
// wall-clock nodes used, now measured in event time. Alignment is what makes a
// window deterministic and fillable: a replay that starts at any warm-up
// point lands on the same boundaries as live did, so the same input yields the
// same buckets wherever the evaluation began.
//
// `eventTimeNs == 0` is "no event time" (StreamValue's sentinel) and never
// reaches these functions: the nodes skip it before asking.

// floor(eventTimeNs / period), with floor (not truncating) division so a
// pre-epoch instant falls in the bucket that contains it. `periodMs` must be
// positive: TreeBuilder refuses a non-positive period (and caps it at an
// hour), and a directly-constructed node with one never fires. A period past
// ~9.2e12 ms would overflow `periodNs`; nothing builds one.
inline std::int64_t bucketIndex(std::int64_t eventTimeNs,
                                std::int64_t periodMs) noexcept {
  const std::int64_t periodNs = periodMs * 1'000'000;
  std::int64_t q = eventTimeNs / periodNs;
  if ((eventTimeNs % periodNs) != 0 && eventTimeNs < 0) --q;
  return q;
}

// Epoch-ms start of bucket `index` — the bar identity carried on
// `StreamValue::bucketStartMs` (ENC-1280, timestamps-on-the-wire D9).
inline std::int64_t bucketStartMs(std::int64_t index,
                                  std::int64_t periodMs) noexcept {
  return index * periodMs;
}

// The clock of an event-time window: which grid bucket the data's time is in.
// Not synchronised — the owning node guards it.
struct BucketClock {
  bool         started{false};
  std::int64_t bucket{0};

  // Advance to `eventTimeNs`. Returns how many boundaries the data crossed and
  // sets `firstClosed` to the index of the first bucket that closed; the
  // closed buckets are firstClosed, firstClosed+1, ... (that many). The first
  // timed value only starts the clock — the data has not shown a boundary yet.
  // An untimed value (0) and a value older than the clock move nothing: the
  // clock never runs backwards.
  std::int64_t advance(std::int64_t eventTimeNs, std::int64_t periodMs,
                       std::int64_t& firstClosed) noexcept {
    if (eventTimeNs == 0 || periodMs <= 0) return 0;
    const std::int64_t idx = bucketIndex(eventTimeNs, periodMs);
    if (!started) {
      started = true;
      bucket  = idx;
      return 0;
    }
    if (idx <= bucket) return 0;
    firstClosed = bucket;
    const std::int64_t n = idx - bucket;
    bucket = idx;
    return n;
  }
};

} // namespace krn::eventtime

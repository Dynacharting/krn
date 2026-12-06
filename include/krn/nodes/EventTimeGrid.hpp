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
//
// ENC-1911 — A DECLARED OFFSET. The epoch grid puts a weekly bucket on
// Thursday (1 Jan 1970 was one). A window may declare an ADDITIVE offset
// (`offsetMs`, Nick 2026-12-03) that shifts its whole grid: boundaries at
// `offset + k * period`. Undeclared is 0 — the natural epoch alignment, never
// refused. The engine names no weekday: "weeks start Monday" is the manifest's
// `offsetMs = 4 days`, Sunday is 3 days. `offsetMs` is normalized into
// [0, period) by `normalizeOffsetMs`, which is exact (it is the same grid).
// Every function below takes it, defaulting to 0, so an undeclared window's
// arithmetic is byte-for-byte what it was.

// `offsetMs` reduced into [0, periodMs): an offset of a whole number of
// periods is the same grid. `periodMs` must be positive.
inline std::int64_t normalizeOffsetMs(std::int64_t offsetMs,
                                      std::int64_t periodMs) noexcept {
  if (periodMs <= 0) return 0;
  std::int64_t r = offsetMs % periodMs;
  if (r < 0) r += periodMs;
  return r;
}

// floor(eventTimeNs / period), with floor (not truncating) division so a
// pre-epoch instant falls in the bucket that contains it. `periodMs` must be
// positive: TreeBuilder refuses a non-positive period (and one past
// `kMaxPeriodMs`, below), and a directly-constructed node with one never
// fires. A period past ~9.2e12 ms would overflow `periodNs`; nothing builds one.
// `offsetMs` (ENC-1911) is a normalized offset in [0, periodMs): the instant is
// measured from the shifted grid's origin. With a period <= `kMaxPeriodMs` the
// subtraction cannot overflow for any real event time.
inline std::int64_t bucketIndex(std::int64_t eventTimeNs,
                                std::int64_t periodMs,
                                std::int64_t offsetMs = 0) noexcept {
  const std::int64_t periodNs = periodMs * 1'000'000;
  const std::int64_t t = eventTimeNs - offsetMs * 1'000'000;
  std::int64_t q = t / periodNs;
  if ((t % periodNs) != 0 && t < 0) --q;
  return q;
}

// Epoch-ms start of bucket `index` — the bar identity carried on
// `StreamValue::bucketStartMs` (ENC-1280, timestamps-on-the-wire D9).
inline std::int64_t bucketStartMs(std::int64_t index,
                                  std::int64_t periodMs,
                                  std::int64_t offsetMs = 0) noexcept {
  return index * periodMs + offsetMs;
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
                       std::int64_t& firstClosed,
                       std::int64_t offsetMs = 0) noexcept {
    if (eventTimeNs == 0 || periodMs <= 0) return 0;
    const std::int64_t idx = bucketIndex(eventTimeNs, periodMs, offsetMs);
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

// ENC-1823 / chart-fill D-g — LATENESS. A "closed" bucket is only logical: a
// value whose event time lies in a bucket the clock has already passed updates
// THAT bucket, which goes out again (the Responder gives it a strictly higher
// watermark). To re-emit a bucket a window must keep it, so retention is
// bounded by a lateness span the tree DECLARES on the window node
// (`latenessMs`; default one period — Nick, 2026-12-01). The bound is in event
// time, measured from the latest event time the window has seen:
//
//   cutoff = latestSeenNs - latenessNs
//
// A value in a closed bucket is accepted iff its event time >= cutoff, and a
// closed bucket is kept iff it can still receive one, i.e. iff its index is
// >= bucketIndex(cutoff). A value older than the cutoff can no longer be placed
// correctly, so it is DROPPED (a warning and a counter) — never counted in the
// open bucket. A value in the open bucket is never late. Nothing here reads a
// clock: the cutoff moves only with the data (D-f). A history fill replays L1
// in event-time order, has no stragglers, and is unaffected by the bound.
struct Lateness {
  std::int64_t latenessNs{0};
  std::int64_t latestSeenNs{0};
  bool         seen{false};

  void observe(std::int64_t eventTimeNs) noexcept {
    if (!seen || eventTimeNs > latestSeenNs) latestSeenNs = eventTimeNs;
    seen = true;
  }
  std::int64_t cutoffNs() const noexcept { return latestSeenNs - latenessNs; }
  bool accepts(std::int64_t eventTimeNs) const noexcept {
    return eventTimeNs >= cutoffNs();
  }
  // The oldest closed bucket that can still receive a value.
  std::int64_t oldestKept(std::int64_t periodMs,
                          std::int64_t offsetMs = 0) const noexcept {
    return bucketIndex(cutoffNs(), periodMs, offsetMs);
  }
};

// The largest `latenessMs` a node accepts: past it the span overflows int64
// nanoseconds once subtracted from an event time. A representation limit, not
// a policy one (chart-fill D-r: no size limits in v1).
inline constexpr std::int64_t kMaxLatenessMs = 4'000'000'000'000;   // ~126 years

// ENC-1898: the largest window period (`ms` / `periodMs`) a node accepts, by
// the same representation argument (`periodMs * 1'000'000` must not overflow,
// nor a bucket start plus a period). Not a policy limit: a daily or weekly
// candle is an ordinary period (chart-fill D-y, D-r). The one-hour cap this
// replaces refused a 1d OHLC (ENC-1778).
inline constexpr std::int64_t kMaxPeriodMs = kMaxLatenessMs;

} // namespace krn::eventtime

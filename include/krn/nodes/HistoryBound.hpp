#pragma once
// ENC-1851 — how much per-bucket history a node that joins or accumulates
// keyed values (`Pack`, `Aggregate`, `Worker`) keeps for RE-SENT buckets
// (chart-fill SPEC D-g: a closed bucket is only logical; a window re-sends it
// within its declared `latenessMs`, ENC-1823). The bound comes from the
// lateness the tree declares upstream, computed at build by the key flow
// (`KeyFlowContext::boundHistory`, krn/KeyFlow.hpp). Nothing here reads a
// clock: every bound is in event time or in buckets (D-f).
//
// A JOIN keeps a bucket key until EVERY input has moved past it by that
// input's own declared reach — lateness plus one period, in ms of event time —
// measured from the newest key that input has delivered (its frontier). An
// input that has delivered no key yet holds every key: a quiet input sends a
// bucket for the first time only when its own next data passes it, which can
// be long after the other inputs moved on. So no key an input can still send,
// first time or re-sent, is ever evicted, and live joins exactly what a fill
// joins.
//
// A SAFETY CAP of `kMaxHistoryKeys` keys per stream remains for a slow or
// silent input (one that never passes a key the others have left behind).
// Past it the oldest key goes, and a later value for it is dropped and counted
// (`pack.late_dropped`, `aggregate.late_dropped`, warned once) — exactly as
// before ENC-1851. While the inputs move together, lateness alone never
// reaches the cap: a tree whose declared lateness needs more than the cap is
// refused at build. A slow input adds its gap on top (a quiet input under a
// lateness near the cap can reach it). So does a `by:"none"` join over a
// GroupSplit of windows, one clock per symbol, whose reach there is unknown.
// The follow-up, if that ever matters, is a declared maximum gap between join
// inputs.

#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace krn {

inline constexpr std::size_t kMaxHistoryKeys = 1000;

// Per-input reach of a join, in ms of event time.
inline constexpr std::int64_t kNeverKeyed  = -1;   // no keyed value reaches it
inline constexpr std::int64_t kReachUnknown = std::numeric_limits<std::int64_t>::max();

struct HistoryBound {
  // Worker: keyed entries a re-send may reach back (its window over MAX_ACC
  // entries is kept besides). Joins: informational — the buckets their
  // inputs' lateness spans when the inputs move together.
  std::size_t maxKeys { kMaxHistoryKeys };
  // Joins: per input, in declared order — kNeverKeyed, kReachUnknown, or
  // lateness + period in ms. Empty = unknown for every input (a node built
  // outside `buildForRequest`): only the safety cap evicts.
  std::vector<std::int64_t> inputReachMs;
};

} // namespace krn

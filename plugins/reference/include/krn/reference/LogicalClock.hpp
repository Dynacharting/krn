#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>

namespace krn::synthetic {

// ENC-1803 / chart-fill SPEC D-f: the reference plugin's generators stamp
// event time from their OWN logical clock, never the wall clock. Tick n of a
// generator happens at
//
//     originNs + n * stepNs,   stepNs = max(1, tickMs) ms
//
// so the n-th value of a stream always carries the same timestamp, whatever
// the machine, the start time or the pacing timer did. The steady_timer in
// each connector only paces how fast ticks are emitted (a feed rate); it
// never decides a timestamp. The logical step is the same tickMs the pacing
// uses, so the stream's event-time cadence is the one it was configured with.
//
// originNs must be > 0: an `eventTimeNs` of 0 means "the source supplied
// none" (Event.hpp), and the window nodes drop untimed values.
struct LogicalClock {
  // 2026-01-01T00:00:00Z — a fixed UTC midnight, so every epoch-aligned grid
  // (second, minute, hour, day) starts exactly on tick 0.
  static constexpr std::int64_t kDefaultOriginNs = 1'767'225'600'000'000'000LL;

  std::int64_t originNs;
  std::int64_t stepNs;

  // True while tick n's timestamp fits in int64 (originNs > 0, stepNs > 0).
  // A generator stops emitting once it does not, rather than overflow.
  constexpr bool fits(std::uint64_t n) const {
    return n <= static_cast<std::uint64_t>(
                    (std::numeric_limits<std::int64_t>::max() - originNs) / stepNs);
  }

  // Precondition: fits(n).
  constexpr std::int64_t at(std::uint64_t n) const {
    return originNs + static_cast<std::int64_t>(n) * stepNs;
  }

  // Throws on an origin that would make tick 0 read as untimed.
  static LogicalClock make(std::int64_t originNs, int tickMs, const char* who) {
    if (originNs <= 0) {
      throw std::invalid_argument(std::string(who) +
                                  ": originNs must be > 0 (0 means untimed)");
    }
    return LogicalClock{originNs,
                        static_cast<std::int64_t>(std::max(1, tickMs)) * 1'000'000LL};
  }
};

} // namespace krn::synthetic

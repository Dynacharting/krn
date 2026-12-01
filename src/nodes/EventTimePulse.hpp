#pragma once
// Private to src/nodes: the shared body of the two event-time pulse sources,
// `Interval` and `BucketTime` (ENC-1761). One copy, so the two cannot drift on
// when a boundary is crossed or how a pulse reaches the child.

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "krn/StreamValue.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"

namespace krn::eventtime {

// Build the delivery for `count` pulses closing buckets firstClosed... into
// `child`. A pull child is bound NOW (on the caller's thread — the clock's,
// ENC-1335); a push child gets its `onValue` deferred into the closure. Each
// pulse carries the triggering value's event time and, when `stampBucket`, the
// start of the bucket it closed. An empty return means nothing to deliver.
inline std::function<void()> bindPulses(const std::shared_ptr<INode>& child,
                                        bool          childSamplesAtClock,
                                        std::int64_t  firstClosed,
                                        std::int64_t  count,
                                        std::int64_t  periodMs,
                                        bool          stampBucket,
                                        std::int64_t  eventTimeNs) {
  if (!child || count <= 0) return {};
  std::vector<std::function<void()>> steps;
  steps.reserve(static_cast<std::size_t>(count));
  for (std::int64_t i = 0; i < count; ++i) {
    StreamValue pulse{"", 0.0,
                      stampBucket ? bucketStartMs(firstClosed + i, periodMs) : 0,
                      eventTimeNs};
    if (childSamplesAtClock) {
      if (auto deliver = child->bindAtClock(pulse))
        steps.push_back(std::move(deliver));
    } else {
      steps.push_back([c = child, pulse = std::move(pulse)]() { c->onValue(pulse); });
    }
  }
  if (steps.empty()) return {};
  return [steps = std::move(steps)]() {
    for (auto& s : steps) s();
  };
}

} // namespace krn::eventtime

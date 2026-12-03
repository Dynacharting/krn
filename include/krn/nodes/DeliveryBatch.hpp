// include/krn/nodes/DeliveryBatch.hpp
#pragma once
#include <functional>

namespace krn {

// ENC-1939 (chart-fill SPEC D-g: history = live) — ONE VALUE FANNED OUT IS ONE
// UPDATE.
//
// A fan-out (`Tee`, and so every `Let` binding read by more than one `Ref`)
// hands one upstream value to N outputs one after another, synchronously, on
// one thread. A join below it (`Pack`) whose fields all come from that value
// used to see N separate updates and emit after each, so N-1 of its records
// were part-updated: under `onBucketClose` the bars kit (one window, four
// reducers) sent a bar four times for every straggler re-send, three copies
// mixing the bar before the straggler with the bar after it. No fill produces
// such a record. (`onUpdate` emits per field arrival by decision — ENC-1720 —
// and does not use the batch.)
//
// So a fan-out opens a batch around its deliveries. A node that joins values
// (an `onBucketClose` `Pack`) and is reached while a batch is open does not emit inline: it
// records which records changed and registers ONE flush, and the outermost
// batch runs every flush, in registration order, when the fan-out has handed
// the value to all of its outputs. Each changed record then goes out once,
// assembled from every field as it stands after the whole value has arrived.
//
// It is data-driven, not timed: the batch is exactly the synchronous extent of
// one value's delivery, the same on a pool-less replay as on a live strand
// (a fan-out never posts between its outputs). A node type that opens or
// defers to a batch needs no plumbing beyond this header.
//
// Batches nest; only the outermost one flushes. While the flushes run no batch
// is open, so a flush's own emission is delivered like any other value: a
// fan-out below it opens a batch of its own, and a join below that flushes
// when that fan-out finishes. A flush registered while flushing (by a deeper
// join reached outside any fan-out) cannot happen — with no batch open a join
// emits inline — so the flush list is drained once.
//
// A flush must not throw; one that does is logged and the rest still run.
class DeliveryBatch {
public:
  DeliveryBatch() noexcept;
  ~DeliveryBatch();
  DeliveryBatch(const DeliveryBatch&) = delete;
  DeliveryBatch& operator=(const DeliveryBatch&) = delete;

  // Whether a batch is open on this thread.
  static bool open() noexcept;
  // Run `flush` when the outermost open batch on this thread closes. Only
  // valid while `open()`; returns false (and does nothing) otherwise.
  static bool defer(std::function<void()> flush);
};

} // namespace krn

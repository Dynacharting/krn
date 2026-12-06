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
// such a record. Under `onUpdate` the same tick went out once per field, the
// early copies part-updated; ENC-1988 put `onUpdate` on the batch too.
//
// So a fan-out opens a batch around its deliveries. A node that joins values
// (a `Pack`, either policy) and is reached while a batch is open does not emit inline: it
// records which records changed and registers ONE flush, and the outermost
// batch runs every flush (in rank order, below) when the fan-out has handed
// the value to all of its outputs. Each changed record then goes out once,
// assembled from every field as it stands after the whole value has arrived.
//
// It is data-driven, not timed: the batch is exactly the synchronous extent of
// one value's delivery, the same on a pool-less replay as on a live strand
// (a fan-out never posts between its outputs). A node type that opens or
// defers to a batch needs no plumbing beyond this header.
//
// Batches nest; only the outermost one flushes, and it STAYS OPEN while it
// drains: a join a flush's emission reaches (directly, or through another
// fan-out) defers into the same drain rather than emitting inline. The drain
// runs the pending flush of LOWEST RANK first, then looks again, until none is
// left. A join's rank is learned from the data: a join that receives a value
// while another join is emitting (`EmitScope`) takes at least that join's rank
// + 1. So a join nearer the source always flushes before a join its output
// feeds, and the outer join of `Pack{x, y: Pack{..}}` sends one record with
// the inner record's new value, not one before it and one after. The rank is
// learned the first time the inner join's output reaches the outer one, which
// under onBucketClose is before the outer one can hold that bucket at all, so
// no re-send ever sees an unlearned rank. Joins form a DAG and a flush emits
// only downstream, so the drain ends.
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
  // Run `flush` when the outermost open batch on this thread drains, ordered
  // by `rank()` (read at drain time; ties in registration order). Only valid
  // while `open()`; returns false (and does nothing) otherwise.
  static bool defer(std::function<int()> rank, std::function<void()> flush);

  // The rank of the join emitting on this thread now, or -1.
  static int emittingRank() noexcept;
  // Held by a join around each downstream delivery of its records.
  class EmitScope {
  public:
    explicit EmitScope(int rank) noexcept;
    ~EmitScope();
    EmitScope(const EmitScope&) = delete;
    EmitScope& operator=(const EmitScope&) = delete;
  private:
    int prev_;
  };
};

} // namespace krn

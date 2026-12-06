// include/krn/nodes/DeliveryBatch.hpp
#pragma once
#include <functional>
#include <memory>

namespace krn::rt { class Strand; }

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

  // ENC-1996: an OUTERMOST batch even when others are open on this thread —
  // for a scope that is a different update from whatever encloses it (a
  // nested tick). It sets aside the pending flushes, depth and emitting rank,
  // drains its own as the outermost batch, then restores them.
  class Isolated {
  public:
    Isolated();
    ~Isolated();
    Isolated(const Isolated&) = delete;
    Isolated& operator=(const Isolated&) = delete;
  private:
    struct Saved;
    std::unique_ptr<Saved> saved_;
  };
};

// ENC-1996 — ONE INPUT TICK IS ONE UPDATE, also across separate Listeners.
//
// A `Tee` is not the only fan-out. The Dispatcher hands ONE tick to every
// Listener on every field it carries, one after another, on the ingress
// thread; a quote updates the `ask` Listener and the `bid` Listener together.
// A Pack joining them (`Pack{ask, bid}`) used to see two updates and send a
// torn `{new ask, old bid}` before the whole record, because each Listener
// posted its OWN strand task and no `DeliveryBatch` spanned the two.
//
// So the Dispatcher holds a `TickDelivery` around one tick's whole ingest
// (computer pushes, builtins, raw fields). While it is open on this thread a
// strand-bearing Listener does not post its delivery: it hands it to
// `TickDelivery::post`, which collects the tick's deliveries per strand, in
// order. When the tick ends, each strand gets ONE task that runs that strand's
// deliveries in the order they were made, inside a `DeliveryBatch` — so a join
// below two Listeners of one request DAG (which share its strand) emits each
// changed record once, after every Listener has delivered. A strand's tasks
// already ran one at a time in post order; the tick's deliveries were
// consecutive in it from this thread, and now they are one task, so nothing
// another ingress thread posts can land between them either.
//
// The scope also opens a `DeliveryBatch` on the ingress thread itself, which
// covers a DAG with no strand at all (a pool-less Dispatcher, the fill
// replay): its Listeners deliver inline, under that batch, and a join below
// them flushes when the tick ends. The inline strand (`inlineDagDrive`) is not
// collected: it already runs on this thread, so its deliveries run at once,
// under the same batch, exactly when the pool-less ones do — a GroupSplit a
// computer's push heads builds its child before the raw fan-out, in both.
// Like pool-less, it promises one record per tick under ONE ingress thread
// (the `inlineDagDrive` contract): with two ingress threads one tick's
// deliveries may run in two threads' batches, and a join may tear, as a
// pool-less DAG fed from two threads always could. Likewise a tick ingested
// from inside a node's `onValue` (no in-tree node does) queues behind the
// running inline task and joins the enclosing tick's update.
//
// What it does NOT cover: a Listener on the legacy bare-pool path (a pool and
// no strand). Each of its values is an independent pool task with no order
// at all (ENC-1005), so no batch can span them; `buildForRequest` gives every
// pooled DAG a strand, so a request never takes that path.
//
// EVERY TICK IS ITS OWN BOUNDARY. A tick ingested while another is open on
// this thread (a computer that calls the Dispatcher from `compute`, ENC-791)
// is a different tick, so it never joins the outer one: its scope collects
// its own deliveries, posts them when IT ends, and its batch is ISOLATED —
// it sets aside every flush pending on this thread, drains only its own as
// the outermost batch, and puts the others back. (A join that already holds
// a pending outer record when the inner tick reaches it folds the inner
// update into that outer flush, as it would inside a Tee's batch; a nested
// tick comes from a computer, before any delivery, so no in-tree path does.)
//
// A delivery that throws is logged and the rest of the tick's deliveries
// still run, as each did when it was its own strand task. A sample a pull node
// takes at the clock (`bindAtClock`) is still taken when the Listener is
// reached, mid-tick — only the delivery it returns is collected.
//
// One tick, one update, literally: two values for the SAME key in one tick (a
// computer's push and the raw field, or a flat builtin two fields write,
// ENC-1008) reach a join as one update holding the last of them.
class TickDelivery {
public:
  TickDelivery();
  ~TickDelivery();
  TickDelivery(const TickDelivery&) = delete;
  TickDelivery& operator=(const TickDelivery&) = delete;

  // Collect `fn` for `strand`, to run in one task with the tick's other
  // deliveries to it when the innermost open scope ends. Returns false (and
  // does nothing, leaving `fn` intact) when no scope is open on this thread:
  // post it yourself.
  static bool post(const std::shared_ptr<rt::Strand>& strand, std::function<void()>&& fn);

private:
  struct Groups;
  DeliveryBatch::Isolated batch_;   // the strandless (inline) deliveries
  std::unique_ptr<Groups> groups_;
  TickDelivery*           prev_;
};

} // namespace krn

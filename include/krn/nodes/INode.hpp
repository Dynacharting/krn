// include/krn/nodes/INode.hpp
#pragma once
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>

#include "krn/StreamValue.hpp"
#include "krn/AtomicStore.hpp"

namespace krn {

// ENC-1841 / ENC-1869: what a bucketing clock asks of the store readers it
// samples (`INode::declareAsOfLookback`).
struct AsOfDemand {
  // Keep each read key's versions this far behind its newest (>= 0).
  std::int64_t lookbackNs{0};
  // Told of every timed write to a read key (`AtomicStore::watchVersions`).
  // May be null: then only the lookback is declared.
  std::shared_ptr<AsOfWatcher> watcher;
  // ENC-1871: the clock's floor — the oldest time it may still sample as of.
  // When set, a read key keeps its versions back to it (not `lookbackNs`
  // behind the key's own newest). May be null: then `lookbackNs` rules.
  std::shared_ptr<const AsOfFloor> floor;
};

class INode {
public:
  INode() = default;
  virtual ~INode() = default;

  INode(const INode&) = delete;
  INode& operator=(const INode&) = delete;

  virtual void onValue(const StreamValue& sv) = 0;
  virtual void shutdown() noexcept = 0;

  // ENC-1005 / SPEC specs/2026-09-20-krn-join-correctness D3.
  //
  // "I re-post every value onto my own SERIALIZING executor, so do not
  // interpose a queue of your own in front of me."
  //
  // `Dispatcher` normally hands each notification to `ThreadPool::post`, which
  // is where per-DAG ordering is lost: the two sides of one tick (`ask`, then
  // `bid`) become two independent pool tasks and can reach the join in either
  // order. A node that answers true here is called INLINE on the ingress
  // thread instead, and is responsible for getting the work off that thread
  // itself — which a `rt::Strand` does, in post order.
  //
  // Only `nodes::Listener` overrides this, and only when it actually holds a
  // strand. Every other node — and every `Listener` on the legacy unordered
  // path — keeps the pool hop it has today, so this is inert for everything
  // that has not opted in.
  virtual bool deliversOnOwnExecutor() const noexcept { return false; }

  // ENC-1335 / SPEC specs/2026-09-20-krn-join-correctness D3 — THE PULL HALF.
  //
  // "My output is read from somewhere else, so WHEN I read it is part of my
  // semantics. Take my sample at the clock, not at my turn in the queue."
  //
  // A PUSH node computes from the value it is handed, so running it later
  // changes nothing: the value came with it. A PULL node — `AtomicAccessor`
  // above all, which discards its argument's `value` and `symbol` entirely —
  // computes from the `AtomicStore`, and the store is written by the ingress
  // thread one statement before the clock is posted. `Dispatcher::onTick` does,
  // per tick and in this order:
  //
  //     write the tick's atomics into the store   (IEventComputer / builtins)
  //     deliver the clock value to the Listener   (inline, ENC-1005)
  //
  // The Listener hands the clock to its `rt::Strand`, and the strand runs it on
  // a pool worker — by which time the ingress thread has moved on and written
  // tick n+1, n+2, … So the value a pull node emits is the store's content at
  // the moment the POOL got to it, not at the moment of the tick that caused
  // it. The emitted sequence duplicates some samples and skips others, and
  // which ones differs from run to run of the same binary. Measured for corpus
  // 51 ("5-period SMA of AAPL"): 20 of 20 runs differed from the per-tick truth
  // at threads=1, 2 and 4 alike.
  //
  // THIS IS NOT WHAT ENC-1005 FIXED, and the thread count proves it. D3's
  // strand orders the deliveries of one DAG against each other, and it does
  // that correctly here — one arrival per tick, in tick order. What it cannot
  // do is move the SAMPLE back to the tick it belongs to, because the strand
  // runs after the ingress thread has gone. A `Listener`-driven pull races the
  // store at ONE pool thread, which an ordering fix cannot reach.
  //
  // THE RULE. A node that answers true here is asked to BIND at clock time:
  // `bindAtClock` runs on the ingress thread, where the store is still
  // coherent with the tick, and returns a closure that DELIVERS the sample it
  // took. The caller posts that closure to its executor instead of posting
  // `onValue`. Sampling moves to the clock; the delivery stays off the ingress
  // thread, so D3's cost model is unchanged.
  //
  // THE RULE IS ADJACENCY, AND THAT IS NOT A SHORTCUT. Only a node sitting
  // directly at a clock hop is bound — the two hops are `nodes::Listener`
  // (the Dispatcher's clock) and `TreeBuilder`'s `CompositeRoot` (a fan-in's
  // clock fan-out, which filters and computes nothing and so can forward the
  // bind unchanged). A pull node further down a chain is NOT bound, and must
  // not be: binding it would require evaluating everything between the clock
  // and it on the ingress thread — a `Filter`'s predicate, a `Worker`'s
  // accumulator — which is the inline-the-whole-DAG design D3's cheap path was
  // struck for. Deeper placements keep execution-time sampling, which is their
  // own semantics, not a coherent reading of the clock.
  //
  // The hops have grown since: `Tee` (ENC-1848, a pure fan-out), `Switch`
  // (ENC-1850, its selector reads only the clock value, so routing at the bind
  // picks the branch delivery would), `GroupSplit` (ENC-1850, routing reads
  // only the key) and a `Chain`'s head. Under an event-time timer a deeper
  // placement is not "its own semantics" but look-ahead (chart-fill D-f), so
  // the timer's builder refuses one (`readsBehindClock` below).
  //
  // Measured reach in `tests/treebuilder/corpus_requests.json`: all 95
  // `AtomicAccessor` occurrences across the 272 entries sit at a bind point —
  // 81 as the head of `node` (directly downstream of the head `Listener`) and
  // 14 as the declared inputs of the 7 pull-only fan-ins (ids 111-115, 192,
  // 200), which `CompositeRoot` clocks. Zero sit deeper. See
  // `tests/dispatch/ClockCoherentPullTest.cpp`.
  //
  // A PARALLEL RULE, NOT A WIDENING of `deliversOnOwnExecutor()`. That
  // predicate answers *who posts*; this one answers *when the value is read*.
  // They are independent — `Listener` overrides the first and not the second,
  // `AtomicAccessor` the second and not the first — and folding them together
  // would make one bool mean two things.
  virtual bool samplesAtClock() const noexcept { return false; }

  // Take the sample NOW; return a closure that delivers it. Called only when
  // `samplesAtClock()` is true, and called on the clock's own thread.
  //
  // AN EMPTY RETURN MEANS "sampled, and there is nothing to deliver" — never
  // "I did not sample". That distinction is the whole reason this returns a
  // closure rather than a value: an `AtomicAccessor` whose field is not in the
  // store yet emits nothing, and a caller that read an empty result as "fall
  // back to onValue()" would re-read the store later and manufacture exactly
  // the phantom arrival this fix removes (corpus 51, tick 0: 12 arrivals from
  // 12 ticks where the truth is 11).
  virtual std::function<void()> bindAtClock(const StreamValue& clock) {
    (void)clock;
    return {};
  }

  // ENC-1761: true when `bindAtClock` is not a pure sample but MOVES A CLOCK —
  // an event-time timer (`Interval`, `BucketTime`), or a clock hop that binds
  // one. An event-time timer re-binds its pull child on every value and keeps
  // only the latest bind, which is right for a sample and wrong for a clock: a
  // timer bound that way loses the pulses it fires. So a timer refuses such a
  // child on its bind path (the build fails loudly instead of emitting nothing).
  virtual bool bindAdvancesClock() const noexcept { return false; }

  // ENC-1841 (chart-fill D-g): a bucketing clock (`BucketTime`) samples its
  // pull child as of event times reaching `lookbackNs` behind the newest it
  // has seen — a late value re-fires its own bucket within the declared
  // lateness. A node that reads a store at the clock keeps that much history
  // (`AtomicAccessor` declares it on the `AtomicStore`); a pure clock hop
  // forwards it to the targets it binds. Called once, at build, by the clock's
  // constructor. Default: nothing to keep.
  //
  // ENC-1869: the demand also names the clock's `watcher`. A store reader
  // registers it on every key it reads, so a timed write to that key that the
  // clock itself never sees (a quote-only straggler under a trade clock, a
  // cross-symbol read) still reaches the clock and re-samples the bars it
  // changes. A hop forwards the whole demand unchanged — new fields need no
  // forwarder change.
  virtual void declareAsOfLookback(const AsOfDemand& demand) { (void)demand; }

  // ENC-1841: after a late value at `sinceNs`, the end of the event-time range
  // in which this node's as-of sample may have changed — a bar whose last
  // event is in [sinceNs, end) must be re-sampled, one at or after `end` reads
  // the same as before. A store reader answers from the store; a clock hop
  // answers the max over the targets it binds. Default: unknown, so forever
  // (re-sample every later bar). Asked only of a node that samples at the
  // clock, on the clock's thread.
  virtual std::int64_t asOfChangedUntil(std::int64_t sinceNs) {
    (void)sinceNs;
    return std::numeric_limits<std::int64_t>::max();
  }
  // ENC-1764 (chart-fill SPEC D-p, decision A): THE WARM-UP-SATISFIED CONTRACT.
  // A node whose fill declaration sets `reportsWarmup` cannot have its warm-up
  // planned from a span or a count — it holds state of unbounded age (a last
  // value, a join barrier) or counts values that a filter or a window upstream
  // re-rates. So it answers here, during replay: true once it has seen the
  // history its declaration names, false until then. The region evaluator
  // asks (through `engine::WarmupLedger`) when the replay reaches the region's
  // lower edge, and widens the replay backward by whole ingested windows until
  // every such node says true; if the data runs out first, the affected
  // buckets are answered as no data.
  //
  // MONOTONE: once true it stays true for the rest of the replay, so an
  // evaluator may also poll after x0 and start emitting where it turns true.
  // EXCEPT (ENC-1902) a node that carries a silence: a dropper (Filter,
  // Switch) answers false while a dropped cold value is not yet marked on a
  // passed one, a GroupSplit while a child is not warm or was built after it
  // answered true, an Aggregate while its barrier's phase is unproven. The
  // evaluator reads the ledger again after the replay's last record for
  // those (`engine::WarmupLedger`).
  // ENC-1839: the answer is judged on the warm/cold bit, not on counts — a
  // node is warm once the state its next output reads holds only warm values
  // (a Worker fed by a cold Worker is not warm merely because it is full), so
  // chained history answers correctly and the walk no longer refuses it.
  //
  // `nullopt` = this node does not report. For a node that declares
  // `reportsWarmup`, that is a defect the ledger surfaces, never "satisfied".
  // Called on the replay thread between values, never concurrently with them.
  virtual std::optional<bool> warmupSatisfied() const noexcept { return std::nullopt; }
  // ENC-1850 (chart-fill D-f): true when a value handed to this node reaches a
  // store reader (a node that `samplesAtClock`) that is NOT bound at the
  // clock — it is fed by a stage before it (`Chain[Expr, AtomicAccessor]`,
  // `Chain[AtomicAccessor, AtomicAccessor]`), so it reads when that stage
  // delivers. Under an event-time timer that is the bucket's hand-out, after
  // the next bucket's first value was written: look-ahead. A timer refuses a
  // child that answers true. `ChainRoot` answers it from its stages; a clock
  // hop forwards it from exactly the targets it hands the clock value to, so
  // a subtree the value never reaches (a self-clocked fan-in input, a
  // materialize-only GroupSplit child, a Let binding) is never asked.
  virtual bool readsBehindClock() const noexcept { return false; }

  // ENC-1854 (chart-fill D-f): true when a value handed to this node never
  // reaches its downstream AT THE MOMENT IT IS HANDED — a window keeps it for
  // a later bucket's clock (`BucketTime`, `Interval`, `TumblingWindow`), a
  // fan-in's clock fan-out hands it only to inputs its own builder judged, a
  // `Ref`'s stub drops it. The builder uses it to tell whether a clock (or an
  // upstream stage) handed to a node makes a CURRENT value arrive downstream.
  // The default, false, is the conservative answer: a node that does not say
  // is treated as passing the value on now, which can only refuse a join
  // (`tree::HandOut`), never let a look-ahead through. Wrappers answer from
  // what they hand the value to.
  virtual bool withholdsValue() const noexcept { return false; }
};

} // namespace krn

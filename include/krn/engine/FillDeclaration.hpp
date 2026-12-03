#pragma once
#include <cstdint>
#include <functional>
#include <limits>
#include <string>
#include <utility>
#include <vector>

namespace krn::util { class Config; }

namespace krn::engine {

// ENC-1764 — chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1,
// D-o, D-p.
//
// Every node type, event computer and atomic provider DECLARES whether it is
// replayable and how much history it needs before its first correct output.
// `krn_fill` replays a tree's raw inputs over a region's event-time range plus
// the warm-up this declaration sums to, so the declaration is what decides both
// whether a tree may be filled at all and how far back the replay starts.
//
// UNDECLARED MEANS UNFILLABLE. Nothing defaults to "replayable": a plugin that
// registers a node type, a computer or a provider and says nothing about it
// makes every tree that can reach it unfillable, and the walk
// (`krn/engine/Fillability.hpp`) names it. The plugin owner declares it
// (SPEC D-e). A new type therefore needs no change anywhere in the fill path —
// only its own declaration, written beside its registration.

// How much history a component needs, as D-p states it: a span of EVENT time,
// or a count.
//
//   * `spanNs` — event-time nanoseconds before the first output that must be
//     correct (a window of period P needs P, to complete the bucket that
//     straddles the region's lower edge). PLANNED: the replay starts at least
//     the summed span before the region's lower edge.
//   * `count`  — how many values the component must have seen.
//       - For an event computer or a provider: raw records of the stream before
//         the region's lower edge. PLANNED, and checked by the evaluator.
//       - For a NODE: values arriving at that node's input. A filter, a sparse
//         field or a window with empty buckets upstream re-rates those, so a
//         node count cannot be planned; such a node sets `reportsWarmup` and
//         the count is descriptive only.
//
// Both saturate rather than overflow, so "all of it" may be declared as the
// maximum value.
struct HistoryDepth {
  std::int64_t  spanNs { 0 };
  std::uint64_t count  { 0 };

  HistoryDepth& operator+=(const HistoryDepth& o) noexcept {
    constexpr auto kMaxSpan  = std::numeric_limits<std::int64_t>::max();
    constexpr auto kMaxCount = std::numeric_limits<std::uint64_t>::max();
    const std::int64_t a = spanNs < 0 ? 0 : spanNs;
    const std::int64_t b = o.spanNs < 0 ? 0 : o.spanNs;
    spanNs = (a > kMaxSpan - b) ? kMaxSpan : a + b;
    count  = (count > kMaxCount - o.count) ? kMaxCount : count + o.count;
    return *this;
  }
  friend bool operator==(const HistoryDepth&, const HistoryDepth&) = default;

  // ENC-1904: the component-wise maximum — what two needs over ONE stream of
  // records amount to together (both are met once the larger is).
  static HistoryDepth larger(const HistoryDepth& a, const HistoryDepth& b) noexcept {
    return HistoryDepth{a.spanNs > b.spanNs ? a.spanNs : b.spanNs,
                        a.count > b.count ? a.count : b.count};
  }
};

// One component's declaration.
struct FillDeclaration {
  // True iff the component's output is a pure function of the data replayed
  // into it — it reads no wall clock, starts no timer, and does not depend on
  // how records of DIFFERENT streams interleave (D-o). A component that cannot
  // say so declares false and gives `reason`, which the walk reports.
  bool         replayable { false };
  HistoryDepth depth      {};
  std::string  reason     {};   // why not replayable; reported verbatim

  // NODES ONLY — decision A for D-p (2026-12-01): warm-up that cannot be
  // planned is CHECKED DURING REPLAY. A node that holds state of unbounded age
  // (a last value, a join barrier) or counts values at its own input sets
  // this and overrides `INode::warmupSatisfied()`; the region evaluator
  // widens the replay backward by whole ingested windows until every such node
  // reports true, and answers the buckets it cannot warm as no data. A node
  // that sets this and does not override that method never reports satisfied.
  bool reportsWarmup { false };

  // NODES ONLY — the node builds its sub-nodes when their first value
  // arrives (GroupSplit), so they may not exist when warm-up is judged: a
  // child built inside the region starts cold, and may be SILENT where live's
  // is not. In a tree that holds history such a node must also declare
  // `tracksWarmth` and `reportsWarmup` — it reports its children's warm-up,
  // and a child built after the ledger was read (ENC-1902) — or the walk
  // refuses it.
  bool buildsLazily { false };

  // NODES ONLY — ENC-1839 (chart-fill SPEC D-p, M4). The node carries the
  // warm/cold bit (`StreamValue::warm`) on every value it emits: its input's
  // bit for a pass-through, and for a node that holds history, cold until its
  // whole declared history was built from warm inputs. A node that holds
  // history (a span, a count, or `reportsWarmup`) and does NOT declare this is
  // refused by the walk: the region evaluator keeps only warm outputs, so a
  // stateful node that copies its input's bit would pass a cold result as
  // warm. A stateless node needs nothing: it keeps its input's bit by copying
  // the value (`StreamValue out = sv;`), and a fresh value defaults to cold.
  bool tracksWarmth { false };

  // NODES ONLY — ENC-1839. The node drops or routes a value by what the value
  // IS (Filter's predicate, Switch's selector). On a cold value that decision
  // may differ from live's, and a dropped value leaves no cold mark: a window
  // downstream sees only the values that passed and can judge a bucket warm
  // while it lacks values live put in it. ENC-1902: in a tree that holds
  // history such a node must also declare `tracksWarmth` — it sends the next
  // value it passes (per branch) out cold after dropping a cold one — and
  // `reportsWarmup` — `warmupSatisfied()` false until it has — or the walk
  // refuses it. Alone, over raw values, it is exact: raw values are warm.
  bool dropsByValue { false };

  // NODES ONLY — what the node reads at execution time, so the walk can follow
  // it to the components that produce it without knowing the node's shape.
  //   * `reads`   — atomic keys of the stream the node reads (pushed or
  //     pulled). The walk refuses a Dispatcher builtin key and checks the
  //     declaration of any atomic provider whose namespace the key names.
  //   * `streams` — stream keys the node reads explicitly. A tree that reads
  //     more than one stream depends on multi-symbol interleaving and is
  //     refused (D-o).
  std::vector<std::string> reads   {};
  std::vector<std::string> streams {};

  // ENC-1865 — the L1 sources the component reads, by name. Chart-fill SPEC
  // D-i: the krn-data planner replays a tree from the UNION of these over
  // every component the walk accepts (`FillAnalysis::l1Sources`), and it, not
  // the engine, rules on a union it cannot serve (D-i: no tree reads both
  // `trades` and the book for one symbol and window).
  //
  // The names are OPAQUE to the engine, which names no record type
  // (ENC-1557): the planner knows them. Today it knows "trades" (the trades
  // table) and "mbo" (the order book's raw MBO). A new L1 source is a new name
  // here and in the planner, and no change in the engine.
  //
  // DEFAULT: EMPTY — "this component reads no L1 source itself". That is what
  // every declaration the engine itself makes is: a node reads atomic keys and
  // stream values, never an L1 table, and the sources behind those keys are
  // declared by the computers and providers that write them. Defaulting to a
  // source instead would assert a dependency nobody declared and steer the
  // planner silently. A computer or provider that consumes L1 records must
  // name its source; an empty name is refused by the walk.
  std::vector<std::string> l1Sources {};

  // ENC-1843 — EVENT COMPUTERS ONLY (chart-fill SPEC M6, D-g history = live).
  // True iff every store write the computer makes is timed through
  // `ComputeContext` (`setAt`, `setVersions`), and a late tick rewrites every
  // later version it changes, so a bar re-read as of its own event time reads
  // what the event-time-ordered fill computes. A computer whose value depends
  // on earlier ticks (a running sum, a moving average) needs `setVersions` for
  // that; one whose value depends on its own tick alone needs only `setAt`.
  //
  // DEFAULT FALSE, and false is REFUSED, never approximated: the fill walk
  // refuses every tree while such a computer is registered (a live bar that
  // took a late tick would differ from the fill), and a live tree whose clock
  // re-reads bars by event time (a `BucketTime` with a pull child) is refused
  // at build (`Dispatcher`'s as-of gate). Undeclared counts as false.
  bool asOfWrites { false };

  // ENC-1904 — EVENT COMPUTERS ONLY (chart-fill SPEC D-p). The warm-up of each
  // OUTPUT FIELD the computer writes or notifies, when they differ (a market
  // computer's raw-price pass-through needs none, its SMA-200 needs 200
  // trades). Declared by the plugin, beside its registration; the engine
  // names no field.
  //
  //   * NOT DECLARED (`outputsDeclared` false, the default): the single
  //     per-computer `depth` applies to every tree and every value the
  //     computer produces — the fallback, unchanged from ENC-1764 / ENC-1839.
  //   * DECLARED (`withOutput`, which sets `outputsDeclared`): the list is the
  //     computer's COMPLETE set of output keys. The fill walk adds, for this
  //     computer, only the warm-up of the listed fields the tree reads (their
  //     maximum: one computer, one stream of records), and nothing for a tree
  //     that reads none of them — a raw-only tree fills from the first record.
  //     The warm/cold bit (`StreamValue::warm`) of a value the computer
  //     notifies or writes under a listed field is judged by that field's
  //     depth. A value under a field it did NOT list is a declaration defect
  //     and is NEVER warm (undeclared means cold): the walk plans nothing for
  //     it, the region evaluator widens on the cold bit until the data runs
  //     out, and answers no data. A missing entry never makes a value warm.
  //     `depth` is then unused.
  //
  // A listed field's depth is ALL the history its value needs, including the
  // warm-up of any store key the computer reads to make it (an output built
  // from another computer's SMA-200 needs that SMA's 200 records too). The
  // engine cannot see that dependency, so the walk plans exactly what is
  // declared here: a depth that omits an input's warm-up under-plans.
  //
  // A field listed twice takes the larger of its depths. An empty field name
  // is a declaration defect, refused by the walk.
  struct OutputDepth {
    std::string  field;
    HistoryDepth depth;
  };
  bool                     outputsDeclared { false };
  std::vector<OutputDepth> outputDepths    {};

  // ENC-1920 — EVENT COMPUTERS ONLY (chart-fill SPEC D-g, history = live).
  // True iff the computer implements `IEventComputer::onLateRead`: asked
  // about a key whose reader appeared after the stream's data started
  // flowing, it writes that key back as far as the reader can look before
  // the reader's first read, and says from when the answer is exact.
  //
  // DEFAULT FALSE, and false is REFUSED, never approximated, for any tree in
  // which a lazily built node (`buildsLazily`, e.g. a GroupSplit) has a node
  // below it that reads one of the computer's keys: such a child is built
  // mid-replay, and without the answer its first read finds the key only if
  // some other request happened to read it (co-tenancy), so live != fill.
  // "One of its keys": a listed output when the computer declares its outputs
  // (`withOutput`), else any key (a computer may write any field).
  bool answersLateReads { false };

  static FillDeclaration replayableWith(HistoryDepth d = {}) {
    FillDeclaration f;
    f.replayable = true;
    f.depth      = d;
    return f;
  }
  static FillDeclaration replayableReportingWarmup(HistoryDepth d = {}) {
    auto f = replayableWith(d);
    f.reportsWarmup = true;
    return f;
  }
  static FillDeclaration notReplayable(std::string why) {
    FillDeclaration f;
    f.replayable = false;
    f.reason     = std::move(why);
    return f;
  }

  // A copy that also reads L1 source `source` (ENC-1865).
  FillDeclaration readingL1(std::string source) const {
    FillDeclaration f = *this;
    f.l1Sources.push_back(std::move(source));
    return f;
  }

  // A copy that declares `asOfWrites` (ENC-1843).
  FillDeclaration writingAsOf() const {
    FillDeclaration f = *this;
    f.asOfWrites = true;
    return f;
  }

  // A copy that declares output field `field` with its own warm-up `d`
  // (ENC-1904); it makes the output list declared, and so complete.
  FillDeclaration withOutput(std::string field, HistoryDepth d = {}) const {
    FillDeclaration f = *this;
    f.outputsDeclared = true;
    f.outputDepths.push_back(OutputDepth{std::move(field), d});
    return f;
  }

  // A copy that declares `answersLateReads` (ENC-1920).
  FillDeclaration answeringLateReads() const {
    FillDeclaration f = *this;
    f.answersLateReads = true;
    return f;
  }

  // A copy that declares `tracksWarmth` (ENC-1839).
  FillDeclaration trackingWarmth() const {
    FillDeclaration f = *this;
    f.tracksWarmth = true;
    return f;
  }
};

// The declaration of an event computer or an atomic provider. A function of
// the engine config, because a depth commonly is (`taHistoryMax`, TA periods).
using ComponentFillFn = std::function<FillDeclaration(const util::Config&)>;

} // namespace krn::engine

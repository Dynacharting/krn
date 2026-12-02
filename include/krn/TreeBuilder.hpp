#pragma once

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "krn/OutputKey.hpp"
#include "krn/Span.hpp"
#include "krn/StreamValue.hpp"
#include "krn/nodes/EmitPolicy.hpp"
#include "krn/nodes/HistoryBound.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/Strand.hpp"
#include "krn/rt/ThreadPool.hpp"
#include <rapidjson/document.h>

namespace krn {

// Forward declarations of runtime dependencies
class AtomicStore;
class Dispatcher;
namespace engine { class WarmupLedger; }   // krn/engine/Fillability.hpp

namespace tree {

  struct HandOut;   // ENC-1854, below

  // Build-time scope for let-bindings (ENC-647). A `Let` node installs a scope
  // while building its body; each `Ref` resolves the binding name against the
  // scope chain and registers its downstream as a consumer. After the body is
  // built, the Let builds each referenced binding's producer once and fans it
  // out (via Tee) to its consumers — turning the tree into a reuse DAG.
  //
  // Build-time only: producers and consumers are wired during buildOne and the
  // scope is dead afterwards, so Ref is unsupported inside lazily-built
  // subtrees (e.g. GroupSplit children).
  struct BindingScope {
    const rapidjson::Value* bindings { nullptr };   // the "bindings" object
    BindingScope*           parent   { nullptr };   // enclosing scope, if any
    // Referenced binding name -> the consumer nodes that should receive it.
    std::map<std::string, std::vector<std::shared_ptr<INode>>> consumers;
    // ENC-1852: for each consumer above, in the same order, whether a node
    // after it reads the store — the `Deps::downstreamReads` /
    // `afterDownstreamReads` its `Ref` was built with. The binding's producer
    // is built with them, since its value travels to those consumers.
    struct ConsumerReads { bool reads{false}; bool afterReads{false}; };
    std::map<std::string, std::vector<ConsumerReads>> consumerReads;
    // ENC-1854: for each consumer above, in the same order, the `Deps::handOut`
    // its `Ref` was built with. The binding's producer feeds them all.
    std::map<std::string, std::vector<std::shared_ptr<HandOut>>> consumerHandOut;
  };

  // ENC-1854 / chart-fill SPEC D-f (no look-ahead) — WHEN the values that
  // reach a downstream belong, relative to the clock that delivers them.
  //
  // A window node (`BucketTime`, `Interval`, `TumblingWindow`) samples bucket
  // N as of N's last value and hands it on only when a LATER value — the next
  // bucket's first — moves its clock: its output is LATE. A value that reaches
  // a downstream without passing through a window is CURRENT: it belongs to
  // the clock delivering it (a store read taken now, the clock value, a
  // Listener's own value). One downstream can receive both (a `Switch` with a
  // window in one branch, a `Listener` or a `Ref` inside a window's child).
  //
  // A join that receives late and current values pairs bucket N with a value
  // from after N, whatever its inputs' order, so `buildForRequest` refuses it.
  // The census of every registered type is in TreeBuilder.cpp.
  //
  // Who marks: a window marks its `Deps::handOut` late; a `Listener` marks
  // its own current (its values are its own clock's); a fan-in (or `Let`)
  // marks each input its clock drives current — late under a window's pulse
  // (`Deps::underPulse`) — unless the input's head withholds the value
  // (`INode::withholdsValue`). A fan-in gives each input a fresh mark feeding
  // its own; a `Let` gives each producer one feeding its `Ref`s'; a stage
  // feeding a node that withholds the value gets a mark that feeds nothing.
  // Every other builder copies `Deps`, so a new pass-through or push type
  // needs no change. A new type that DELAYS its output must mark late
  // (`markWindowHandsOut`, below; its child built with `pulseChildDeps`) and
  // answer `withholdsValue`.
  //
  // ENC-1857: a join pairs late inputs by their bucket key (`bucketStartMs`).
  // Each late mark also records WHICH window made it (`lateFrom`: the
  // window's JSON spec) and whether that window stamps no bucket (`Interval`,
  // or any type whose output-key declaration names no event-time key). A join
  // can take an unkeyed window's value only as its latest, whose bucket
  // depends on that window's clock and on the join's input order, so a join
  // holding one beside a late value from any OTHER window is refused. Values
  // read at one window's pulse (a join inside its child) share its origin.
  struct LateFrom {
    const void* origin { nullptr };
    bool        unkeyed { false };
    friend bool operator==(const LateFrom&, const LateFrom&) = default;
  };
  struct HandOut {
    bool late{false};
    bool current{false};
    std::vector<LateFrom> lateFrom;                // ENC-1857
    std::vector<std::shared_ptr<HandOut>> feeds;   // reached by this one's values
    void markLate(LateFrom from) {
      for (const auto& h : lateFrom) if (h == from) return;
      late = true;
      lateFrom.push_back(from);
      for (auto& f : feeds) if (f) f->markLate(from);
    }
    void markCurrent() {
      if (current) return;
      current = true;
      for (auto& f : feeds) if (f) f->markCurrent();
    }
  };

  // ENC-1854: the fan-ins of one build, checked once every `Let` producer is
  // built (a producer is built after the body holding its `Ref`s, so an input
  // that is only a `Ref` is not known to be late until then).
  struct JoinCensus {
    struct Join {
      std::string type;
      std::vector<std::pair<std::string, std::shared_ptr<HandOut>>> inputs;
    };
    std::vector<Join> joins;
  };

  // ENC-1851 — the bucket keys each history-keeping node (`Pack`, `Aggregate`,
  // `Worker`) must keep for re-sends, by the address of its JSON spec, as the
  // key flow computed them from the declared lateness upstream of it
  // (`KeyFlowContext::boundHistory`).
  using HistoryBounds = std::unordered_map<const rapidjson::Value*, HistoryBound>;

  // Dependencies needed to build a tree
  struct Deps {
    AtomicStore*      store      { nullptr };   // for AtomicAccessor
    rt::ThreadPool*       pool       { nullptr };   // for Listener queues
    Dispatcher* dispatcher { nullptr };   // for Listener wiring
    BindingScope*     bindingScope { nullptr }; // active let-binding scope (ENC-647)

    // ENC-1005 / SPEC specs/2026-09-20-krn-join-correctness D3, D4.
    //
    // THE REQUEST DAG's serializing executor. ONE per request — shared by every
    // Listener the request builds, which is precisely what orders the two sides
    // of a join against each other. `ClientSession::handleSubscribe` mints one
    // per subscription; `buildForRequest` mints one when the caller did not, so
    // the ordering guarantee is a property of the DAG rather than of the
    // caller's discipline.
    //
    // PER-REQUEST, NOT PER-SYMBOL (D4). A per-symbol shard puts the two sides
    // of a cross-symbol join on two shards with no ordering relation at all,
    // which would make the 23 cross-streamKey `Aggregate` corpus requests
    // permanently unfixable rather than merely broken. `Aggregate` and `Pack`
    // hold pending state for the REQUEST, so the request is the unit.
    //
    // Sub-builds (`Let` bodies, fan-in inputs) copy `Deps` and MUST keep this
    // pointer: two strands inside one DAG is two orderings, i.e. none.
    //
    // CONSTRUCT A `Deps` PER REQUEST. `buildForRequest` mints only when this is
    // null, so a caller that hoists one `Deps` out of a loop hands every
    // subscription the SAME strand and serialises them all against each other —
    // silently, and it is exactly the per-session granularity the comment at
    // `ClientSession::handleSubscribe` explains why not to have. Both current
    // callers build `Deps` inside the per-request scope; the hazard is that
    // hoisting it reads as a pure cleanup. Honouring a supplied strand is
    // deliberate and gated (`ACallerSuppliedStrandIsUsedNotReplaced`), so this
    // cannot be fixed by ignoring the field — only written down.
    //
    // THE TIMER GAP IS CLOSED (ENC-1761). This used to say the strand did NOT
    // order `Interval`, `BucketTime` and `TumblingWindow`, which carried their
    // own `std::thread` and posted straight to the pool — a second, unordered
    // producer inside the DAG (measured on `Tee{Listener, Interval}`: max 4
    // concurrent arrivals). Under chart-fill D-f they own no thread: they run
    // on event time, inside the `onValue` of the value that moves their clock,
    // so every value in the DAG now enters through a `Listener` and travels
    // the strand.
    std::shared_ptr<rt::Strand> strand;

    // ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the request's
    // declared emit policy for its Record (`Pack`) producers. Set by
    // `buildForRequest` from the request's top-level `emit` member; sub-builds
    // copy `Deps`, so every Pack in the DAG (Let bindings, fan-in inputs,
    // GroupSplit children) sees the same policy. See krn/nodes/EmitPolicy.hpp.
    EmitPolicy emit { EmitPolicy::OnUpdate };

    // ENC-1764 (chart-fill D-p, decision A). Null in live. When set — by the
    // region evaluator, per replay — `buildOne` records every node it builds
    // whose fill declaration `reportsWarmup`, so the evaluator can ask whether
    // the replay has warmed them all up (see `INode::warmupSatisfied`).
    // Sub-builds copy `Deps`, so lazily built GroupSplit children are
    // recorded too.
    std::shared_ptr<engine::WarmupLedger> warmup;
    // ENC-1851 — set by `buildForRequest` from the key flow; sub-builds copy
    // it, and a GroupSplit re-addresses it onto its copied child JSON. A node
    // whose spec is not in it (a direct `buildOne`, or a plugin combinator
    // whose sub-nodes the key flow does not visit) keeps only the safety cap.
    std::shared_ptr<const HistoryBounds> historyBounds;

    // ENC-1852 / chart-fill SPEC D-f (no look-ahead) — what the builder knows
    // about the nodes AFTER the `downstream` a node is built into. Both are
    // relative to that `downstream`, and a sequential builder (`Chain`, the
    // request's `pipeline` and `node`) moves them one stage up as it builds
    // tail-first (`feeding` in TreeBuilder.cpp). Every other sub-build copies
    // `Deps` and keeps them, which is right because its subtree emits into the
    // same downstream (a Tee output, a Switch case, a timer's child, a
    // GroupSplit child) or into a fan-in port, which reads nothing and hands
    // on to the fan-in's own downstream. A `Let` sets them for each binding
    // from its `Ref`s. So a new node type needs nothing to keep them right.
    //
    //   downstreamReads      — a value handed to `downstream` reaches a node
    //                          that reads the store (`samplesAtClock`) or a
    //                          reader behind a stage (`readsBehindClock`),
    //                          `downstream` itself included.
    //   afterDownstreamReads — the same for a value `downstream` emits, i.e.
    //                          strictly after it.
    //
    // A window node (`BucketTime`, `Interval`, `TumblingWindow`) hands its
    // output on when a LATER value closes the bucket, after the Dispatcher
    // wrote that value to the store; it refuses to build when a reader is
    // waiting after it. Callers leave both false.
    bool downstreamReads      { false };
    bool afterDownstreamReads { false };

    // ENC-1854 — see `HandOut` and `JoinCensus` above. `handOut` describes
    // the downstream this node is built into; `joins` collects the fan-ins
    // for one check at the end of the build (`buildForRequest`, or the
    // outermost `Let` when a caller builds without one). Both may be null.
    std::shared_ptr<HandOut>    handOut;
    std::shared_ptr<JoinCensus> joins;
    // ENC-1854: inside a window's child, the clock that drives a node is the
    // window's pulse (bucket N's last value), so a value it makes is late.
    bool underPulse { false };
    // ENC-1857: which window's pulse (its JSON spec), and whether that pulse
    // stamps no bucket key (`Interval`). Set with `underPulse`.
    const void* pulseOrigin  { nullptr };
    bool        pulseUnkeyed { false };
  };

  // ENC-1851: the bound recorded for `spec`, or the default (cap only).
  HistoryBound historyBoundFor(const Deps& deps, const rapidjson::Value& spec);

  // ENC-1854 / ENC-1857 — what a WINDOW node type's builder calls (engine or
  // plugin), so a new window type needs nothing beyond its output-key
  // declaration: `pulseChildDeps` gives the Deps its child is built with
  // (driven by this window's pulse), and `markWindowHandsOut` marks its
  // output late, from itself. Whether it stamps a bucket key a join can pair
  // it by is read from the type's `declareOutputKeys` (an event-time key);
  // without one it is treated as `Interval` (unkeyed).
  bool windowStampsBucket(const std::string& type, const rapidjson::Value& spec);
  void markWindowHandsOut(const Deps& deps, const std::string& type,
                          const rapidjson::Value& spec);
  Deps pulseChildDeps(const Deps& deps, const std::string& type,
                      const rapidjson::Value& spec);
  // ENC-1851: records in `to` each bound `from` holds for a node of `orig`,
  // against the matching node of `copy` (a deep copy of `orig`).
  void readdressHistoryBounds(const HistoryBounds& from, const rapidjson::Value& orig,
                              const rapidjson::Value& copy, HistoryBounds& to);

  // Result of buildForRequest – head plus the downstream chain.
  // `keepAlive` retains every pipeline node to prevent weak_ptr expiry.
  struct BuiltChain {
    std::shared_ptr<INode> head;
    std::vector<std::shared_ptr<INode>> keepAlive;
    // ENC-1763 / chart-fill SPEC D-k: the output keys the tree's bucketing
    // nodes declare, resolved by `resolveOutputKeys`. Empty for a tree that
    // buckets nothing. The session reports them in its `subscribed` ack.
    std::vector<OutputKey> keys;
  };

  // ENC-1763 — the resolved output keys of a subscribe request: every key a
  // node in `node` / `pipeline` / `stages` declares
  // (`engine::NodeTypeRegistry::declareOutputKeys`), each validated, identical
  // declarations merged, in first-declared order. Throws std::runtime_error on
  // an invalid key, on two differing declarations of one key, and on two
  // event-time keys. Builds nothing; `buildForRequest` calls it first.
  std::vector<OutputKey> resolveOutputKeys(const rapidjson::Value& request);
  // ENC-1851: also hands back each history-keeping node's bound, and refuses a
  // tree whose declared lateness needs more than `kMaxHistoryKeys` of it.
  std::vector<OutputKey> resolveOutputKeys(const rapidjson::Value& request,
                                           HistoryBounds* bounds);

  // Convenience alias for Worker functions
  using Fn = std::function<ArgType(Span<const ArgType>)>;

  // ---- Low level builders (used internally & for tests) ----

  // Build a single node from JSON spec.
  //  - defaultStreamKey: used when spec omits explicit "streamKey"
  //  - downstream   : parent node (may be nullptr at the tail)
  std::shared_ptr<INode> buildOne(
    const rapidjson::Value& spec,
    const std::string&      defaultStreamKey,
    const Deps&             deps,
    std::shared_ptr<INode>  downstream = nullptr
  );

  // Build a whole tree (root spec is usually the "tree" object from a request)
  std::shared_ptr<INode> buildTree(
    const rapidjson::Value& rootSpec,
    const Deps&             deps
  );

  // ---- Public helpers used by other core components ----

  // Build a pipeline from spec → terminal
  std::shared_ptr<INode> buildNode(
    const rapidjson::Value& spec,
    const std::string&      defaultStreamKey,
    const Deps&             deps,
    std::shared_ptr<INode>  terminal
  );

  // Build a simple AtomicAccessor, optionally wrapped in an Interval poller.
  // The poll runs every `pollMs` of EVENT time (ENC-1761): the returned head is
  // the Interval, and the timed values the caller feeds it move its clock. No
  // pool is needed.
  std::shared_ptr<INode> buildSimple(
    const std::string&      streamKey,
    const std::string&      field,
    int                     pollMs,
    const Deps&             deps,
    std::shared_ptr<INode>  terminal
  );

  // High-level entry: given a **validated request JSON**, build a
  // Listener head wired into the rest of the tree that terminates
  // at `terminal` (usually a Responder).
  BuiltChain buildForRequest(
    const rapidjson::Value& requestJson,
    const Deps&             deps,
    std::shared_ptr<INode>  terminal
  );

} // namespace tree
} // namespace krn

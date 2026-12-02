#pragma once

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "krn/OutputKey.hpp"
#include "krn/Span.hpp"
#include "krn/StreamValue.hpp"
#include "krn/nodes/EmitPolicy.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/Strand.hpp"
#include "krn/rt/ThreadPool.hpp"
#include <rapidjson/document.h>

namespace krn {

// Forward declarations of runtime dependencies
class AtomicStore;
class Dispatcher;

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

  // ENC-1854 / chart-fill SPEC D-f (no look-ahead) — WHEN a value reaches the
  // downstream it was built into, relative to the clock that sampled it.
  //
  // A window node (`BucketTime`, `Interval`, `TumblingWindow`) samples bucket
  // N as of N's last value and hands it on only when a LATER value — the next
  // bucket's first — moves its clock. Everything else in the registry hands
  // on at the clock that produced the value. So a value reaching a fan-in's
  // input port is either LATE (a window is on its path: it belongs to an
  // earlier time than the clock delivering it) or CURRENT (it belongs to the
  // clock delivering it — a store read taken now, a Listener's value, the
  // clock value itself).
  //
  // A join that pairs the two pairs bucket N with a value from after N: the
  // current input was read at, or after, the clock that closed N. That is
  // look-ahead whatever the inputs' order, so `buildForRequest` refuses such
  // a join. The census of every registered type is in TreeBuilder.cpp.
  //
  // A window builder marks the `handOut` of the `Deps` it was built with; a
  // fan-in gives each input a fresh one that feeds its own (a join over a
  // late input hands on late); a `Let` gives each producer one that feeds its
  // `Ref`s'. Every other builder copies `Deps`, so a new pass-through or push
  // type needs no change. A new type that DELAYS its output past the clock
  // that produced it must call `markLate` on `deps.handOut`.
  struct HandOut {
    bool late{false};
    std::vector<std::shared_ptr<HandOut>> feeds;   // reached by this one's values
    void markLate() {
      if (late) return;
      late = true;
      for (auto& f : feeds) if (f) f->markLate();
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
  };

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

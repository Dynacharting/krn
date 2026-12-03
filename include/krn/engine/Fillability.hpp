#pragma once
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <rapidjson/document.h>

#include "krn/engine/FillDeclaration.hpp"

namespace krn { class INode; }
namespace krn::util { class Config; }

namespace krn::engine {

// ENC-1764 — the fill tree walk. Chart-fill SPEC
// specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1, D-l, D-o, D-p.
//
// Given a subscribe request (`{streamKey, field, node?, pipeline?|stages?}` —
// the shape `tree::buildForRequest` builds), answers two questions WITHOUT
// building anything:
//
//   1. Is the tree fillable? Only if every component that can feed it is
//      declared replayable (`krn/engine/FillDeclaration.hpp`): every node in
//      the tree, the head Listener, every registered event computer, and every
//      atomic provider a node reads. Undeclared means unfillable. A tree that
//      reads more than one stream depends on multi-symbol interleaving and is
//      refused (D-o). A tree that reads any key under a namespace a plugin
//      marked not replayable (`AtomicProviderRegistry::markNotReplayable`,
//      ENC-1865) is refused, naming that key prefix. An atomic provider counts
//      as replayable only when it is declared replayable AND registered an
//      as-of lookup (`AtomicProviderRegistry::AsOfProviderFn`, ENC-1892);
//      without one a bar reads its newest state, which is look-ahead. Each
//      refusal names its culprit.
//   2. How much warm-up does it need? The declared depths, summed (D-p).
//
// It walks the request's JSON generically: every object with a string `type`
// under `node` / `pipeline` / `stages`, at any depth, is a node and is looked
// up in `NodeTypeRegistry`. It knows no node type's shape, so a new type —
// engine or plugin — needs only its own declaration.

// One reason a tree is not fillable.
struct FillRefusal {
  std::string culprit;   // e.g. "node type 'Foo'", "atomic provider 'ob'"
  std::string path;      // JSON path in the request ("node.inputs[1]"); may be empty
  std::string reason;
};

struct FillAnalysis {
  // The PLANNED part of the warm-up (D-p). Meaningful only when `fillable()`.
  //
  //   * `warmup.spanNs` — the replay starts at least this much event time
  //     before the region's lower edge: every declared span in the tree and
  //     every computer's and read provider's span, summed.
  //   * `warmup.count`  — and holds at least this many records of the stream
  //     before that edge: every computer's and read provider's count, summed.
  //     Node counts are NOT in it (they are values at a node's input, which
  //     cannot be planned; see `reportsWarmup`).
  //
  // ENC-1904: a computer that declares its outputs per field
  // (`FillDeclaration::outputsDeclared`) contributes only the largest depth
  // among the listed fields the tree reads, and nothing when it reads none;
  // one that does not contributes its single `depth` to every tree.
  //
  // Summing everything, parallel branches included, can only over-warm,
  // whatever the tree's shape; knowing which branches are parallel would mean
  // knowing each node type's shape. Inefficiency is accepted in v1 (SPEC D-l).
  HistoryDepth              warmup;

  // True when some node in the tree declares `reportsWarmup`: the planned
  // warm-up is then only where the replay STARTS, and the evaluator must build
  // the tree with a `WarmupLedger` and widen backward by whole ingested
  // windows until `WarmupLedger::status().satisfied()` at the region's lower
  // edge (decision A, 2026-12-01). Buckets it cannot warm before the data runs
  // out are answered as no data (D-p, Nick 18:59Z).
  //
  // ENC-1839: the ledger is no longer the whole answer. Every value also
  // carries `StreamValue::warm`, and the evaluator keeps only warm outputs and
  // widens while any region bucket holds a cold one (krn-data ENC-1901). The
  // ledger still covers a bucket that is SILENT because a node upstream was
  // cold (a pull read with no value yet, a filter on a cold value), which no
  // output can mark.
  bool                      nodesReportWarmup { false };

  // ENC-1865 — the union of the L1 sources (`FillDeclaration::l1Sources`)
  // declared by every component the walk accepted: the nodes in the tree, the
  // atomic providers it reads, and every registered event computer. Sorted,
  // each name once. Computers run on every stream, so every registered
  // computer's sources are in every tree's union.
  //
  // EMPTY means no accepted component named a source. It says nothing about
  // which table to read: the engine does not know which L1 records feed a raw
  // field, because the plugin's ingress decides that. What the planner does
  // with any union is the planner's (ENC-1772), and so is D-i's rule: a tree
  // that needs both trades and the book reads MBO only, and no tree reads both
  // tables for one symbol and window. The walk only reports. Meaningful only
  // when `fillable()`.
  std::set<std::string>     l1Sources;

  std::vector<FillRefusal>  refusals;

  bool fillable() const noexcept { return refusals.empty(); }
};

// The runtime half of the warm-up contract (decision A for D-p). The region
// evaluator creates one per replay and sets it on `tree::Deps::warmup`;
// `tree::buildOne` then records every node it builds whose declaration sets
// `reportsWarmup`. When the replay reaches the region's lower edge, the
// evaluator asks `status()`:
//
//   * `satisfied()` — every recorded node says it has seen its history;
//   * `pending`     — nodes that say not yet: widen the replay and run again;
//   * `unreported`  — nodes that declare `reportsWarmup` but do not answer
//     (`INode::warmupSatisfied()` returned nullopt): a defect in that node
//     type, so the tree is treated as unfillable, never as satisfied.
//
// ENC-1902 — READ IT TWICE: at the region's lower edge, AND AGAIN AFTER THE
// REPLAY'S LAST RECORD. A node that drops or routes by value (Filter, Switch)
// marks the silence a dropped cold value leaves on the next value it passes,
// and a lazily built child (GroupSplit) is covered by its own ledger; but
// when nothing passes after the silence, or the child is built after the
// first read, no output can carry it, and only the ledger can. So:
//
//   * at the lower edge: widen while `!satisfied()`, as before;
//   * after the replay's last record: if `!satisfied()` (a `pending` entry),
//     the region's outputs are not live's: widen and replay again, exactly
//     as for a cold region bucket. Buckets still affected when the data runs
//     out are answered as no data (D-p, D-s (ii)). An `unreported` entry is
//     still unfillable.
//
// Such a node's answer is therefore NOT monotone (a later cold drop re-opens
// it); every other builtin's still is.
//
// Entries are named "<type>#<n>", n counting from 0 in build order. Nodes are
// held weakly; one that has been torn down is skipped. Thread-safe to record
// into (GroupSplit builds children lazily); `status()` must be called between
// values, on the replay thread.
class WarmupLedger {
public:
  explicit WarmupLedger(const util::Config& cfg);
  ~WarmupLedger();

  void record(const std::string& type, const rapidjson::Value& spec,
              const std::shared_ptr<INode>& node);

  struct Status {
    std::vector<std::string> pending;
    std::vector<std::string> unreported;
    bool satisfied() const noexcept { return pending.empty() && unreported.empty(); }
  };
  Status status() const;

  // How many nodes are being tracked.
  std::size_t tracked() const;

  // The config the declarations are evaluated with (ENC-1902: a GroupSplit
  // child's own ledger is made with it).
  const util::Config& config() const noexcept { return *cfg_; }

private:
  struct Entry {
    std::string           name;
    std::weak_ptr<INode>  node;
  };
  std::unique_ptr<util::Config> cfg_;
  mutable std::mutex            mx_;
  std::vector<Entry>            entries_;
  std::size_t                   seen_ { 0 };
};

// The walk. Never throws: a malformed request is reported as a refusal.
FillAnalysis analyzeFill(const rapidjson::Value& request, const util::Config& cfg);

// Declares the engine's builtin node types (Listener, Worker, BucketTime, …).
// Called by `registerBuiltinNodeTypes()`; idempotent.
void registerBuiltinFillDeclarations();

} // namespace krn::engine

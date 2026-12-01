#pragma once
#include <string>
#include <vector>

#include <rapidjson/document.h>

#include "krn/engine/FillDeclaration.hpp"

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
//      refused (D-o). Each refusal names its culprit.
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
  // The summed warm-up (D-p). Meaningful only when `fillable()`.
  //
  // Read it as: replay at least `spanNs` of event time before the region's
  // lower edge, AND at least `count` records of the stream before that. It is
  // an UPPER BOUND — every declared depth in the tree is added, parallel
  // branches included, because summing everything can never come out short
  // whatever the tree's shape, and knowing which branches are parallel would
  // mean knowing each node type's shape. Inefficiency is accepted in v1
  // (SPEC D-l: "keep it simple, accept inefficiency now").
  HistoryDepth              warmup;
  std::vector<FillRefusal>  refusals;

  bool fillable() const noexcept { return refusals.empty(); }
};

// The walk. Never throws: a malformed request is reported as a refusal.
FillAnalysis analyzeFill(const rapidjson::Value& request, const util::Config& cfg);

// Declares the engine's builtin node types (Listener, Worker, BucketTime, …).
// Called by `registerBuiltinNodeTypes()`; idempotent.
void registerBuiltinFillDeclarations();

} // namespace krn::engine

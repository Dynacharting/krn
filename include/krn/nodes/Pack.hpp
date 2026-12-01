// include/krn/nodes/Pack.hpp
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include "krn/nodes/EmitPolicy.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/InputPort.hpp"
#include "krn/nodes/JoinBy.hpp"

namespace krn {

class Pack;

// ENC-1291 (SPEC D2): `PackPort` was the adapter that made Pack the one fan-in
// in the engine that joined by INPUT rather than by value count. It has been
// generalized into `krn::InputPort` + `krn::IFanIn` (include/krn/nodes/
// InputPort.hpp) and is now shared with `Aggregate`. The ownership direction is
// unchanged and still load-bearing: Pack owns its ports, each port holds only a
// weak_ptr back. No alias is left behind on purpose: a port whose index means
// "field" and a port whose index means "input" are the same object now, and two
// spellings for it is how the two fan-ins drifted apart in the first place.

// Fan-in node that assembles N named inputs into a keyed Record per symbol
// (combineLatest semantics, ENC-643): once every field has produced at least
// one value for a symbol, each subsequent field update emits a Record of the
// latest per-field values, in declared field order. The inverse of Field.
//
// Bounded (total invariant): a fixed field count and a capped per-symbol state
// map; each emit does O(fields) work. Mirrors Aggregate's fan-in ownership —
// the builder returns a CompositeRoot holding the input heads plus the Pack.
//
// CORRELATION KEY — DECLARED, as of ENC-1292 (SPEC D1). `by:"streamKey"` (the
// default) keys the per-field state on `sv.symbol`, exactly as before;
// `by:"none"` keys it on nothing, so `Pack{a:AAPL, b:MSFT}` assembles ONE
// record from the two symbols instead of emitting nothing forever (measured:
// 6 ticks each side -> 0 records, silently). Under `by:"none"` the record is
// emitted under the request's own top-level `streamKey` — see
// include/krn/nodes/JoinBy.hpp, which carries the whole rationale including
// SPEC section 5 Q6.
class Pack final : public INode, public IFanIn {
public:
  // See Aggregate's constructor: `by` defaults to D1's locked default so an
  // omitted argument is pre-ENC-1292 behaviour, and `outStreamKey` is required
  // (and enforced) when `by == JoinBy::None`.
  //
  // ENC-1720 (SPEC specs/2026-11-30-manifest-view-plan D13): `emit` is the
  // request's declared emit policy (krn/nodes/EmitPolicy.hpp). OnUpdate, the
  // default, is the combineLatest behaviour above, unchanged. OnBucketClose
  // emits a record for a key only when every field's latest value carries the
  // SAME non-zero `bucketStartMs` — the bucket of the arriving value — and at
  // most once per bucket, never for a bucket older than the last one emitted.
  // A complete set whose bucket stamp is 0 (no bucket basis, e.g. raw Listener
  // inputs) emits nothing under OnBucketClose and is logged once per Pack.
  Pack(std::vector<std::string> names,
       std::shared_ptr<INode> downstream,
       JoinBy by = JoinBy::StreamKey,
       std::string outStreamKey = {},
       EmitPolicy emit = EmitPolicy::OnUpdate);

  // Fan-in: fed via onPortValue() from the ports, never as a pipeline sink.
  void onValue(const StreamValue&) override {}
  void shutdown() noexcept override;

  // ENC-1291: the IFanIn half of the port contract. `idx` is the field's
  // position in the declared `fields` object, assigned at build time.
  void onPortValue(std::size_t idx, const StreamValue& sv) override;
  std::size_t fieldCount() const noexcept { return names_.size(); }
  JoinBy      by()         const noexcept { return by_; }
  EmitPolicy  emit()       const noexcept { return emit_; }

  // Builder helper: take ownership of a constructed port so it outlives the
  // upstream Listener's weak_ptr to it.
  void addPort(std::shared_ptr<INode> port);

  // ENC-1764: warmed up once every field has a latest value for every key it
  // holds. A field's latest value may be arbitrarily old, so no span or count
  // can plan it.
  std::optional<bool> warmupSatisfied() const noexcept override;

private:
  struct SymState {
    std::vector<std::optional<ArgValue>> latest;
    std::size_t filled = 0;
    // OnBucketClose only (ENC-1720): each field's latest `bucketStartMs`, and
    // the bucket of the last record emitted for this key.
    std::vector<std::int64_t> stamp;
    std::optional<std::int64_t> lastEmittedBucket;
  };

  static constexpr std::size_t MAX_SYMBOLS = 10000;

  const std::vector<std::string> names_;
  const JoinBy                   by_;
  // Output identity for a `by:"none"` join, and also its single state key.
  // Empty and unused under `by:"streamKey"`. See Aggregate::outKey_.
  const std::string              outKey_;
  const EmitPolicy               emit_;
  std::atomic<bool>              warnedUnbucketed_{false};
  std::shared_ptr<INode> downstream_;
  std::vector<std::shared_ptr<INode>> ports_;

  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
  std::unordered_map<std::string, SymState> state_;
};

} // namespace krn

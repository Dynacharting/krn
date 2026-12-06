// include/krn/nodes/Pack.hpp
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>
#include "krn/nodes/HistoryBound.hpp"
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
//
// ONE FANNED-OUT VALUE IS ONE UPDATE, under every emit policy (ENC-1939 for
// onBucketClose, ENC-1988 for onUpdate). When the fields are fed from one
// upstream value through a fan-out (the bars kit: one TumblingWindow, four
// VectorReducers, through a Let's Tee), the fields arrive one after another
// inside that fan-out's `DeliveryBatch` (krn/nodes/DeliveryBatch.hpp). The
// Pack then emits nothing per field: it notes each record the value changed
// and emits each of them ONCE when the fan-out has reached every output, with
// every field as it stands then. Outside a batch it emits inline, as below.
// So under onBucketClose a bar is sent once at its close and once per
// straggler re-send, and under onUpdate a tick through the fan-out sends one
// copy of each bar it changed — before, it went out once per field, the first
// copies part-updated (a new high with the old close), records that never
// existed. The same holds for fields fed by SEPARATE Listeners that one input
// tick updates together, the bid/ask quote (ENC-1996): the Dispatcher's
// `TickDelivery` hands the tick's Listener deliveries to the DAG's strand as
// one task under one batch, so `Pack{ask, bid}` sends one whole record per
// quote. onUpdate is otherwise still combineLatest: values from different
// ticks each emit. This revises ENC-1720 / manifest-view-plan D13's per-field
// emission (Nick, 2026-12-06), pinned by tests/treebuilder/RecordTerminalTest.cpp
// and tests/dispatch/PackOneTickTest.cpp.
class Pack final : public INode, public IFanIn,
                   public std::enable_shared_from_this<Pack> {
public:
  // See Aggregate's constructor: `by` defaults to D1's locked default so an
  // omitted argument is pre-ENC-1292 behaviour, and `outStreamKey` is required
  // (and enforced) when `by == JoinBy::None`.
  //
  // ENC-1720 (SPEC specs/2026-11-30-manifest-view-plan D13): `emit` is the
  // request's declared emit policy (krn/nodes/EmitPolicy.hpp). OnUpdate, the
  // default, is the combineLatest behaviour above, unchanged. OnBucketClose
  // emits a record for a key only when every field's latest value carries the
  // SAME non-zero `bucketStartMs` — the bucket of the arriving value. A
  // closed bucket is only logical (ENC-1762, chart-fill SPEC D-g): a late
  // straggler that completes a set for an already-emitted bucket, the same or
  // an older one, emits it again, and the Responder gives that re-emission a
  // strictly higher watermark. A complete set whose bucket stamp is 0 (no
  // bucket basis, e.g. raw Listener inputs) emits nothing under OnBucketClose
  // and is logged once per Pack.
  //
  // KEYED INPUT IS JOINED BY BUCKET KEY (ENC-1847, chart-fill SPEC D-g/D-h).
  // A value carrying a bucket key (`bucketStartMs != 0`) is kept under that
  // key, per field, and the record for key K is assembled from each field's
  // value FOR K — never from whatever the field holds now. So when one input
  // re-sends a closed bucket, its new value is joined with the other inputs'
  // values for that same bucket, and a live run with a straggler merges to
  // what a fill computes.
  //   * OnBucketClose: key K is emitted when every field holds a value for K
  //     exactly; a later value for K emits K again.
  //   * OnUpdate: the record for K takes each field's value AS OF K — its value
  //     for the greatest key <= K it holds (a field that never emits K is
  //     carried forward, as combineLatest did). A value for K emits K, and
  //     also every later key whose record read this field's value for K (the
  //     keys up to this field's next one), since their record changed with
  //     it; each such record keeps an event time inside its own key (the
  //     newest any field brought for it). When values arrive in key order
  //     across ALL fields this is exactly combineLatest.
  //   * A field with no bucket key (a raw source) is carried as its latest
  //     value; an arriving value with no bucket key emits the latest record
  //     under no key, exactly as before.
  //   * Bounded (ENC-1851, krn/nodes/HistoryBound.hpp): a key is kept until
  //     every field has moved past it by that field's declared reach
  //     (`inputReachMs`, lateness + period, from its newest key), so no key a
  //     field can still send — first time or re-sent — is evicted. A safety
  //     cap of `kMaxHistoryKeys` keys remains for a slow or silent field; a
  //     value for a key evicted either way is dropped and counted in
  //     `pack.late_dropped`, never joined with the wrong bucket.
  Pack(std::vector<std::string> names,
       std::shared_ptr<INode> downstream,
       JoinBy by = JoinBy::StreamKey,
       std::string outStreamKey = {},
       EmitPolicy emit = EmitPolicy::OnUpdate,
       std::vector<std::int64_t> inputReachMs = {});

  // ENC-1851: each field's reach (krn/nodes/HistoryBound.hpp).
  const std::vector<std::int64_t>& inputReachMs() const noexcept { return reachMs_; }
  // The bucket keys `joinKey` holds now.
  std::size_t keptKeys(const std::string& joinKey) const;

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

  // ENC-1764, ENC-1839: onUpdate is warmed up once every field has a latest
  // value for every key it holds AND that value is warm (a field's latest
  // value may be arbitrarily old, so no span or count can plan it).
  // onBucketClose carries nothing from one bucket to the next, so it always
  // answers true: each record's own warm bit (every joined value warm) is the
  // whole answer.
  std::optional<bool> warmupSatisfied() const noexcept override;

private:
  // ENC-1839 (chart-fill D-p, M4): a field's value with its warm bit. A record
  // is warm only when every value joined into it is.
  struct Held {
    ArgValue value;
    bool     warm{false};
  };
  struct SymState {
    // Per field: whether it has produced any value yet, and the bucket key of
    // its most recent value (0 = none). There is deliberately no "last
    // emitted bucket" (ENC-1762, D-g).
    std::size_t filled = 0;
    std::vector<std::int64_t> stamp;
    // Per field (ENC-1847): its latest value with no bucket key, its values by
    // bucket key, and its value for the greatest key already evicted (the
    // as-of value of a later key that it holds nothing for).
    std::vector<std::optional<Held>> unkeyed;
    std::vector<std::map<std::int64_t, Held>> byKey;
    std::vector<std::optional<Held>> floor;
    // Every bucket key any field holds, and the newest key evicted (a value
    // at or before it is too late).
    std::set<std::int64_t> keys;
    std::optional<std::int64_t> horizon;
    // ENC-1851: per field, the newest bucket key it has delivered.
    std::vector<std::optional<std::int64_t>> frontier;
    // Per kept key, the newest event time any field brought for it: the
    // event time of a record re-emitted for that key.
    std::map<std::int64_t, std::int64_t> keyEventNs;
    // ENC-1939: records changed inside an open DeliveryBatch, not yet sent:
    // keyed ones by key, and the latest unkeyed one, each with the event time
    // it is sent at. Kept keys are not evicted while pending.
    std::map<std::int64_t, std::int64_t> pendingKeyed;
    std::optional<std::int64_t> pendingLatest;
  };

  std::optional<StreamValue> assemble(const SymState& st, const std::string& joinKey,
                                      std::optional<std::int64_t> k,
                                      std::int64_t eventNs) const;
  void evict(SymState& st);
  void flushPending();

  // The field's value for the join's record under key `k` (OnUpdate's as-of
  // rule); `k` = nullopt is the latest record (an unkeyed arrival).
  static const Held* asOf(const SymState& st, std::size_t f,
                              std::optional<std::int64_t> k);
  // ENC-1851: no field can still send key `k` (see HistoryBound.hpp).
  bool everyFieldIsPast(const SymState& st, std::int64_t k) const;

  static constexpr std::size_t MAX_SYMBOLS = 10000;
  // ENC-1851: per field, its reach in ms (or kNeverKeyed / kReachUnknown).
  // Empty: unknown for every field (only the safety cap evicts).
  const std::vector<std::int64_t> reachMs_;
  std::atomic<bool> warnedLate_{false};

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
  // ENC-1939, guarded by mx_: the join keys with pending records, in first-
  // changed order, and whether this Pack's flush is registered with the batch.
  std::vector<std::string> pendingJoinKeys_;
  bool flushScheduled_{false};
  // ENC-1939: this join's rank in a batch's drain, learned from the data:
  // above every join whose emission has reached it (DeliveryBatch.hpp).
  std::atomic<int> rank_{0};
};

} // namespace krn

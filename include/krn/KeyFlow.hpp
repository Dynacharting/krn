#pragma once
// ENC-1763 — how output keys flow through a request tree. Chart-fill SPEC
// specs/2026-12-01-chart-fill/SPEC.md D-k; the rule below was ruled for this
// ticket (data-flow rule, option A) and is recorded on ENC-1763.
//
// THE RULE: the keys reported for a subscription are the keys its outputs
// really carry, followed along the data path.
//   * A node that BUCKETS replaces the keys of what it receives with its own
//     declared keys (`NodeTypeRegistry::declareOutputKeys`). So a rollup —
//     1-minute buckets re-bucketed into 5-minute ones — carries the 5-minute
//     key, and a window followed by a sampler carries the sampler's key
//     (`BucketTime`'s grid; none for `Interval`, which stamps no bucket).
//   * A node that neither buckets nor combines passes its input's keys on.
//   * Where branches MERGE into one output (`Tee`, `Switch`, `Pack`,
//     `Aggregate`), the branches must agree. Branches carrying different keys
//     are refused at build — above all two different event-time keys, since an
//     output has at most one (SPEC D-k, D-l) — and the error names both
//     branches and their grids. A keyed branch beside a KEYLESS one (a raw
//     source) gives outputs that only sometimes carry the key, because every
//     merge stamps its output with the arriving value's bucket; that output
//     is reported with no keys (not refused: it works live, and is unfillable).
//     Join a heartbeat UPSTREAM of the window, not beside it, to keep the key.
//   * A `Listener` is a source: whatever is upstream of it, its own raw ticks
//     reach the output unstamped, so it carries no keys.
//
// KNOWN LIMIT. A fan-in input that clocks itself (contains a `Listener`) is
// not fed the fan-in's clock, so a branch inside it that hangs off nothing
// never runs; the flow does not model a branch that never runs, and would
// report that branch's key.
//
// OPEN-CLOSED. A plugin's simple bucketing node needs only its key
// declaration. A COMBINATOR (a node type with sub-nodes) registers how keys
// pass through it with `NodeTypeRegistry::declareKeyFlow`, using this context
// to flow its sub-nodes and merge its branches. A type with neither passes
// keys through and its sub-nodes, if any, are not visited.

#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <rapidjson/document.h>

#include "krn/OutputKey.hpp"
#include "krn/nodes/HistoryBound.hpp"

namespace krn {

// The keys values carry at one point of the tree, and the path of the node
// that declared them (empty when there are none), for error messages.
struct KeyFlowState {
  std::vector<OutputKey> keys;
  std::string            declaredAt;
  // ENC-1840 — non-empty when values here may be SEVERAL DIFFERENT values
  // under one bucket key: the members of an `Aggregate` tuple (forwarded one
  // by one, join-correctness SPEC Q5) or the outputs of a multi-output `Tee`,
  // fed by keyed input. Names that node ("Aggregate at node.child").
  //
  // A node that keeps one contribution per bucket key (chart-fill D-g: a
  // re-sent bucket replaces its earlier view — `Worker`, `TumblingWindow`)
  // cannot tell those values from a re-send, so it refuses such an input at
  // build (`refuseMemberwise`). Never approximated. A node that buckets
  // (`BucketTime`, `TumblingWindow`) clears it; every other node passes it
  // on — a `Pack` too, since a member-wise field makes it emit one record per
  // member. Lift it once Q5 delivers a
  // tuple as one unit. A Let binding read by two or more Refs is fanned out
  // through a Tee too: where two of its Refs' paths MEET again (a Tee or
  // Switch merge), the output is member-wise the same way (see `refTags`).
  std::string            memberwiseAt;
  // ENC-1840 — keyed Let bindings fanned out to two or more Refs that this
  // value may have come through, one tag per binding instance. A merge that
  // receives one tag from two branches is where the copies meet: member-wise.
  // A Pack field does not meet its sibling (one record per completion).
  std::vector<std::string> refTags;
  // ENC-1840 — every key a value here MAY carry at runtime: a superset of
  // `keys`. `keys` is what every output reliably carries (the schema); a
  // mid-chain Listener or a keyed branch merged beside a keyless one reports
  // no keys, yet the keyed values still pass through with their bucket. The
  // member-wise and rollup checks read this, so they cannot be hidden that way.
  std::vector<OutputKey> mayKeys;
  // ENC-1851 — how far back a value here may RE-SEND a bucket key: for each
  // event-time grid a value may be keyed on, the largest lateness span
  // (`latenessMs`, chart-fill D-g / ENC-1823) any window on that grid declares.
  // Set by a bucketing node (its own grid and lateness), unioned at every
  // merge, passed on by everything else — exactly where `mayKeys` goes. A node
  // that keeps per-bucket history (`Pack`, `Aggregate`, `Worker`) is bounded
  // by it (`KeyFlowContext::boundHistory`).
  struct Reach {
    std::int64_t gridNs;
    std::int64_t latenessNs;
    bool operator==(const Reach&) const = default;
  };
  std::vector<Reach> reach;
  // ENC-1851 — an event-time key here has no int64 grid, so its re-send reach
  // in buckets cannot be computed. Every engine window has a grid; only a
  // plugin's declaration can set this.
  bool reachUnknown { false };
  // ENC-1851 — the bucketing nodes (by path) whose buckets reach here, and
  // whether values here may come from inputs that advance SEPARATELY in event
  // time: two different bucketing nodes merged (a join's inputs, or branches
  // with windows of their own). Below such a merge a re-send is bounded by the
  // lateness PLUS the gap between the inputs, which nothing declares. A
  // TumblingWindow or BucketTime refuses such an input (ENC-1855: it would
  // drop live a re-send a fill keeps), so a window never bounds it again.
  std::vector<std::string> reachFrom;
  bool skewed { false };
  // ENC-1851 — values here come from a GroupSplit whose child buckets: ONE
  // window per symbol, each with its own event-time clock. Harmless while
  // state stays per symbol (every history-keeping node keys on the symbol by
  // default); a `by:"none"` join merges the symbols into one state, so there
  // the clocks are skewed by a gap nothing declares (ENC-1851 review F1).
  bool perSymbolClocks { false };
};

class KeyFlowContext {
public:
  // Flows `in` through the node `spec` found at `path` and returns what leaves
  // it. Throws std::runtime_error on an invalid key, a merge conflict, or a
  // request nested deeper than the bound.
  KeyFlowState flow(const rapidjson::Value& spec, const KeyFlowState& in,
                    const std::string& path);

  // The keys `spec`'s own type declares, validated, as a state declared at
  // `path`. For a combinator that also buckets (`BucketTime`).
  KeyFlowState declared(const rapidjson::Value& spec, const std::string& path);

  // Merges branches that feed one output: (branch path, its state). Empty
  // branches defer to the rest; differing non-empty ones are refused.
  // `refsMeet` (ENC-1840): the branches' values reach one output stream, so a
  // Ref tag arriving on two branches makes the output member-wise. False for
  // Pack, whose fields are joined into one record.
  KeyFlowState merge(const std::vector<std::pair<std::string, KeyFlowState>>& branches,
                     bool refsMeet = true);

  // Let / Ref. `enterScope` makes `bindings` (a JSON object) visible to the
  // sub-flows that follow, each binding fed `in`; `leaveScope` pops it. A Ref
  // resolves to what its binding emits, evaluated in the binding's own scope.
  // `body` (ENC-1840) is the Let's body: a binding that two or more of its
  // Refs read is fanned out through a Tee, so those Refs are member-wise.
  void enterScope(const rapidjson::Value& bindings, const KeyFlowState& in,
                  const std::string& path, const rapidjson::Value* body = nullptr);
  void leaveScope();
  KeyFlowState ref(const std::string& name, const std::string& path);

  // ENC-1840. Throws if `in` is member-wise (see `KeyFlowState::memberwiseAt`):
  // `type` at `path` keeps one contribution per bucket key and would take a
  // member for a re-sent bucket.
  static void refuseMemberwise(const KeyFlowState& in, const std::string& type,
                               const std::string& path);

  // ENC-1834. Throws if a value in `in` may carry a key other than the
  // event-time key (`mayKeys`). `type` at `path` keys its state by the bucket
  // (`bucketStartMs`) alone and emits values that carry no other key, so the
  // ack would promise a key no update frame can carry. Only a plugin declares
  // such a key.
  static void refuseNonTimeKeys(const KeyFlowState& in, const std::string& type,
                                const std::string& path);

  // ENC-1840. Throws if `in` may carry an event-time key whose grid the
  // window period `periodNs` of the rollup `type` at `path` is not a whole
  // multiple of. Only then does an upstream bucket — whose emissions carry the
  // event time of its latest value — always fall in ONE downstream bucket, so
  // a re-sent copy replaces its earlier view instead of landing in another
  // bucket and being counted twice.
  // ENC-1911: `offsetNs` is this window's own grid offset (0 = epoch); the
  // upstream grid's lattice must also be a sub-lattice of this one's, i.e. the
  // two offsets differ by a whole number of upstream grid steps.
  static void refuseMisalignedRollup(const KeyFlowState& in, std::int64_t periodNs,
                                     const std::string& type, const std::string& path,
                                     std::int64_t offsetNs = 0);

  // ENC-1853. Throws if a window upstream of the window `spec` (period
  // `periodNs`, of `type` at `path`) can re-send a bucket further back than
  // `spec`'s own lateness accepts: some grid in `in.reach` declares a lateness
  // longer than `spec`'s (its `latenessMs`, default one period), or the reach
  // is unknown. An upstream window accepts a straggler at event time
  // t >= latest_up - lateness_up and re-sends its bucket at an event time
  // >= t; the downstream window has seen no event time past latest_up, so it
  // accepts that re-send whenever lateness_down >= lateness_up. Shorter, live
  // drops the re-send (window.late_dropped) a fill — which has no stragglers —
  // keeps. Refused rather than approximated. The argument needs every value
  // reaching the window to come through that one clock, so it also refuses
  // re-sends arriving beside a GroupSplit's per-symbol windows or a raw source
  // (`perSymbolClocks`, or reach with no reliable key), and below a join of
  // windows (`skewed`, ENC-1855): their clocks advance separately too.
  static void refuseShortLateness(const KeyFlowState& in, const rapidjson::Value& spec,
                                  std::int64_t periodNs, const std::string& type,
                                  const std::string& path);

  // ENC-1851 (krn/nodes/HistoryBound.hpp). The history a node keeping
  // per-bucket values needs for every re-send `in` may carry: per grid, the
  // slots a window's lateness reaches — ceil(lateness / period) + 1 — summed
  // over the grids. Throws when that exceeds `kMaxHistoryKeys`: refused, never
  // approximated. `inputs`: a join's inputs in declared order (their reach,
  // for its per-input frontiers); empty for a Worker. A Worker's bound is the
  // cap when its input is skewed, or only sometimes keyed (its unkeyed entries
  // sit between the keyed ones), or of unknown reach — as before ENC-1851.
  // Recorded against `spec`'s address for the builder (`historyBounds()`); a
  // node flowed twice (a Let binding read by two Refs) keeps the wider bound.
  void boundHistory(const rapidjson::Value& spec, const KeyFlowState& in,
                    const std::vector<KeyFlowState>& inputs,
                    const std::string& type, const std::string& path);

  using HistoryBounds = std::unordered_map<const rapidjson::Value*, HistoryBound>;
  const HistoryBounds& historyBounds() const noexcept { return bounds_; }

private:
  HistoryBounds bounds_;
  struct Scope {
    const rapidjson::Value* bindings;
    KeyFlowState            in;
    std::string             path;
    const rapidjson::Value* body;   // for counting Refs (ENC-1840); may be null
  };
  std::vector<Scope> scopes_;
  int                depth_ { 0 };
};

} // namespace krn

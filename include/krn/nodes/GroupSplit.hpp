#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include "krn/nodes/INode.hpp"

namespace krn {

// ENC-1850: how a GroupSplit's child answers the clock-hop predicates. The
// child is built lazily, per key, so the builder learns this once from a
// sandboxed probe of the child (every key's child has the same shape) and
// hands it to the GroupSplit.
struct GroupSplitChildClock {
  bool samplesAtClock{false};
  bool bindAdvancesClock{false};
  bool readsBehindClock{false};
  bool withholdsValue{false};   // ENC-1854
};

// Fans an incoming StreamValue out to a per-key child node, constructed on first use.
//
// ENC-1822: `deliverToChild == false` is for a child whose head would hand an
// arriving value to a `Listener` (the Dispatcher drives a Listener; a value
// pushed into one is forwarded as if it were the Listener's own data). An
// incoming value then only names the key and materializes that key's child.
// Inside a join that value is the join's clock, and it must never land on a
// member's port (SPEC specs/2026-09-20-krn-join-correctness §5 Q1). The
// builder decides it from the child's JSON (`valueReachesAListener`).
class GroupSplit final : public INode {
public:
  using Factory = std::function<std::shared_ptr<INode>(const std::string& streamKey)>;

  // ENC-1902: whether a built child has met its warm-up — the
  // `engine::WarmupLedger` its nodes were recorded into, asked now. Null when
  // no ledger is kept (live).
  using WarmthProbe = std::function<bool()>;
  using ProbedFactory =
      std::function<std::pair<std::shared_ptr<INode>, WarmthProbe>(const std::string& streamKey)>;

  using ChildClock = GroupSplitChildClock;

  explicit GroupSplit(Factory makeChild, bool deliverToChild = true,
                      ChildClock childClock = {});
  GroupSplit(ProbedFactory makeChild, bool deliverToChild, ChildClock childClock);

  // ENC-1902 (chart-fill SPEC D-p, M4) — A LAZILY BUILT CHILD'S WARM-UP.
  // Each key's child is built when its first value arrives, so in a replay it
  // is built inside the replay, cold, while live built it long before. Its
  // cold outputs are flagged by its own nodes; what they cannot flag is a
  // child that is SILENT where live's is not (a Pack with a field not yet
  // seen, a pull read of a key not yet written). Those nodes report through
  // the warm-up ledger, and the builder records each child into a ledger of
  // its own (the probe). So this answers:
  //   * false if any child's ledger is not satisfied (NOT monotone: a Filter
  //     in a child can re-open its own silence);
  //   * false, for the rest of the replay, once a child was built AFTER this
  //     answered true: the evaluator read the ledger without that child's
  //     warm-up in it, so the child may have been silent unseen. The region
  //     evaluator reads the ledger at the region's lower edge and again after
  //     the replay's last record, and widens on it; widened, the child is
  //     built before the edge. A group that first appears after the edge in
  //     all the data keeps the fill widening until the data runs out, and is
  //     answered as no data: conservative, never wrong.
  //   * true when no child is built (nothing downstream holds state).
  std::optional<bool> warmupSatisfied() const noexcept override;

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1850 — A GROUPSPLIT IS A CLOCK HOP WHEN ITS CHILD SAMPLES AT THE
  // CLOCK. See `INode::samplesAtClock`. Routing reads only `sv.symbol`, so
  // picking (or building) the key's child at the bind gives the child
  // `onValue` would give at delivery. `bindAtClock` does that on the clock's
  // thread and binds the child. Without it a timer (`BucketTime`, `Interval`)
  // over a GroupSplit deferred the whole routing to the bucket's hand-out,
  // after the Dispatcher had written the NEXT bucket's first tick: look-ahead
  // (chart-fill D-f). A child that is only materialized (`deliverToChild ==
  // false`) is self-clocked and never receives the value, so that split is
  // not a hop.
  bool samplesAtClock() const noexcept override {
    return deliverToChild_ && childClock_.samplesAtClock;
  }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  bool bindAdvancesClock() const noexcept override {
    return samplesAtClock() && childClock_.bindAdvancesClock;
  }
  // ENC-1841: children are built per key, later; remember it for them.
  void declareAsOfLookback(const AsOfDemand& demand) override {
    if (!samplesAtClock()) return;
    std::unique_lock lk(mx_);
    asOfDemand_ = demand;
  }
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override;
  // A materialize-only child is never handed the value, so it cannot read
  // behind it.
  bool readsBehindClock() const noexcept override {
    return deliverToChild_ && childClock_.readsBehindClock;
  }
  // ENC-1854: a value not delivered to the child goes nowhere.
  bool withholdsValue() const noexcept override {
    return !deliverToChild_ || childClock_.withholdsValue;
  }

private:
  // The child for `symbol`, built on first use; null when none may be built
  // (shut down, cap reached, the factory gave none). Throws what the factory
  // throws.
  std::shared_ptr<INode> childFor(const std::string& symbol);

  static constexpr std::size_t MAX_CHILDREN = 10000;
  mutable std::shared_mutex mx_;
  ProbedFactory makeChild_;
  // ENC-1902: per key, its child's warmth probe (may be null). Guarded by mx_.
  std::unordered_map<std::string, WarmthProbe> probes_;
  // ENC-1902: set once `warmupSatisfied()` answered true; a child built after
  // it sets `unproven_`. Guarded by mx_ (answered_ is atomic: set under a
  // shared lock).
  mutable std::atomic<bool> answered_{false};
  bool unproven_{false};
  const bool deliverToChild_;
  const ChildClock childClock_;
  std::unordered_map<std::string, std::shared_ptr<INode>> children_;
  // ENC-1833: set by shutdown(); guarded by mx_. Once set, no child is built.
  bool stopping_{false};
  // ENC-1841 / ENC-1869: the clock's demand, for children built later.
  // Guarded by mx_.
  std::optional<AsOfDemand> asOfDemand_;
};

} // namespace krn

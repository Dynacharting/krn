// include/krn/nodes/Switch.hpp
#pragma once
#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <vector>
#include "krn/nodes/INode.hpp"
#include "krn/Expr.hpp"

namespace krn {

// Value-conditioned router (ENC-650): evaluates a compiled selector expression
// over each incoming value to pick an integer index, then forwards the value
// UNCHANGED to exactly one of N case branches — true regime-switching (e.g. a
// selector returning 0/1/2 for bear/flat/bull routes to three pipelines).
//
// The selector value is rounded to the nearest integer. In-range indices route
// to cases[idx]; out-of-range routes to the optional default branch, or drops
// if there is none. The complement of Tee (ENC-646): Tee broadcasts to all
// outputs, Switch routes to one. Like Tee it exclusively owns its branches and
// propagates idempotent shutdown(). Stateless, bounded (one branch per tick).
class Switch final : public INode {
public:
  Switch(expr::Compiled selector,
         std::vector<std::shared_ptr<INode>> cases,
         std::shared_ptr<INode> defaultBranch);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1850 — A SWITCH IS A CLOCK HOP. See `INode::samplesAtClock`. Unlike a
  // Tee it computes something — the selector — but the selector is a pure
  // function of the value it is handed (`envFromValue` reads only `sv`), so
  // evaluating it at the bind picks exactly the branch `onValue` would pick
  // later. True when any branch samples at the clock; `bindAtClock` routes NOW
  // and binds the chosen branch (pull) or defers its `onValue` (push). Without
  // it a timer (`BucketTime`, `Interval`) over a Switch deferred the whole
  // routing to the bucket's hand-out, after the Dispatcher had written the
  // NEXT bucket's first tick: look-ahead (chart-fill D-f). Decided once, at
  // construction; the branches never change except to empty on shutdown.
  bool samplesAtClock() const noexcept override { return anyBranchSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  // True when a bound branch is itself a timer (or binds one): an enclosing
  // timer must refuse it (ENC-1761).
  bool bindAdvancesClock() const noexcept override { return anyBoundBranchAdvancesClock_; }
  // ENC-1841: the clock's lookback reaches every branch it may bind.
  void declareAsOfLookback(const AsOfDemand& demand) override;
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override;
  // Any branch may be handed the value, so any branch's answer.
  bool readsBehindClock() const noexcept override { return anyBranchReadsBehindClock_; }
  // ENC-1854: any branch may be handed the value, so only when all withhold it.
  bool withholdsValue() const noexcept override { return allBranchesWithhold_; }

  std::size_t caseCount() const noexcept;

private:
  // The branch `sv` routes to, or null (selector threw, out of range with no
  // default, or shut down). The one routing rule both paths use.
  std::shared_ptr<INode> route(const StreamValue& sv);

  bool anyBranchSamplesAtClock_{false};
  bool anyBoundBranchAdvancesClock_{false};
  bool anyBranchReadsBehindClock_{false};
  bool allBranchesWithhold_{true};
  expr::Compiled sel_;
  std::vector<std::shared_ptr<INode>> cases_;
  std::shared_ptr<INode> default_;  // may be null
  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
};

} // namespace krn

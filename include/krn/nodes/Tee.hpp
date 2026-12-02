// include/krn/nodes/Tee.hpp
#pragma once
#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <vector>
#include "krn/nodes/INode.hpp"

namespace krn {

// Fan-out node: forwards each incoming StreamValue, unchanged, to every
// downstream output. This is the data-plane multi-downstream primitive that
// lets the request tree become a reuse DAG (let-bindings, ENC-647) and enables
// value-conditioned routing (Switch, ENC-650).
//
// Contrast with CompositeRoot (src/core/TreeBuilder.cpp): that is a
// lifecycle-only wrapper for independent source subtrees whose onValue() is a
// no-op. Tee is a true data fan-out — onValue() pushes the value to N outputs.
//
// Ownership: by default (`Outputs::Owned`) a Tee exclusively owns its output
// subtrees and propagates shutdown() to each (like CompositeRoot; unlike
// mid-pipeline Worker/Aggregate, which only reset their single downstream).
// Every node's shutdown() is idempotent, so double-shutdown via an external
// keepAlive list is safe.
//
// `Outputs::Borrowed` (ENC-1837) is for outputs the Tee's builder did not
// build — a Let's fan-out over its Refs' downstreams, which are often the
// caller's own node. shutdown() then stops forwarding and DROPS the references
// without shutting any output down; their owners do that. Shutting them down
// let one failed GroupSplit key silence every healthy sibling sharing the
// downstream. The data plane, including every clock-hop query, is identical.
//
// Thread-safety: mirrors Aggregate/Worker — a stopping_ flag plus a mutex
// guarding the outputs vector; values are always forwarded outside the lock so
// the mutex is never held during a downstream onValue().
class Tee final : public INode {
public:
  enum class Outputs { Owned, Borrowed };

  explicit Tee(std::vector<std::shared_ptr<INode>> outputs,
               Outputs ownership = Outputs::Owned);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1848 — A TEE IS A CLOCK HOP. See `INode::samplesAtClock`. `onValue`
  // is a pure fan-out — it computes, buffers and drops nothing — so "sample as
  // of this clock" means the same on either side of it, the condition
  // `CompositeRoot` forwards a bind under. True when any output samples at the
  // clock; `bindAtClock` binds those outputs NOW and defers `onValue` for the
  // push outputs, in output order. Without it a timer (`BucketTime`,
  // `Interval`) over a Tee deferred the Tee's whole `onValue` to the bucket's
  // hand-out, by which time the Dispatcher had written the NEXT bucket's first
  // tick: every bar read a value from after its own bucket (look-ahead,
  // chart-fill D-f). Decided once, at construction; the outputs never change
  // except to empty on shutdown.
  bool samplesAtClock() const noexcept override { return anyOutputSamplesAtClock_; }
  std::function<void()> bindAtClock(const StreamValue& clock) override;
  // True when a bound output is itself a timer (or binds one): an enclosing
  // timer must refuse it (ENC-1761).
  bool bindAdvancesClock() const noexcept override { return anyBoundOutputAdvancesClock_; }
  // ENC-1841: the clock's lookback reaches every output it binds.
  void declareAsOfLookback(const AsOfDemand& demand) override;
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override;
  // ENC-1850: every output is handed the value, so any output's answer.
  bool readsBehindClock() const noexcept override { return anyOutputReadsBehindClock_; }
  // ENC-1854: every output is handed the value, so only when all withhold it.
  bool withholdsValue() const noexcept override { return allOutputsWithhold_; }

  // Count of live outputs (test / introspection aid). Returns 0 after shutdown.
  std::size_t size() const noexcept;

private:
  const bool ownsOutputs_;
  bool anyOutputSamplesAtClock_{false};
  bool anyBoundOutputAdvancesClock_{false};
  bool anyOutputReadsBehindClock_{false};
  bool allOutputsWithhold_{true};
  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
  std::vector<std::shared_ptr<INode>> outputs_;
};

} // namespace krn

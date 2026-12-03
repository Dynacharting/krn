// include/krn/nodes/Filter.hpp
#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include "krn/nodes/INode.hpp"
#include "krn/Expr.hpp"

namespace krn {

// Predicate gate (ENC-649): forwards each incoming value DOWNSTREAM UNCHANGED
// when a compiled predicate expression over that value is truthy (>0.5), and
// drops it otherwise. The predicate reads the value the same way Expr does — a
// Record exposes its fields by name, a scalar is exposed as "value".
//
// INode::onValue stays void: Filter just conditionally calls downstream — the
// node either forwards or doesn't, it never signals "suppress" up a return
// path. Bounded (compiled once, O(predicate size) per tick).
//
// SILENCE AFTER A COLD VALUE (ENC-1902, chart-fill SPEC D-p, M4). A cold value
// (`StreamValue::warm == false`) may differ from live's, so the predicate may
// drop it where live keeps live's value — and a dropped value leaves no mark:
// a window downstream would see only what passed and judge a bucket warm
// while it lacks a value live put in it. So the Filter keeps one bit of
// state: a cold value it DROPPED leaves a "cold silence" pending, and the
// next value it passes goes out COLD (the value itself unchanged), which
// clears it. The mark lands at or after the silence, so every downstream
// state the silence touched turns cold (a window's bucket, a Worker's window,
// a Pack's record). Cold only ever costs widening; it is never wrong.
//
// While the silence is pending and nothing has passed, no output can carry
// it, so `warmupSatisfied()` answers false. And once it has answered true, a
// LATER cold drop keeps it false for the rest of the replay: between that
// drop and the next pass, a stateful node downstream that also takes another
// branch's warm values (a Tee merged into a Worker) can emit warm outputs
// that lack what live passed, and no mark reaches them. The region evaluator
// reads the ledger at the region's lower edge AND after the replay's last
// record (`engine::WarmupLedger`), and widens on it. Live ignores the bit:
// what is forwarded, and when, is unchanged.
class Filter final : public INode {
public:
  Filter(expr::Compiled predicate, std::shared_ptr<INode> downstream);

  void onValue(const StreamValue& sv) override;
  void shutdown() noexcept override;

  // ENC-1902: false while a dropped cold value is not yet marked on a passed
  // value. NOT monotone (a later cold drop re-opens it); see above.
  std::optional<bool> warmupSatisfied() const noexcept override;

private:
  expr::Compiled pred_;
  std::shared_ptr<INode> downstream_;
  std::atomic<bool> stopping_{false};
  mutable std::mutex mx_;
  bool coldSilence_{false};       // guarded by mx_
  mutable bool answered_{false};  // ENC-1902: guarded by mx_
  bool unproven_{false};          // ENC-1902: guarded by mx_
};

} // namespace krn

#include "krn/nodes/Aggregate.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"
#include <stdexcept>
#include <utility>

namespace krn {

Aggregate::Aggregate(std::size_t arity,
                     std::shared_ptr<INode> parent,
                     JoinBy by,
                     std::string outStreamKey,
                     std::vector<std::int64_t> inputReachMs)
  : reachMs_(std::move(inputReachMs)), arity_(arity), by_(by), outKey_(std::move(outStreamKey)),
    parent_(std::move(parent))
{
  if (arity_ == 0)
    throw std::invalid_argument("Aggregate: arity must be > 0");
  if (!reachMs_.empty() && reachMs_.size() != arity_)
    throw std::invalid_argument("Aggregate: one reach per input required");

  // ENC-1292 / SPEC section 5 Q6. A `by:"none"` join has no per-symbol
  // identity to emit under — that is the point of it — so it MUST be given
  // one. The builder passes the request's top-level `streamKey`, which
  // `buildForRequest` already refuses to leave empty; this is the node's own
  // guard for every other construction path. Emitting under the empty symbol
  // would be a silent wrong answer on the wire.
  if (by_ == JoinBy::None && outKey_.empty())
    throw std::invalid_argument(
      "Aggregate: by:\"none\" requires a non-empty output streamKey — a join "
      "that ignores the symbol has no identity of its own and must be given "
      "the request's top-level 'streamKey' (SPEC "
      "specs/2026-09-20-krn-join-correctness section 5 Q6)");
}

std::size_t Aggregate::keptKeys(const std::string& joinKey) const {
  std::lock_guard<std::mutex> lk(mx_);
  auto it = buf_.find(joinKey);
  return it == buf_.end() ? 0 : it->second.byKey.size();
}

bool Aggregate::everyInputIsPast(
    const std::vector<std::optional<std::int64_t>>& frontier, std::int64_t k) const {
  bool anyKeyed = false;
  for (std::size_t i = 0; i < reachMs_.size(); ++i) {
    const std::int64_t r = reachMs_[i];
    if (r == kNeverKeyed) continue;
    if (r == kReachUnknown) return false;
    anyKeyed = true;
    if (!frontier[i] || k > *frontier[i] - r) return false;
  }
  return anyKeyed;
}

void Aggregate::addPort(std::shared_ptr<INode> port) {
  ports_.push_back(std::move(port));
}

std::atomic<std::size_t> Aggregate::pipelineEdgeValues_{0};

std::size_t Aggregate::pipelineEdgeValues() noexcept {
  return pipelineEdgeValues_.load(std::memory_order_relaxed);
}

// A value on the plain INode edge is NOT a join member — see the header. It is
// dropped, counted, and said out loud once per node so the drop is never
// silent. The count is what `ClockIsNeverAJoinMember` asserts against; without
// it that gate cannot fail, because a dropped value leaves no other trace.
void Aggregate::onValue(const StreamValue& sv) {
  pipelineEdgeValues_.fetch_add(1, std::memory_order_relaxed);
  if (!warnedOnPipelineValue_.exchange(true, std::memory_order_acq_rel)) {
    krn::util::logger().log(krn::util::LogLevel::Warn,
      "Aggregate: value arrived on the pipeline edge, not on a declared input "
      "port, and was dropped. A fan-in node joins its own 'inputs'; it cannot "
      "consume an upstream value (SPEC specs/2026-09-20-krn-join-correctness "
      "D2). Logged once per node.",
      {{"symbol", sv.symbol}});
  }
}

void Aggregate::onPortValue(std::size_t portIndex, const StreamValue& sv) {
  // Early-out on stopping_ is an optimization; correctness is guaranteed by
  // the mutex: if shutdown() races, the lock ensures we see parent_==nullptr.
  if (stopping_.load(std::memory_order_acquire)) return;

  // Defensive: the builder never hands out an index >= arity_ (it constructs
  // exactly one port per declared input and refuses a request whose `arity`
  // disagrees with `inputs.size()`), so this is unreachable from client JSON.
  if (portIndex >= arity_) return;

  // ENC-1292 / SPEC D1 — THE DECLARED CORRELATION KEY, and it is the SAME
  // string the completed tuple is emitted under (SPEC section 5 Q6):
  //
  //   by:"streamKey"  -> sv.symbol. Every byte of this path is what shipped
  //                      before ENC-1292, which is what D6's no-migration
  //                      guarantee for stored forum graphs rests on.
  //   by:"none"       -> the request's own top-level streamKey. One shared
  //                      pending tuple for every symbol, so AAPL on port 0 and
  //                      MSFT on port 1 complete each other, and the result is
  //                      ONE logical stream rather than a coin-flip between
  //                      the two input symbols.
  //
  // Buffering and emitting under one key is deliberate: it makes it impossible
  // for the two to drift apart, which is the bug a separate `outSymbol` local
  // would eventually grow.
  const std::string& joinKey =
      (by_ == JoinBy::None) ? outKey_ : sv.symbol;

  std::vector<ArgType> batch;
  std::shared_ptr<INode> p;
  bool late = false;
  {
    std::lock_guard<std::mutex> lk(mx_);
    // Cap distinct symbol count to prevent unbounded map growth. Under
    // `by:"none"` there is exactly one entry and the cap can never trip.
    //
    // ONE lookup, on ONE key. This was a `find` followed by an `emplace`, and
    // the pair was an EQUIVALENT-MUTATION surface: `emplace` returns the
    // existing element when the key is present, so keying the `find` on
    // `sv.symbol` while the `emplace` still used `joinKey` produced
    // bit-identical behaviour and no test could ever have caught it (measured,
    // ENC-1292 mutation M18). `try_emplace` says the key once.
    auto [it, inserted] = buf_.try_emplace(joinKey);
    if (inserted) {
      if (buf_.size() > MAX_SYMBOLS) {
        buf_.erase(it);
        krn::util::logger().log(krn::util::LogLevel::Warn,
          "Aggregate: max symbols reached, dropping",
          {{"symbol", sv.symbol}});
        return;
      }
      it->second.slots.resize(arity_);
      it->second.unkeyedPort.resize(arity_, false);
      it->second.frontier.resize(arity_);
    }

    auto& sb = it->second;
    const std::int64_t bucket = sv.bucketStartMs;
    sb.unkeyedPort[portIndex] = (bucket == 0);
    bool anyUnkeyed = false;
    for (bool u : sb.unkeyedPort) anyUnkeyed = anyUnkeyed || u;
    if (!anyUnkeyed) {
      // ENC-1847 — every input keyed: the tuple for THIS bucket key, kept
      // once complete so a re-sent bucket updates and re-emits its own tuple.
      // Too late: at or before the newest key evicted, or a NEW key older
      // than every kept key while the keys are full (it would be evicted the
      // moment it was inserted).
      late = (sb.horizon && bucket <= *sb.horizon) ||
             (sb.byKey.size() >= kMaxHistoryKeys && bucket < sb.byKey.begin()->first);
      if (!late) {
        // The barrier's slots still follow every value, so a join that turns
        // out to have an unkeyed input (below) starts from where it would.
        if (!sb.slots[portIndex].has_value()) ++sb.filled;
        sb.slots[portIndex] = sv.value;
        if (!sb.frontier[portIndex] || bucket > *sb.frontier[portIndex])
          sb.frontier[portIndex] = bucket;                    // ENC-1851
        auto& t = sb.byKey[bucket];
        if (t.slots.empty()) t.slots.resize(arity_);
        if (!t.slots[portIndex].has_value()) ++t.filled;
        t.slots[portIndex] = sv.value;
        if (t.filled == arity_) {
          batch.reserve(arity_);
          for (std::size_t i = 0; i < arity_; ++i) batch.push_back(*t.slots[i]);
          p = parent_;
          // An emitted tuple's values are consumed by the barrier too, as
          // they were before ENC-1847, so an input that later turns unkeyed
          // does not re-pair them.
          for (auto& s : sb.slots) s.reset();
          sb.filled = 0;
        }
        // Bound the kept keys (ENC-1851): the oldest goes once no input can
        // still send it, or past the safety cap, and a value for it or an
        // older key is too late from then on.
        while (!sb.byKey.empty() &&
               (sb.byKey.size() > kMaxHistoryKeys ||
                everyInputIsPast(sb.frontier, sb.byKey.begin()->first))) {
          sb.horizon = sb.byKey.begin()->first;
          sb.byKey.erase(sb.byKey.begin());
        }
      }
    } else {
      // An input whose latest value carries no bucket key: the barrier,
      // exactly as before ENC-1847. Such a join's output is not reliably
      // keyed (it reports no keys), so there is no fill for it to match.
      if (!sb.slots[portIndex].has_value()) ++sb.filled;
      sb.slots[portIndex] = sv.value;        // last-value-wins within the tuple

      if (sb.filled < arity_) return;        // tuple not complete yet

      // Complete. Emit in DECLARED PORT ORDER, then reset the barrier.
      batch.reserve(arity_);
      for (std::size_t i = 0; i < arity_; ++i)
        batch.push_back(std::move(*sb.slots[i]));
      for (auto& s : sb.slots) s.reset();
      sb.filled = 0;

      p = parent_;
    }
  }

  if (late) {
    krn::util::MetricRegistry::instance().increment("aggregate.late_dropped");
    if (!warnedLate_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "Aggregate: dropping a value for a bucket key older than every key it "
        "keeps (past every input's declared lateness, or past the safety cap of "
        "kMaxHistoryKeys behind a slow or silent input); counted in aggregate.late_dropped",
        {{"symbol", sv.symbol}});
    return;
  }

  // Forward outside the lock to avoid holding it during downstream calls.
  if (p) {
    for (auto& v : batch) {
      // ENC-1280: the tuple is released by `sv`, so every value in it is
      // forwarded under `sv`'s bucket identity.
      // ENC-1291 / SPEC Q5: still one onValue per member, deliberately — the
      // tuple is not delivered as a unit. See the header.
      // ENC-1292 / SPEC Q6: the SYMBOL, however, is the join key, not `sv`'s —
      // identical to `sv.symbol` under the default, and the request's own
      // streamKey under `by:"none"`, where `sv.symbol` is whichever side
      // happened to arrive second and is therefore a race.
      // ENC-1760: and under `sv`'s event time, by the same rule.
      p->onValue(StreamValue{ joinKey, std::move(v), sv.bucketStartMs,
                              sv.eventTimeNs });
    }
  }
}

void Aggregate::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);

  std::vector<std::shared_ptr<INode>> ports;
  {
    std::lock_guard<std::mutex> lk(mx_);
    buf_.clear();
    parent_.reset();
    ports.swap(ports_);
  }
  for (auto& p : ports)
    if (p) p->shutdown();
}

} // namespace krn

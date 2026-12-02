#include "krn/nodes/Pack.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"
#include <algorithm>
#include <iterator>
#include <stdexcept>

namespace krn {

Pack::Pack(std::vector<std::string> names,
           std::shared_ptr<INode> downstream,
           JoinBy by,
           std::string outStreamKey,
           EmitPolicy emit,
           std::vector<std::int64_t> inputReachMs)
  : reachMs_(std::move(inputReachMs)), names_(std::move(names)), by_(by),
    outKey_(std::move(outStreamKey)), emit_(emit),
    downstream_(std::move(downstream)) {
  if (names_.empty())
    throw std::invalid_argument("Pack: at least one field required");
  if (!reachMs_.empty() && reachMs_.size() != names_.size())
    throw std::invalid_argument("Pack: one reach per field required");

  // ENC-1292 / SPEC section 5 Q6 — same invariant as Aggregate's: a join that
  // ignores the symbol has no identity of its own and must be given one.
  if (by_ == JoinBy::None && outKey_.empty())
    throw std::invalid_argument(
      "Pack: by:\"none\" requires a non-empty output streamKey — a join that "
      "ignores the symbol has no identity of its own and must be given the "
      "request's top-level 'streamKey' (SPEC "
      "specs/2026-09-20-krn-join-correctness section 5 Q6)");
}

std::size_t Pack::keptKeys(const std::string& joinKey) const {
  std::lock_guard<std::mutex> lk(mx_);
  auto it = state_.find(joinKey);
  return it == state_.end() ? 0 : it->second.keys.size();
}

void Pack::addPort(std::shared_ptr<INode> port) {
  ports_.push_back(std::move(port));
}

void Pack::onPortValue(std::size_t idx, const StreamValue& sv) {
  if (stopping_.load(std::memory_order_acquire)) return;
  if (idx >= names_.size()) return;

  // ENC-1292 / SPEC D1, Q6 — the declared correlation key, and the identity
  // the assembled Record is emitted under. See Aggregate::onPortValue.
  const std::string& joinKey =
      (by_ == JoinBy::None) ? outKey_ : sv.symbol;

  const std::int64_t bucket = sv.bucketStartMs;   // 0 = no bucket key
  std::vector<StreamValue> outs;
  std::shared_ptr<INode> ds;
  bool late = false;
  {
    std::lock_guard<std::mutex> lk(mx_);

    // ONE lookup, on ONE key — see the note in Aggregate::onPortValue on why
    // a find/emplace pair on two different keys is an equivalent-mutation
    // surface no test can gate (ENC-1292 mutation M18).
    auto [it, inserted] = state_.try_emplace(joinKey);
    if (inserted) {
      if (state_.size() > MAX_SYMBOLS) {
        state_.erase(it);
        krn::util::logger().log(krn::util::LogLevel::Warn,
          "Pack: max symbols reached, dropping", {{"symbol", sv.symbol}});
        return;
      }
      const std::size_t n = names_.size();
      it->second.stamp.resize(n, 0);
      it->second.unkeyed.resize(n);
      it->second.byKey.resize(n);
      it->second.floor.resize(n);
      it->second.frontier.resize(n);
    }

    auto& st = it->second;
    const std::size_t n = names_.size();
    // ENC-1847: a value for a bucket key older than every key kept cannot be
    // joined with the other fields' values for its bucket any more.
    // So is a NEW key older than every kept key while the keys are full: it
    // would be evicted the moment it was inserted.
    late = bucket != 0 &&
           ((st.horizon && bucket <= *st.horizon) ||
            (st.keys.size() >= kMaxHistoryKeys && bucket < *st.keys.begin()));
    if (!late) {
      const bool seen = st.stamp[idx] != 0 || st.unkeyed[idx] ||
                        !st.byKey[idx].empty() || st.floor[idx];
      if (!seen) ++st.filled;
      // Stamp BEFORE the completeness check: the first bucket's leading
      // fields arrive while the record is still incomplete.
      st.stamp[idx] = bucket;
      if (bucket == 0) {
        st.unkeyed[idx] = Held{ArgValue{sv.value}, sv.warm};
      } else {
        st.byKey[idx][bucket] = Held{ArgValue{sv.value}, sv.warm};
        st.keys.insert(bucket);
        if (!st.frontier[idx] || bucket > *st.frontier[idx]) st.frontier[idx] = bucket;
        auto& et = st.keyEventNs[bucket];
        et = std::max(et, sv.eventTimeNs);
      }

      // The record under key `k` (nullopt: the latest record), or nothing if
      // some field has no value for it.
      // ENC-1839: `warm` is set to whether every joined value is warm.
      bool warm = true;
      auto recordAt = [&](std::optional<std::int64_t> k,
                          bool exact) -> std::optional<Record> {
        Record rec;
        rec.fields.reserve(n);
        warm = true;
        for (std::size_t i = 0; i < n; ++i) {
          const Held* v = nullptr;
          if (exact) {
            auto f = st.byKey[i].find(*k);
            if (f != st.byKey[i].end()) v = &f->second;
          } else {
            v = asOf(st, i, k);
          }
          if (!v) return std::nullopt;
          warm = warm && v->warm;
          rec.fields.push_back(RecordField{names_[i], v->value});
        }
        return rec;
      };

      if (st.filled == n) {
        // ENC-1720 / SPEC D13 — onBucketClose: one complete record per
        // bucket, emitted only when EVERY field holds a value for the
        // arriving value's bucket, so it never mixes two buckets' inputs.
        //
        // ENC-1762 / chart-fill SPEC D-g: a closed bucket is only LOGICAL. A
        // late straggler that completes a set for a bucket already emitted —
        // the same one or an older one — emits that bucket AGAIN, assembled
        // from every field's value for THAT bucket (ENC-1847), and the
        // Responder gives it a strictly higher watermark.
        if (emit_ == EmitPolicy::OnBucketClose) {
          bool unbucketed = (bucket == 0);
          for (std::size_t i = 0; i < n && !unbucketed; ++i)
            unbucketed = (st.stamp[i] == 0);
          if (unbucketed) {
            // Some field has no bucket basis — the arriving value or one
            // already held: such a set can never share a bucket. Say so once
            // rather than emitting nothing in silence.
            if (!warnedUnbucketed_.exchange(true, std::memory_order_relaxed))
              krn::util::logger().log(krn::util::LogLevel::Warn,
                "Pack: emit onBucketClose but a field of a complete input set "
                "carries no bucketStartMs; nothing is emitted (feed every field from a bucketed "
                "source such as TumblingWindow or BucketTime)",
                {{"symbol", sv.symbol}});
          } else if (auto rec = recordAt(bucket, /*exact=*/true)) {
            outs.push_back(StreamValue{joinKey, ArgType{std::move(*rec)}, bucket,
                                       sv.eventTimeNs, 0, {}, warm});
          }
        } else if (bucket == 0) {
          // combineLatest (ENC-643): the latest record, under no key.
          if (auto rec = recordAt(std::nullopt, /*exact=*/false))
            outs.push_back(StreamValue{joinKey, ArgType{std::move(*rec)}, 0,
                                       sv.eventTimeNs, 0, {}, warm});
        } else {
          // ENC-1847 — OnUpdate, keyed: the record for this key, and for every
          // later key whose record reads this field's value for it (up to the
          // field's next key), since those records changed with it. In key
          // order that is only this key: exactly combineLatest.
          const auto& mine = st.byKey[idx];
          auto next = mine.upper_bound(bucket);
          // A later key's record keeps an event time inside that key (the
          // newest any field brought for it), never the arriving value's: a
          // downstream event-time window places a value by its event time.
          for (auto k = st.keys.lower_bound(bucket); k != st.keys.end(); ++k) {
            if (next != mine.end() && *k >= next->first) break;
            if (auto rec = recordAt(*k, /*exact=*/false))
              outs.push_back(StreamValue{joinKey, ArgType{std::move(*rec)}, *k,
                                         *k == bucket ? sv.eventTimeNs
                                                      : st.keyEventNs[*k],
                                         0, {}, warm});
          }
        }
        if (!outs.empty()) ds = downstream_;
      }

      // Bound the kept keys (ENC-1847, ENC-1851). The oldest key goes once no
      // field can still send it, or past the safety cap; each field keeps its
      // value there as the as-of value of later keys it lacks.
      while (!st.keys.empty() &&
             (st.keys.size() > kMaxHistoryKeys || everyFieldIsPast(st, *st.keys.begin()))) {
        const std::int64_t oldest = *st.keys.begin();
        for (std::size_t i = 0; i < n; ++i) {
          auto f = st.byKey[i].find(oldest);
          if (f == st.byKey[i].end()) continue;
          st.floor[i] = std::move(f->second);
          st.byKey[i].erase(f);
        }
        st.keys.erase(st.keys.begin());
        st.keyEventNs.erase(oldest);
        st.horizon = oldest;
      }
    }
  }

  if (late) {
    krn::util::MetricRegistry::instance().increment("pack.late_dropped");
    if (!warnedLate_.exchange(true, std::memory_order_relaxed))
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "Pack: dropping a value for a bucket key older than every key it keeps "
        "(past every field's declared lateness, or past the safety cap of "
        "kMaxHistoryKeys behind a slow or silent field); counted in pack.late_dropped",
        {{"symbol", sv.symbol}});
    return;
  }

  // ENC-1280: a record belongs to the bucket it was assembled for. ENC-1760:
  // dated by the arriving field's event time.
  if (ds)
    for (const auto& o : outs) ds->onValue(o);
}

bool Pack::everyFieldIsPast(const SymState& st, std::int64_t k) const {
  bool anyKeyed = false;
  for (std::size_t i = 0; i < reachMs_.size(); ++i) {
    const std::int64_t r = reachMs_[i];
    if (r == kNeverKeyed) continue;            // never sends a key
    if (r == kReachUnknown) return false;
    anyKeyed = true;
    // A field that has delivered nothing yet may still send `k` first time;
    // one whose newest key is within its reach of `k` may still (re-)send it.
    if (!st.frontier[i] || k > *st.frontier[i] - r) return false;
  }
  // No field declared keyed (or no reach given at all): a keyed value here was
  // not foreseen, so only the safety cap evicts.
  return anyKeyed;
}

const Pack::Held* Pack::asOf(const SymState& st, std::size_t f,
                           std::optional<std::int64_t> k) {
  const auto& m = st.byKey[f];
  if (!k) {
    // The latest record: the field's most recent value, keyed (its greatest
    // key) or not.
    if (st.stamp[f] == 0) return st.unkeyed[f] ? &*st.unkeyed[f] : nullptr;
    if (!m.empty()) return &m.rbegin()->second;
    return st.floor[f] ? &*st.floor[f] : nullptr;
  }
  // Its value for the greatest key <= k; else for the greatest key evicted
  // (always older than k); else its value with no key (a raw source).
  auto it = m.upper_bound(*k);
  if (it != m.begin()) return &std::prev(it)->second;
  if (st.floor[f]) return &*st.floor[f];
  return st.unkeyed[f] ? &*st.unkeyed[f] : nullptr;
}

void Pack::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);

  std::vector<std::shared_ptr<INode>> ports;
  {
    std::lock_guard<std::mutex> lk(mx_);
    state_.clear();
    downstream_.reset();
    ports.swap(ports_);
  }
  for (auto& p : ports)
    if (p) p->shutdown();
}

// ENC-1764, ENC-1839: see Pack.hpp.
std::optional<bool> Pack::warmupSatisfied() const noexcept {
  // onBucketClose joins the values FOR a key only: no state carries from one
  // bucket to the next, so each record's own bit says everything.
  if (emit_ == EmitPolicy::OnBucketClose) return true;
  std::lock_guard<std::mutex> lk(mx_);
  if (state_.empty()) return false;
  for (const auto& [key, st] : state_) {
    if (st.filled < names_.size()) return false;
    // A later record reads each field's latest value as of its key.
    for (std::size_t f = 0; f < names_.size(); ++f) {
      const Held* h = asOf(st, f, std::nullopt);
      if (!h || !h->warm) return false;
    }
  }
  return true;
}

} // namespace krn

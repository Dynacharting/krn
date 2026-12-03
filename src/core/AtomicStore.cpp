// src/core/AtomicStore.cpp
#include "krn/AtomicStore.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"
#include <algorithm>
#include <iterator>
#include <limits>
#include <mutex>
#include <thread>
#include <tuple>
#include <vector>

namespace krn {
namespace {

// ── ENC-1340: writer starvation under a continuous reader population ────────
//
// THE HAZARD. `std::shared_mutex` is, on libstdc++/glibc, a `pthread_rwlock_t`
// built with DEFAULT attributes, i.e. PTHREAD_RWLOCK_PREFER_READER_NP. A
// reader that arrives while other readers hold the lock is admitted
// immediately EVEN IF a writer is already blocked. So a set of readers whose
// acquisitions overlap — which is what a read-heavy loop with little work
// between reads produces — can hold the shared count above zero indefinitely,
// and the writer waits for as long as they keep going. There is no bound on
// that wait; it is starvation, not slowness.
//
// THE MEASUREMENT (this is not a theoretical shape). It is the mechanism
// behind tests/integration/ConcurrencyContentionTest.cpp's
// MultiReaderMultiWriterNoTornReads — 4 readers calling get() with zero work
// in between, against 4 writers. 40 runs on an otherwise-quiet 16-core box,
// loadavg 5.1-12.1, each capped at 25 s:
//
//     30 runs   1075-1370 ms    (healthy mode, median 1209 ms)
//     10 runs   2814 ms - >25 s (starved mode: 25% of runs)
//      of which 3 ran past the 25 s cap
//
// The distribution is BIMODAL, not a long tail — a mean over it describes no
// run that ever happened. Uncapped, one such run was clocked at 71 s against a
// 1.2 s median (ENC-1338). The test always PASSES, which is why it went
// unnoticed for so long; what it corrupts is every wall-clock measurement made
// over a suite containing it, and this repo's verification discipline runs the
// binary dozens of times per mutation sweep.
//
// THE MITIGATION. A writer publishes that it is queued BEFORE it blocks, and
// an arriving reader yields kReaderYieldsWhenWriterQueued times while that is
// true, giving the shared count a chance to drain to zero.
//
// THE BOUND IS MEASURED, NOT PICKED. Sweeping it on the same box (15 runs per
// row, 25 s cap, loadavg ~4-5; `reads` is the reader throughput the test now
// records, against 80,000 writes):
//
//     yields   starved   slowest run   mean reads   min reads
//        0      3 / 15      >25 s        47.4 M      18.5 M     <- the bug
//        1      0 / 15       629 ms      492 K       455 K      <- chosen
//        2      0 / 15       649 ms      380 K       358 K
//        4      0 / 15       609 ms      454 K       322 K
//        8      0 / 15       187 ms       93 K        64 K
//       64      0 / 15        21 ms      2.3 K         -
//
// Read that table in both directions, because the second direction is the trap.
// Downward, any non-zero value kills the starvation. Upward, the read counts
// collapse: at 64 the readers manage 2,335 reads against 80,000 writes, i.e.
// the test "passes" in 14 ms having barely overlapped the writers at all — a
// concurrency test turned into a no-op by its own fix. That is not a
// hypothesis; it is what the first attempt at this change did, and
// MultiReaderMultiWriterNoTornReads's reader-throughput assertion (added by
// ENC-1340 for exactly this reason) is what caught it.
//
// 1 is therefore the right value and the largest one is the wrong instinct:
// it is sufficient, and it preserves the most overlap. The baseline's 47 M
// reads are not a target to recover — those reads are the pathology itself,
// readers spinning for 25 s because the writers cannot get in.
//
// It is deliberately a HINT and deliberately BOUNDED:
//   * bounded, so a continuous write stream cannot starve readers — the exact
//     mirror of the bug being fixed. A reader stands down for one yield and
//     then takes the lock regardless of what the writers are doing. Strict
//     writer preference (a hand-rolled fair rwlock, or
//     PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP) would trade this bug for
//     that one.
//   * costs the read path ONE acquire-ordered atomic load when no writer is
//     queued, which is the uncontended steady state, and nothing else. A fair
//     rwlock would put a std::mutex round trip on every get().
//   * needs no non-portable rwlock attribute and no platform #ifdef —
//     specs/2026-09-16-krn-code-review-remediation D9 wants a portable,
//     reproducible default build.
//
// What it does NOT claim: it is not a fairness guarantee. A reader that has
// spent its yield still overtakes a queued writer. It converts an unbounded
// starvation into a bounded delay, which is the property the data path
// actually needs.
constexpr int kReaderYieldsWhenWriterQueued = 1;

// Publishes "a writer is queued" for exactly as long as the writer is blocked
// on the unique lock. Released explicitly once the lock is held — readers that
// arrive after that point would block on the shared lock anyway, so keeping
// them spinning would be pure waste. Exception-safe: the destructor releases
// if lock acquisition threw.
class WriterQueueTicket {
public:
  explicit WriterQueueTicket(std::atomic<unsigned>& queued) : queued_(&queued) {
    queued_->fetch_add(1, std::memory_order_release);
  }
  WriterQueueTicket(const WriterQueueTicket&)            = delete;
  WriterQueueTicket& operator=(const WriterQueueTicket&) = delete;
  void release() noexcept {
    if (auto* q = queued_) {
      queued_ = nullptr;
      q->fetch_sub(1, std::memory_order_release);
    }
  }
  ~WriterQueueTicket() { release(); }

private:
  std::atomic<unsigned>* queued_;
};

} // namespace

void AtomicStore::setCaps(std::size_t maxStreamKeys, std::size_t maxFieldsPerStreamKey) {
  WriterQueueTicket ticket(_writersQueued);
  std::unique_lock lock(_mutex);
  ticket.release();
  _maxStreamKeys         = maxStreamKeys;
  _maxFieldsPerStreamKey = maxFieldsPerStreamKey;
}

// ── ENC-1841: versions by event time (see the header) ─────────────────────
namespace {
// An untimed write sorts before every event time, pre-epoch ones included, so
// it is in force at any time until a timed version supersedes it.
constexpr std::int64_t kUntimed = std::numeric_limits<std::int64_t>::min();
} // namespace

AtomicStore::Slot* AtomicStore::slotForWrite(const std::string& streamKey,
                                             const std::string& field) {
  auto skIt = _data.find(streamKey);
  if (skIt == _data.end()) {
    if (_maxStreamKeys > 0 && _data.size() >= _maxStreamKeys) {
      // Cap reached — drop the write rather than evict.
      return nullptr;
    }
    skIt = _data.emplace(streamKey, FieldMap{}).first;
  }
  return slotForWrite(skIt->second, streamKey, field);
}

AtomicStore::Slot* AtomicStore::slotForWrite(FieldMap& fm, const std::string& streamKey,
                                             const std::string& field) {
  auto it = fm.find(field);
  if (it != fm.end()) return &it->second;
  if (_maxFieldsPerStreamKey > 0 && fm.size() >= _maxFieldsPerStreamKey) return nullptr;
  Slot s;
  if (auto lk = _lookbacks.find(streamKey); lk != _lookbacks.end())
    if (auto f = lk->second.find(field); f != lk->second.end() && !f->second.empty()) {
      s.lookbackNs = widestOf(f->second);
      s.retention  = retentionOf(f->second);
    }
  return &fm.emplace(field, std::move(s)).first->second;
}

// ENC-1871. Under `_mutex`.
AsOfRetention AtomicStore::retentionOf(const std::vector<Decl>& decls) {
  AsOfRetention r;
  for (const auto& d : decls) {
    if (d.floor) {
      if (std::find(r.floors.begin(), r.floors.end(), d.floor) == r.floors.end())
        r.floors.push_back(d.floor);
    } else {
      r.spanNs = std::max(r.spanNs, d.lookbackNs);
    }
  }
  return r;
}

std::int64_t AtomicStore::widestOf(const std::vector<Decl>& decls) {
  std::int64_t w = -1;
  for (const auto& d : decls) w = std::max(w, d.lookbackNs);
  return w;
}

// A NEW slot's `value` is default-constructed and `versions` empty; both are
// overwritten here, so neither is ever read before its first write.
std::size_t AtomicStore::write(Slot& s, ArgType value, std::int64_t eventTimeNs,
                               bool* lateWritePruned) {
  s.valueEventNs = eventTimeNs;
  if (s.lookbackNs < 0) {          // undeclared: the latest arrival, as always
    s.value = std::move(value);
    return 0;
  }
  if (eventTimeNs == 0) {          // untimed: one value, in force at every time
    s.versions.clear();
    s.versions.emplace_back(kUntimed, value);
    s.pruned = false;
    s.value = std::move(value);
    return 0;
  }
  // `value` stays the latest ARRIVAL, so `get` and `snapshot` answer exactly
  // as before for every reader that did not ask for a time.
  s.value = value;
  // After every version at or before this time: the later arrival wins a tie.
  // In order (the common case) this is an append: O(1) on a deque.
  auto pos = std::upper_bound(
      s.versions.begin(), s.versions.end(), eventTimeNs,
      [](std::int64_t t, const auto& v) { return t < v.first; });
  s.versions.emplace(pos, eventTimeNs, std::move(value));
  pruneRetention(s);
  // ENC-1871 (ENC-1875's repro): a write older than everything the key keeps
  // is erased as it lands. Retention pops a prefix and the write sorts after
  // every version at its own time, so it survived iff its time is not older
  // than the oldest kept. Counted (outside the lock) — never silent.
  if (lateWritePruned && (s.versions.empty() || eventTimeNs < s.versions.front().first))
    *lateWritePruned = true;
  return pruneCap(s);
}

std::size_t AtomicStore::prune(Slot& s) {
  pruneRetention(s);
  const std::size_t capDrops = pruneCap(s);
  trimNoValue(s);
  return capDrops;
}

// ENC-1882: a valueless time is kept no longer than the versions around it
// and never more of them than the cap.
void AtomicStore::trimNoValue(Slot& s) const {
  auto& nv = s.noValueAt;
  if (nv.empty()) return;
  if (s.lookbackNs < 0) { nv.clear(); return; }
  if (!s.versions.empty())
    nv.erase(nv.begin(), std::lower_bound(nv.begin(), nv.end(), s.versions.front().first));
  if (nv.size() > _maxAsOfVersions)
    nv.erase(nv.begin(), nv.begin() + static_cast<std::ptrdiff_t>(nv.size() - _maxAsOfVersions));
}

void AtomicStore::pruneRetention(Slot& s) {
  if (s.lookbackNs < 0 || s.versions.empty()) return;
  // ENC-1871: keep everything at or after the cutoff — the oldest time any
  // live reader can still ask, i.e. its clock's floor — and the newest
  // version older than that (the value in force at the cutoff). Pops from
  // the front: O(removed).
  const std::int64_t cutoff = s.retention.cutoffNs(s.versions.back().first);
  if (cutoff == std::numeric_limits<std::int64_t>::min()) return;   // keep all
  auto firstKept = std::lower_bound(
      s.versions.begin(), s.versions.end(), cutoff,
      [](const auto& v, std::int64_t t) { return v.first < t; });
  if (firstKept != s.versions.begin()) --firstKept;   // the base in force at the cutoff
  if (firstKept != s.versions.begin()) {
    s.versions.erase(s.versions.begin(), firstKept);
    s.pruned = true;
  }
}

std::size_t AtomicStore::pruneCap(Slot& s) {
  if (s.lookbackNs < 0) return 0;
  // ENC-1870: the safety cap, whatever the retention. The oldest go first;
  // a reader older than what is kept is answered unknown (ENC-1871).
  if (s.versions.size() <= _maxAsOfVersions) return 0;
  const std::size_t over = s.versions.size() - _maxAsOfVersions;
  s.versions.erase(s.versions.begin(),
                   s.versions.begin() + static_cast<std::ptrdiff_t>(over));
  s.pruned = true;
  return over;
}

void AtomicStore::countCapDrops(std::size_t n, const std::string& streamKey,
                                const std::string& field) {
  if (n == 0) return;
  _asOfVersionsDropped.fetch_add(n, std::memory_order_relaxed);
  util::MetricRegistry::instance().increment("store.asof_versions_dropped",
                                             static_cast<double>(n));
  if (!_warnedAsOfCap.exchange(true, std::memory_order_relaxed))
    util::logger().log(util::LogLevel::Warn,
      "AtomicStore: a declared key reached the as-of version cap; its oldest "
      "versions are dropped and counted in store.asof_versions_dropped (ENC-1870)",
      {{"streamKey", streamKey}, {"field", field}});
}

// ENC-1871. Outside `_mutex`.
void AtomicStore::countLateWritePruned(const std::string& streamKey,
                                       const std::string& field) {
  _asOfLateWritesPruned.fetch_add(1, std::memory_order_relaxed);
  util::MetricRegistry::instance().increment("store.asof_late_writes_pruned");
  if (!_warnedLateWritePruned.exchange(true, std::memory_order_relaxed))
    util::logger().log(util::LogLevel::Warn,
      "AtomicStore: a timed write older than every version its key keeps was "
      "erased on insert; counted in store.asof_late_writes_pruned (ENC-1871)",
      {{"streamKey", streamKey}, {"field", field}});
}

void AtomicStore::countUnknownRead(const std::string& streamKey, const std::string& field,
                                   std::int64_t eventTimeNs) const {
  _asOfUnknownReads.fetch_add(1, std::memory_order_relaxed);
  util::MetricRegistry::instance().increment("store.asof_unknown_reads");
  if (!_warnedUnknownRead.exchange(true, std::memory_order_relaxed))
    util::logger().log(util::LogLevel::Warn,
      "AtomicStore: an as-of read needs a version that was not kept (pruned by "
      "retention or the version cap, or older than the key's declaration); "
      "answered unknown, never a newer value; counted in "
      "store.asof_unknown_reads (ENC-1871)",
      {{"streamKey", streamKey}, {"field", field},
       {"eventTimeNs", std::to_string(eventTimeNs)}});
}

void AtomicStore::setMaxAsOfVersions(std::size_t maxVersions) {
  WriterQueueTicket ticket(_writersQueued);
  std::unique_lock lock(_mutex);
  ticket.release();
  // Two at least: a version and the base in force before it.
  _maxAsOfVersions = std::max<std::size_t>(2, maxVersions);
}

std::size_t AtomicStore::maxAsOfVersions() const {
  std::shared_lock lock(_mutex);
  return _maxAsOfVersions;
}

void AtomicStore::set(const std::string& streamKey, const std::string& field, ArgType value) {
  setAt(streamKey, field, std::move(value), 0);
}

void AtomicStore::setAt(const std::string& streamKey, const std::string& field,
                        ArgType value, std::int64_t eventTimeNs) {
  std::vector<std::shared_ptr<AsOfWatcher>> watchers;
  std::size_t capDrops = 0;
  bool latePruned = false;
  {
    WriterQueueTicket ticket(_writersQueued);
    std::unique_lock lock(_mutex);
    ticket.release();
    Slot* s = slotForWrite(streamKey, field);
    if (!s) return;
    capDrops = write(*s, std::move(value), eventTimeNs, &latePruned);
    if (eventTimeNs != 0 && !_watchers.empty()) collectWatchers(streamKey, field, watchers);
  }
  countCapDrops(capDrops, streamKey, field);   // ENC-1870: outside the lock
  if (latePruned) countLateWritePruned(streamKey, field);   // ENC-1871
  notify(watchers, eventTimeNs);   // ENC-1869: outside the lock
}

void AtomicStore::setBatch(const std::string& streamKey,
                           const std::vector<std::pair<std::string, ArgType>>& fields) {
  setBatchAt(streamKey, fields, 0);
}

void AtomicStore::setBatchAt(const std::string& streamKey,
                             const std::vector<std::pair<std::string, ArgType>>& fields,
                             std::int64_t eventTimeNs,
                             std::vector<std::shared_ptr<AsOfWatcher>>* deferred) {
  std::vector<std::shared_ptr<AsOfWatcher>> own;
  std::vector<std::shared_ptr<AsOfWatcher>>& watchers = deferred ? *deferred : own;
  std::size_t capDrops = 0;
  const std::string* capField = nullptr;
  std::vector<const std::string*> latePruned;   // ENC-1871
  {
    WriterQueueTicket ticket(_writersQueued);
    std::unique_lock lock(_mutex);
    ticket.release();

    auto skIt = _data.find(streamKey);
    if (skIt == _data.end()) {
      if (_maxStreamKeys > 0 && _data.size() >= _maxStreamKeys) {
        return;
      }
      skIt = _data.emplace(streamKey, FieldMap{}).first;
    }
    auto& fm = skIt->second;

    const bool watched = eventTimeNs != 0 && _watchers.contains(streamKey);
    for (const auto& [key, val] : fields) {
      Slot* s = slotForWrite(fm, streamKey, key);
      if (!s) continue;
      bool pruned = false;
      if (const std::size_t d = write(*s, val, eventTimeNs, &pruned); d != 0) {
        capDrops += d;
        if (!capField) capField = &key;
      }
      if (pruned) latePruned.push_back(&key);
      if (watched) collectWatchers(streamKey, key, watchers);
    }
  }
  if (capField) countCapDrops(capDrops, streamKey, *capField);   // ENC-1870
  for (const std::string* k : latePruned) countLateWritePruned(streamKey, *k);
  // ENC-1869: one call per distinct watcher for the whole batch, outside the
  // lock, so a watcher may read the store.
  if (!deferred) notify(watchers, eventTimeNs);
}

void AtomicStore::notifyWatchers(const std::vector<std::shared_ptr<AsOfWatcher>>& ws,
                                 std::int64_t eventTimeNs) {
  notify(ws, eventTimeNs);
}

// ENC-1869. Under `_mutex` (unique: dead entries are pruned in place).
void AtomicStore::collectWatchers(const std::string& streamKey, const std::string& field,
                                  std::vector<std::shared_ptr<AsOfWatcher>>& out) {
  auto sk = _watchers.find(streamKey);
  if (sk == _watchers.end()) return;
  auto f = sk->second.find(field);
  if (f == sk->second.end()) return;
  auto& list = f->second;
  for (auto it = list.begin(); it != list.end();) {
    if (auto w = it->lock()) {
      if (std::find(out.begin(), out.end(), w) == out.end()) out.push_back(std::move(w));
      ++it;
    } else {
      it = list.erase(it);
    }
  }
}

void AtomicStore::notify(const std::vector<std::shared_ptr<AsOfWatcher>>& ws,
                         std::int64_t eventTimeNs) {
  for (const auto& w : ws) w->onVersionWritten(eventTimeNs);
}

void AtomicStore::watchVersions(const std::string& streamKey, const std::string& field,
                                const std::shared_ptr<AsOfWatcher>& watcher) {
  if (!watcher) return;
  WriterQueueTicket ticket(_writersQueued);
  std::unique_lock lock(_mutex);
  ticket.release();
  auto& list = _watchers[streamKey][field];
  for (const auto& w : list)
    if (w.lock() == watcher) return;
  list.emplace_back(watcher);
}

// ENC-1842. See the header.
void AtomicStore::setDerivedAt(
    const std::string& streamKey, const std::string& field,
    const std::vector<std::pair<std::int64_t, std::optional<ArgType>>>& versions,
    std::int64_t changedAtNs,
    std::vector<std::shared_ptr<AsOfWatcher>>* deferred) {
  if (versions.empty()) return;
  std::vector<std::shared_ptr<AsOfWatcher>> own;
  std::vector<std::shared_ptr<AsOfWatcher>>& watchers = deferred ? *deferred : own;
  std::size_t capDrops = 0;
  {
    WriterQueueTicket ticket(_writersQueued);
    std::unique_lock lock(_mutex);
    ticket.release();
    Slot* s = slotForWrite(streamKey, field);
    if (!s) return;
    s->derived = true;
    for (auto it = versions.rbegin(); it != versions.rend(); ++it) {
      if (it->second) {   // the newest time that has a value
        s->value = *it->second;
        s->valueEventNs = it->first;
        break;
      }
    }
    if (s->lookbackNs >= 0) {   // undeclared: the one latest slot
      for (const auto& [t, v] : versions) {
        // Replace every version at exactly `t`: a recompute's value at `t` is
        // the whole answer as of `t`, so keeping the older ones would only grow.
        auto lo = std::lower_bound(s->versions.begin(), s->versions.end(), t,
                                   [](const auto& x, std::int64_t tt) { return x.first < tt; });
        auto hi = std::upper_bound(lo, s->versions.end(), t,
                                   [](std::int64_t tt, const auto& x) { return tt < x.first; });
        // ENC-1882: a time a recompute left with no value (every write there
        // threw) is remembered, valueless, so `asOfChangedUntil(t)` still
        // sees that the answer as of `t` may have moved. A value at `t` ends it.
        auto nv = std::lower_bound(s->noValueAt.begin(), s->noValueAt.end(), t);
        const bool marked = nv != s->noValueAt.end() && *nv == t;
        if (!v) {
          if (!marked) s->noValueAt.insert(nv, t);
        } else if (marked) {
          s->noValueAt.erase(nv);
        }
        if (!v) {
          s->versions.erase(lo, hi);
        } else if (lo != hi) {
          lo->second = *v;
          s->versions.erase(std::next(lo), hi);
        } else {
          s->versions.emplace(lo, t, *v);
        }
      }
      capDrops = prune(*s);
    }
    if (!_watchers.empty()) collectWatchers(streamKey, field, watchers);
  }
  countCapDrops(capDrops, streamKey, field);   // ENC-1870: outside the lock
  // ENC-1869's watchers, as for a timed write, at the time the change was
  // made (`asOfChangedUntil` answers "forever" from it for a derived key).
  if (!deferred) notify(watchers, changedAtNs != 0 ? changedAtNs : versions.front().first);
}

std::vector<std::pair<std::string, AsOfRetention>>
AtomicStore::declaredLookbacks(const std::string& streamKey) const {
  std::vector<std::pair<std::string, AsOfRetention>> out;
  std::shared_lock lock(_mutex);
  auto it = _lookbacks.find(streamKey);
  if (it == _lookbacks.end()) return out;
  for (const auto& [field, live] : it->second)
    if (!live.empty()) out.emplace_back(field, retentionOf(live));
  return out;
}

AsOfRetention AtomicStore::retention(const std::string& streamKey,
                                     const std::string& field) const {
  std::shared_lock lock(_mutex);
  auto lk = _lookbacks.find(streamKey);
  if (lk == _lookbacks.end()) return {};
  auto f = lk->second.find(field);
  return f == lk->second.end() ? AsOfRetention{} : retentionOf(f->second);
}

std::optional<ArgType> AtomicStore::getAsOf(const std::string& streamKey,
                                            const std::string& field,
                                            std::int64_t eventTimeNs,
                                            bool* keyExists) const {
  if (keyExists) *keyExists = false;
  for (int i = 0; i < kReaderYieldsWhenWriterQueued &&
                  _writersQueued.load(std::memory_order_acquire) != 0; ++i) {
    std::this_thread::yield();
  }
  bool unknown = false;
  {
    std::shared_lock lock(_mutex);
    auto skIt = _data.find(streamKey);
    if (skIt == _data.end()) return std::nullopt;
    auto it = skIt->second.find(field);
    if (it == skIt->second.end()) return std::nullopt;
    if (keyExists) *keyExists = true;
    const Slot& s = it->second;
    if (s.lookbackNs < 0 || eventTimeNs == 0 || s.versions.empty()) return s.value;
    // The newest version at or before `eventTimeNs`.
    auto pos = std::upper_bound(
        s.versions.begin(), s.versions.end(), eventTimeNs,
        [](std::int64_t t, const auto& v) { return t < v.first; });
    if (pos != s.versions.begin()) return std::prev(pos)->second;
    // Older than every kept version. If none was ever dropped the key truly
    // had no value then. If some were, the version in force then is gone:
    // the answer is UNKNOWN — never the oldest kept, which is newer than
    // asked (ENC-1871, refuse never approximate). Empty, with the key known,
    // so no provider fills it in; counted and warned below.
    unknown = s.pruned;
  }
  if (unknown) countUnknownRead(streamKey, field, eventTimeNs);
  return std::nullopt;
}

void AtomicStore::declareLookback(const std::string& streamKey, const std::string& field,
                                  std::int64_t lookbackNs,
                                  std::shared_ptr<const AsOfFloor> floor) {
  if (lookbackNs < 0) return;
  // ENC-1843: a gate refuses by throwing, before anything is declared. Run
  // outside `_mutex` (a gate reads registries, never this store's lock).
  std::vector<LookbackGate> gates;
  {
    std::lock_guard<std::mutex> g(_gatesMutex);
    gates.reserve(_gates.size());
    for (const auto& [owner, gate] : _gates) gates.push_back(gate);
  }
  for (const auto& gate : gates) gate(streamKey, field);
  [&] {   // under the lock; the hook below runs after it is released
    WriterQueueTicket ticket(_writersQueued);
    std::unique_lock lock(_mutex);
    ticket.release();
    auto& live = _lookbacks[streamKey][field];
    live.push_back(Decl{lookbackNs, std::move(floor)});   // one reference (ENC-1870)
    const std::int64_t declared = widestOf(live);
    AsOfRetention kept = retentionOf(live);
    _lookbackGen.fetch_add(1, std::memory_order_acq_rel);   // ENC-1842
    auto skIt = _data.find(streamKey);
    if (skIt == _data.end()) return;
    auto it = skIt->second.find(field);
    if (it == skIt->second.end()) return;
    Slot& s = it->second;
    if (s.lookbackNs < 0) {
      // An existing value becomes the base, in force until a timed version
      // (its event time was never kept — the documented mid-stream limit).
      s.versions.clear();
      s.versions.emplace_back(s.valueEventNs != 0 ? s.valueEventNs : kUntimed, s.value);
      // Whatever preceded it was never kept: a reader asking for an earlier
      // time gets this oldest kept version, as after pruning.
      s.pruned = s.valueEventNs != 0;
    }
    // A new declaration only keeps more (its cutoff joins the minimum).
    s.lookbackNs = declared;
    s.retention  = std::move(kept);
  }();
  // ENC-1920: outside the lock, before the declarer's first read.
  fireReadDeclared(streamKey, field);
}

void AtomicStore::addReadDeclaredHook(const void* owner, ReadDeclaredHook hook) {
  if (!owner || !hook) return;
  std::lock_guard<std::mutex> g(_gatesMutex);
  for (auto& [o, existing] : _readHooks)
    if (o == owner) { existing = std::move(hook); return; }
  _readHooks.emplace_back(owner, std::move(hook));
}

void AtomicStore::fireReadDeclared(const std::string& streamKey, const std::string& field) {
  std::vector<ReadDeclaredHook> hooks;
  {
    std::lock_guard<std::mutex> g(_gatesMutex);
    if (_readHooks.empty()) return;
    hooks.reserve(_readHooks.size());
    for (const auto& [owner, hook] : _readHooks) hooks.push_back(hook);
  }
  for (const auto& hook : hooks) hook(streamKey, field);
}

void AtomicStore::addLookbackGate(const void* owner, LookbackGate gate) {
  if (!owner || !gate) return;
  std::lock_guard<std::mutex> g(_gatesMutex);
  for (auto& [o, existing] : _gates)
    if (o == owner) { existing = std::move(gate); return; }
  _gates.emplace_back(owner, std::move(gate));
}

bool AtomicStore::hasLookbacks() const {
  std::shared_lock lock(_mutex);
  return !_lookbacks.empty();   // an empty multiset is erased (ENC-1870)
}

// ENC-1870. See the header: a declaration lives as long as its declarer.
void AtomicStore::withdrawLookback(const std::string& streamKey, const std::string& field,
                                   std::int64_t lookbackNs,
                                   const std::shared_ptr<const AsOfFloor>& floor) {
  if (lookbackNs < 0) return;
  std::size_t capDrops = 0;
  {
    WriterQueueTicket ticket(_writersQueued);
    std::unique_lock lock(_mutex);
    ticket.release();
    auto lk = _lookbacks.find(streamKey);
    if (lk == _lookbacks.end()) return;
    auto f = lk->second.find(field);
    if (f == lk->second.end()) return;
    auto& live = f->second;
    auto one = std::find_if(live.begin(), live.end(), [&](const Decl& d) {
      return d.lookbackNs == lookbackNs && d.floor == floor;
    });
    if (one == live.end()) return;           // never declared: nothing to withdraw
    live.erase(one);
    _lookbackGen.fetch_add(1, std::memory_order_acq_rel);   // ENC-1842
    const std::int64_t remaining = widestOf(live);
    AsOfRetention kept = retentionOf(live);
    if (live.empty()) {
      lk->second.erase(f);
      if (lk->second.empty()) _lookbacks.erase(lk);
    }
    auto skIt = _data.find(streamKey);
    if (skIt == _data.end()) return;
    auto it = skIt->second.find(field);
    if (it == skIt->second.end()) return;
    Slot& s = it->second;
    s.lookbackNs = remaining;
    s.retention  = std::move(kept);
    if (remaining < 0) {
      // No declarer left: back to the single latest-arrival slot. `value` and
      // `valueEventNs` already hold the latest arrival.
      s.versions.clear();
      s.versions.shrink_to_fit();
      s.noValueAt.clear();
      s.noValueAt.shrink_to_fit();
      s.pruned = false;
      return;
    }
    // Narrower now: drop what only the withdrawn declaration kept. The cap's
    // share is counted (non-zero only if the cap was lowered since the write).
    capDrops = prune(s);
  }
  countCapDrops(capDrops, streamKey, field);
}

std::int64_t AtomicStore::asOfChangedUntil(const std::string& streamKey,
                                           const std::string& field,
                                           std::int64_t sinceNs) const {
  constexpr std::int64_t kForever = std::numeric_limits<std::int64_t>::max();
  std::shared_lock lock(_mutex);
  auto skIt = _data.find(streamKey);
  if (skIt == _data.end()) return kForever;
  auto it = skIt->second.find(field);
  if (it == skIt->second.end() || it->second.lookbackNs < 0) return kForever;
  const auto& v = it->second.versions;
  auto lo = std::lower_bound(v.begin(), v.end(), sinceNs,
                             [](const auto& x, std::int64_t t) { return x.first < t; });
  // ENC-1842: a derived key changed at `sinceNs` changed every later version
  // too (a builtin over the history carries it forward). That includes a
  // change older than its oldest kept version: the recompute then started at
  // the base it keeps below the lookback, with no version at `sinceNs`.
  // ENC-1882: and a change that left `sinceNs` with no value at all.
  const auto& nv = it->second.noValueAt;
  if (it->second.derived &&
      ((lo != v.end() && lo->first == sinceNs) || (!v.empty() && sinceNs < v.front().first) ||
       std::binary_search(nv.begin(), nv.end(), sinceNs)))
    return kForever;
  if (lo == v.end() || lo->first != sinceNs) return sinceNs;   // nothing changed at it
  auto hi = std::upper_bound(lo, v.end(), sinceNs,
                             [](std::int64_t t, const auto& x) { return t < x.first; });
  return hi == v.end() ? kForever : hi->first;
}

std::int64_t AtomicStore::lookbackNs(const std::string& streamKey,
                                     const std::string& field) const {
  std::shared_lock lock(_mutex);
  auto lk = _lookbacks.find(streamKey);
  if (lk == _lookbacks.end()) return -1;
  auto f = lk->second.find(field);
  return f == lk->second.end() ? -1 : widestOf(f->second);
}

std::size_t AtomicStore::versionCount(const std::string& streamKey,
                                      const std::string& field) const {
  std::shared_lock lock(_mutex);
  auto skIt = _data.find(streamKey);
  if (skIt == _data.end()) return 0;
  auto it = skIt->second.find(field);
  if (it == skIt->second.end()) return 0;
  return it->second.lookbackNs < 0 ? 1 : it->second.versions.size();
}

std::optional<ArgType> AtomicStore::get(const std::string& streamKey, const std::string& field) const {
  // Bounded stand-down so a queued writer can get in — see the ENC-1340 note
  // at the top of this file. One atomic load in the common (no writer queued)
  // case; the loop body runs only while a writer is actually blocked.
  for (int i = 0; i < kReaderYieldsWhenWriterQueued &&
                  _writersQueued.load(std::memory_order_acquire) != 0; ++i) {
    std::this_thread::yield();
  }

  std::shared_lock lock(_mutex);

  auto skIt = _data.find(streamKey);
  if (skIt == _data.end()) return std::nullopt;

  const auto& fieldMap = skIt->second;
  auto fieldIt = fieldMap.find(field);
  if (fieldIt == fieldMap.end()) return std::nullopt;

  return fieldIt->second.value;
}

// ENC-1486. See the header for why a parity test needs this and what a
// candidate-key comparison missed without it.
//
// Takes the SAME writer-queued yield the other readers take: this runs inside
// a test binary that also runs the ENC-1340 contention suite, and a reader
// that skips the stand-down is the reader that reintroduces the starvation
// that suite exists to bound.
std::vector<std::tuple<std::string, std::string, ArgType>>
AtomicStore::snapshot() const {
  for (int i = 0; i < kReaderYieldsWhenWriterQueued &&
                  _writersQueued.load(std::memory_order_acquire) != 0; ++i) {
    std::this_thread::yield();
  }

  std::vector<std::tuple<std::string, std::string, ArgType>> out;
  {
    std::shared_lock lock(_mutex);
    std::size_t n = 0;
    for (const auto& [streamKey, fieldMap] : _data) n += fieldMap.size();
    out.reserve(n);
    for (const auto& [streamKey, fieldMap] : _data) {
      for (const auto& [field, slot] : fieldMap) {
        out.emplace_back(streamKey, field, slot.value);
      }
    }
  }

  // Sorted by (streamKey, field) only — ArgType has no operator<, and sorting
  // by value would be meaningless anyway: a (key, field) pair is unique, so
  // the first two elements are already a total order.
  std::sort(out.begin(), out.end(), [](const auto& a, const auto& b) {
    if (std::get<0>(a) != std::get<0>(b)) return std::get<0>(a) < std::get<0>(b);
    return std::get<1>(a) < std::get<1>(b);
  });
  return out;
}

// ENC-1627. See the header: the pull-read set and its seal.
bool AtomicStore::declareRead(const std::string& streamKey, const std::string& field) {
  {
    std::lock_guard<std::mutex> lk(_readsMutex);
    auto it = _reads.find(streamKey);
    if (it != _reads.end() && it->second.contains(field)) return true;
    if (_readsSealed.load(std::memory_order_relaxed)) return false;  // refused
    _reads[streamKey].insert(field);
    _readGen.fetch_add(1, std::memory_order_acq_rel);   // ENC-1900: after the insert
  }
  // ENC-1920: a NEW read, outside the lock, before the declarer's first read.
  fireReadDeclared(streamKey, field);
  return true;
}

// ENC-1900. See the header.
bool AtomicStore::isKeyRead(const std::string& streamKey, const std::string& field) const {
  if (readsSealed()) {
    const auto* fields = sealedReadFieldsFor(streamKey);
    if (fields && fields->contains(field)) return true;
  } else {
    std::lock_guard<std::mutex> lk(_readsMutex);
    auto it = _reads.find(streamKey);
    if (it != _reads.end() && it->second.contains(field)) return true;
  }
  std::shared_lock lock(_mutex);
  auto lk = _lookbacks.find(streamKey);
  return lk != _lookbacks.end() && lk->second.contains(field);   // empty lists are erased
}

void AtomicStore::sealReads() {
  if (readsSealed()) return;
  std::lock_guard<std::mutex> lk(_readsMutex);
  // Release under the mutex: every insert made before this point
  // happens-before any reader that observes the flag with acquire.
  _readsSealed.store(true, std::memory_order_release);
}

const std::unordered_set<std::string>*
AtomicStore::sealedReadFieldsFor(const std::string& streamKey) const {
  if (!readsSealed()) return nullptr;
  auto it = _reads.find(streamKey);
  return it == _reads.end() ? nullptr : &it->second;
}

std::vector<std::pair<std::string, std::string>> AtomicStore::readKeys() const {
  std::vector<std::pair<std::string, std::string>> out;
  {
    std::lock_guard<std::mutex> lk(_readsMutex);
    for (const auto& [k, fields] : _reads)
      for (const auto& f : fields) out.emplace_back(k, f);
  }
  std::sort(out.begin(), out.end());
  return out;
}

} // namespace krn

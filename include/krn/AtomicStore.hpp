// include/krn/AtomicStore.hpp
#pragma once
#include "StreamValue.hpp"

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <variant>
#include <shared_mutex>
#include <algorithm>
#include <optional>
#include <mutex>
#include <set>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

namespace krn {

// ENC-1869: told of a timed write to a key it watches (`AtomicStore::
// watchVersions`). Called on the writer's thread AFTER the store's lock is
// released, once per write call (a batch is one call) per distinct watcher,
// so the watcher may read the store. Untimed writes are not reported.
class AsOfWatcher {
public:
  virtual ~AsOfWatcher() = default;
  virtual void onVersionWritten(std::int64_t eventTimeNs) = 0;
};

// ENC-1870: the default cap on the event-time versions one declared key keeps
// (see the ENC-1841 block below). A safety cap in the spirit of ENC-1851's
// `kMaxHistoryKeys`, sized in versions rather than buckets because versions
// grow with tick rate, which no build can see: 1,000 ticks a second under a
// one-minute lateness is 60,000. Reaching it is counted, not refused.
inline constexpr std::size_t kMaxAsOfVersions = 100'000;

// ENC-1871: THE READING CLOCK'S FLOOR. The oldest event time a bucketing clock
// may still sample a key as of: the start of the oldest bar it can still
// re-send under its declared lateness. It is the clock's to publish (only
// forward, on the clock's own thread) and the store's to read when it prunes,
// so a key's history is kept back from the clock that READS it, not from the
// key's own newest version: a key whose writes run ahead of the clock (another
// symbol's field, a quantity-only tick ahead of a late price) still holds the
// version every re-sendable bar needs. `kAsOfFloorUnset` (the clock has seen
// no data yet) keeps everything, up to the version cap.
inline constexpr std::int64_t kAsOfFloorUnset = std::numeric_limits<std::int64_t>::min();
struct AsOfFloor {
  std::atomic<std::int64_t> oldestNs{kAsOfFloorUnset};
  std::int64_t load() const noexcept { return oldestNs.load(std::memory_order_acquire); }
  // Monotone: a floor never moves back (an older bar is never re-sent again).
  void advanceTo(std::int64_t ns) noexcept {
    std::int64_t cur = oldestNs.load(std::memory_order_relaxed);
    while (ns > cur &&
           !oldestNs.compare_exchange_weak(cur, ns, std::memory_order_release,
                                           std::memory_order_relaxed)) {
    }
  }
};

// ENC-1871: how far back a declared key keeps its versions. The cutoff is
// the OLDEST of its live declarations': a clock's floor where the declarer
// named one, else (a declaration with no clock, e.g. a direct store user)
// the key's newest version minus the span. Everything at or after the cutoff
// is kept, plus the newest version before it (the value in force at it).
struct AsOfRetention {
  std::int64_t spanNs{-1};   // widest clock-less span; -1: none
  std::vector<std::shared_ptr<const AsOfFloor>> floors;   // distinct
  bool declared() const noexcept { return spanNs >= 0 || !floors.empty(); }
  // INT64_MIN keeps everything (an unset floor, or a span that overflows).
  std::int64_t cutoffNs(std::int64_t newestNs) const noexcept {
    std::int64_t cutoff = std::numeric_limits<std::int64_t>::max();
    if (spanNs >= 0) {
      std::int64_t c = 0;
      cutoff = __builtin_sub_overflow(newestNs, spanNs, &c)
                   ? std::numeric_limits<std::int64_t>::min() : c;
    }
    for (const auto& f : floors) cutoff = std::min(cutoff, f->load());
    return cutoff;
  }
  void merge(const AsOfRetention& o) {
    spanNs = std::max(spanNs, o.spanNs);
    for (const auto& f : o.floors)
      if (std::find(floors.begin(), floors.end(), f) == floors.end()) floors.push_back(f);
  }
};

class AtomicStore {
public:
  AtomicStore() = default;

  /// Configure cap enforcement. 0 means unlimited; defaults are unlimited.
  /// Apply once at boot from the engine Config; thread-safe but expected to
  /// be a single up-front call before any writes.
  void setCaps(std::size_t maxStreamKeys, std::size_t maxFieldsPerStreamKey);

  /// Write a single field. Silently dropped if a cap would be exceeded —
  /// only-on-new-key/new-field; existing entries are always updatable.
  void set(const std::string& streamKey, const std::string& field, ArgType value);

  /// Write multiple fields for a streamKey under a single lock acquisition.
  /// Same cap semantics as set(): drops only the entries that would push past
  /// a cap; existing entries always update.
  void setBatch(const std::string& streamKey,
                const std::vector<std::pair<std::string, ArgType>>& fields);

  std::optional<ArgType> get(const std::string& streamKey, const std::string& field) const;

  // ── ENC-1841: AS OF AN EVENT TIME (chart-fill SPEC D-g, history = live) ───
  //
  // A bar reads each field as of ITS OWN last event time (Nick, 2026-12-01),
  // so a live bar that took a straggler equals the bar an L1 fill — which
  // replays in event-time order — computes. A latest-ARRIVAL slot cannot answer
  // that: a straggler's field that newer ticks do not carry would be what the
  // open bar reads, and a re-fired closed bar would read fields written after
  // it.
  //
  // So a key that a clock reader DECLARED a lookback on (`declareLookback`;
  // `BucketTime` does it for its pull child, through `INode::
  // declareAsOfLookback`) keeps event-time-ordered VERSIONS, back as far as
  // the reading clock can still ask (ENC-1871, below), plus the newest version
  // older than that (the value in force at the cutoff). Among equal event times the later
  // arrival wins, which is the fill's tie-break too. Only `getAsOf` reads the
  // versions: `get` and `snapshot` still return the latest ARRIVAL for every
  // key, and `AtomicAccessor` asks for a time only when a bucketing clock
  // declared a lookback on it — so a tree with no bucketing clock reads
  // exactly what it read before, whatever its neighbours declared. The
  // retention costs tick rate x lookback versions per declared key; an
  // in-order write is an append and pruning pops from the front.
  //
  // ENC-1870: a declaration is REFERENCE-COUNTED and withdrawn when its
  // declarer is torn down (`withdrawLookback`; `AtomicAccessor::shutdown`).
  // The key keeps the widest LIVE declaration; once none remains it collapses
  // back to the single latest-arrival slot, so a subscription's request JSON
  // cannot leave history behind it. And the versions per key are CAPPED at
  // `maxAsOfVersions()` (default `kMaxAsOfVersions`), whatever the lookback:
  // past it the oldest version is dropped and counted
  // (`store.asof_versions_dropped`, warned once) — the ENC-1851 safety-cap
  // rule. Tick rate is data, not something a build can see, so the cap is
  // counted when reached rather than refused at build. A reader asking for a
  // time older than what the cap kept is answered unknown (ENC-1871, below).
  // An
  // UNTIMED write (`set` / `setBatch`, or a timed one with event time 0)
  // collapses a declared key to that one value, in force at every time (an
  // untimed stream). Builtin atomics are timed since ENC-1842 (`setDerivedAt`,
  // below), except those of an untimed tick; `IEventComputer` writes since
  // ENC-1843 (`ComputeContext::setAt` / `setVersions`), and a computer that
  // does not declare it is refused by the Dispatcher's lookback gate (below).
  //
  // ENC-1871: the retention is measured from the READING CLOCK (`AsOfFloor`,
  // passed by `BucketTime` through `AsOfDemand::floor`), not from the key's
  // newest version: a key whose writes run ahead of the clock that reads it
  // keeps every version a re-sendable bar may ask for. A declaration with no
  // floor keeps the old rule (the key's newest minus the lookback).
  //
  // REFUSE, NEVER APPROXIMATE (manager ruling on ENC-1871 / ENC-1870). When
  // the version a read needs is gone — dropped by the cap, by retention, or
  // never kept because the key held a value before it was declared (that
  // value becomes the base version at its own event time; older history was
  // never kept) — `getAsOf` answers EMPTY with `*keyExists` true ("unknown":
  // no provider fills it in), counted in `asOfUnknownReads()` / metric
  // `store.asof_unknown_reads` and warned once. It never answers with a
  // version newer than the time asked. A timed write older than everything
  // its key keeps is erased on insert; that too is counted
  // (`asOfLateWritesPruned()` / `store.asof_late_writes_pruned`, warned once).
  // Retention cannot be refused at build: how far a key's writes run ahead of
  // its reader, and the tick rate the cap counts, are data (ENC-1870).

  /// Timed write: `value` in force from `eventTimeNs`. Event time 0 means
  /// untimed (see `set`). Same cap semantics as `set`.
  void setAt(const std::string& streamKey, const std::string& field, ArgType value,
             std::int64_t eventTimeNs);

  /// `setBatch` with every field timed at `eventTimeNs` (0 = untimed).
  void setBatchAt(const std::string& streamKey,
                  const std::vector<std::pair<std::string, ArgType>>& fields,
                  std::int64_t eventTimeNs,
                  std::vector<std::shared_ptr<AsOfWatcher>>* deferred = nullptr);

  /// ENC-1842: with `deferred`, `setBatchAt` / `setDerivedAt` add the
  /// watchers they would tell (ENC-1869) to it, once each, instead of telling
  /// them; the caller tells them all once with `notifyWatchers`. The
  /// Dispatcher does that per tick, so one value is one notification however
  /// many keys it changed (raw and builtin alike), after all of them changed.
  static void notifyWatchers(const std::vector<std::shared_ptr<AsOfWatcher>>& ws,
                             std::int64_t eventTimeNs);

  /// The value in force at `eventTimeNs`: for a declared key, the newest
  /// version at or before it; for an undeclared key, or event time 0, `get`.
  /// Empty when the key is missing, or when a declared key had no version yet
  /// at that time
  /// — `*keyExists` (optional) tells the two apart, so a caller does not fall
  /// back to another source for a key that exists but had no value then.
  std::optional<ArgType> getAsOf(const std::string& streamKey, const std::string& field,
                                 std::int64_t eventTimeNs,
                                 bool* keyExists = nullptr) const;

  /// Keep versions of `(streamKey, field)` back to `floor` (ENC-1871: the
  /// reading clock's oldest re-sendable time) or, with no floor, back
  /// `lookbackNs` (>= 0) from its newest. The oldest cutoff of the live
  /// declarations wins. May precede the key's first write. A key that already
  /// holds a value keeps it as its base version. Every call is one reference;
  /// pair it with `withdrawLookback` (same arguments).
  /// Throws what a lookback gate throws (below), having declared nothing.
  void declareLookback(const std::string& streamKey, const std::string& field,
                       std::int64_t lookbackNs,
                       std::shared_ptr<const AsOfFloor> floor = nullptr);

  // ENC-1843: LOOKBACK GATES. A declared lookback means a clock re-reads bars
  // as of their event time; that is exact only if every writer of the store
  // writes by event time. The raw fields and builtins are (ENC-1841/1842); an
  // `IEventComputer` is only if it declares `FillDeclaration::asOfWrites`. The
  // Dispatcher that feeds this store knows its computers, so it installs a
  // gate that throws (refusing the declaration, and with it the tree's build)
  // while a computer that does not declare it is registered. Refused, never
  // approximated. A store with no Dispatcher has no computer and no gate.
  // Called outside the store's lock. Keyed by `owner`: adding again for the
  // same owner replaces it. Gates are never removed (the Dispatcher's goes
  // inert when it is destroyed).
  using LookbackGate =
      std::function<void(const std::string& streamKey, const std::string& field)>;
  void addLookbackGate(const void* owner, LookbackGate gate);

  // ENC-1920: READ-DECLARED HOOKS. Called, outside every store lock and on
  // the declaring thread, after `declareRead` adds a NEW key to the read set
  // and after every `declareLookback` — i.e. before the declaring reader's
  // first read. The Dispatcher feeding this store installs one that asks its
  // event computers to answer the key (`IEventComputer::onLateRead`). Keyed by
  // `owner` like the gates, never removed (the Dispatcher's goes inert when it
  // is destroyed). A hook must not throw; one that does is not caught here.
  using ReadDeclaredHook =
      std::function<void(const std::string& streamKey, const std::string& field)>;
  void addReadDeclaredHook(const void* owner, ReadDeclaredHook hook);

  /// ENC-1843: true while any lookback declaration is live (on any key).
  bool hasLookbacks() const;

  /// ENC-1870: drop ONE earlier `declareLookback(streamKey, field, lookbackNs,
  /// floor)`. The key keeps the declarations still live (pruned to them now);
  /// with none left it collapses to the single latest-arrival slot.
  /// Withdrawing a declaration that was never made is a no-op.
  void withdrawLookback(const std::string& streamKey, const std::string& field,
                        std::int64_t lookbackNs,
                        const std::shared_ptr<const AsOfFloor>& floor = nullptr);

  /// ENC-1871: the key's retention (not declared: `!declared()`).
  AsOfRetention retention(const std::string& streamKey, const std::string& field) const;

  /// ENC-1871: as-of reads answered unknown because the version they needed
  /// was not kept, and timed writes erased on insert for being older than
  /// everything their key keeps (diagnostics; both also metrics).
  std::uint64_t asOfUnknownReads() const noexcept {
    return _asOfUnknownReads.load(std::memory_order_relaxed);
  }
  std::uint64_t asOfLateWritesPruned() const noexcept {
    return _asOfLateWritesPruned.load(std::memory_order_relaxed);
  }

  /// ENC-1870: the most versions one declared key keeps (>= 2: a version
  /// and the base in force before it). Configure up front, like `setCaps`.
  void setMaxAsOfVersions(std::size_t maxVersions);
  std::size_t maxAsOfVersions() const;
  /// Versions dropped by the cap since construction (a diagnostic).
  std::uint64_t asOfVersionsDropped() const noexcept {
    return _asOfVersionsDropped.load(std::memory_order_relaxed);
  }

  // ENC-1869: a clock that samples `(streamKey, field)` as of a time must hear
  // about a write to it that it never sees as a clock value — a quote-only
  // straggler under a trade clock, or another symbol's key. `watcher` is told
  // the event time of every later timed write to the key (held weakly; a
  // dead watcher is dropped). Registering the same watcher twice is a no-op.
  // Like a declaration, a watch is never withdrawn while the watcher lives.
  void watchVersions(const std::string& streamKey, const std::string& field,
                     const std::shared_ptr<AsOfWatcher>& watcher);

  /// The end of the as-of range a timed write at `sinceNs` changed: the time
  /// of the key's next version after it, or INT64_MAX when none. `sinceNs`
  /// itself when the key holds no version at exactly `sinceNs` (nothing at
  /// that time changed it). INT64_MAX for an undeclared or missing key
  /// (unknown, so conservative). A bucketing clock re-fires only the bars
  /// whose last event falls in [sinceNs, end).
  std::int64_t asOfChangedUntil(const std::string& streamKey, const std::string& field,
                                std::int64_t sinceNs) const;

  // ── ENC-1842: DERIVED KEYS (builtin atomics) ──────────────────────────────
  //
  // A builtin's value as of time T is a function of the field's history at or
  // before T, so a straggler at `t` changes its value as of EVERY later time,
  // not just up to the next version as a raw field's does. The Dispatcher
  // recomputes those versions and writes them here in one call.

  /// Write a derived key's versions: `versions` (ascending, non-empty, every
  /// time non-zero) each REPLACE whatever version the key held at exactly that
  /// time; an empty value removes it (the builtin had no answer then, so the
  /// one before it is in force, as in the fill). The last value is what `get`
  /// returns. An undeclared key keeps one slot (the last value). Marks the
  /// key derived for `asOfChangedUntil`. Same cap semantics as `set`.
  /// Watchers (ENC-1869) are told `changedAtNs`, the time of the change (0:
  /// the first version's time), which may be older than the first version
  /// when the change lies below the lookback; see `deferred` above.
  void setDerivedAt(const std::string& streamKey, const std::string& field,
                    const std::vector<std::pair<std::int64_t, std::optional<ArgType>>>& versions,
                    std::int64_t changedAtNs = 0,
                    std::vector<std::shared_ptr<AsOfWatcher>>* deferred = nullptr);

  /// Every key of `streamKey` that holds a declared lookback, with its
  /// retention (ENC-1871). Small; the Dispatcher reads it only when
  /// `lookbackGeneration` moved (a floor is read through, live).
  std::vector<std::pair<std::string, AsOfRetention>> declaredLookbacks(
      const std::string& streamKey) const;

  /// Bumped whenever a lookback is declared or withdrawn (ENC-1870).
  std::uint64_t lookbackGeneration() const noexcept {
    return _lookbackGen.load(std::memory_order_acquire);
  }

  /// Diagnostics for tests: the declared lookback (-1 when none) and how many
  /// versions a key holds (1 for an undeclared key that has a value).
  std::int64_t lookbackNs(const std::string& streamKey, const std::string& field) const;
  std::size_t versionCount(const std::string& streamKey, const std::string& field) const;

  /// ENC-1486 — DIAGNOSTIC FULL ENUMERATION of everything the store holds, as
  /// `(streamKey, field, value)` triples sorted by key then field.
  ///
  /// Read it as an observability accessor, exactly like
  /// `Dispatcher::listenersFor` / `subscriptionCount()`: nothing in `src/`
  /// calls it, it is NOT a synchronisation point, and the returned vector is a
  /// snapshot that may be stale the instant it returns. Do not build routing
  /// or caching on it.
  ///
  /// WHY IT EXISTS. ENC-1486's parity test has to assert that
  /// `Dispatcher::onRecord` and `Dispatcher::onTick` leave IDENTICAL store
  /// contents. With no enumeration accessor the only available comparison was
  /// over a candidate key list the test derived from `FunctionMap`,
  /// `computeAllAtomicValues` and the record→field mapping — and an
  /// adversarial probe showed exactly what that misses: a one-line
  /// `_store->set(symbol, "zzGhost", 1.0)` on the record path only was
  /// INVISIBLE to the comparison, because `zzGhost` was not a name the test
  /// knew to ask for. A parity assertion that can only see keys it already
  /// guessed is not a parity assertion. This makes the comparison total.
  ///
  /// Deliberately sorted and deliberately by value: `_data` is an
  /// `unordered_map`, so iteration order is an implementation detail and two
  /// stores holding the same contents must compare equal regardless of
  /// insertion history.
  std::vector<std::tuple<std::string, std::string, ArgType>> snapshot() const;

  // ── ENC-1627: THE PULL-READ SET (B2 step 5, store-write elision) ──────────
  //
  // Design: specs/2026-10-14-krn-data-layer/SPEC.md D3. The setting that uses
  // it is `util::Config::storeWriteElision`; read that first.
  //
  // Which `(streamKey, field)` keys something reads back out of this store.
  // `AtomicAccessor` declares its key in its constructor, so every pull node
  // is in the set from the moment it is built, whichever builder built it.
  // A Dispatcher with `storeWriteElision` on writes raw fields and builtin
  // atomics only to declared keys. With the setting off nothing consults the
  // set: it is recorded and exposed, and changes no write.
  //
  // WHY IT LIVES ON THE STORE AND NOT ON THE DISPATCHER. An `AtomicAccessor`
  // holds a store pointer, not a Dispatcher, and can be built with no
  // Dispatcher in its `tree::Deps` at all. Keeping the set beside the data it
  // describes means no pull node can read this store without being in it.
  //
  // THE SET ONLY GROWS. Tearing a request down does not undeclare its key.
  // Undeclaring would stop the key being written while its last value stayed
  // in the store, so a later pull read on it would sample a stale value — the
  // one failure elision must never cause. Keeping it costs that key's write
  // per tick, which is exactly what the setting-off engine pays for it.
  //
  // THE SEAL. `sealReads()` closes the set; the eliding Dispatcher calls it at
  // the start of its first tick, before it writes anything. After the seal a
  // key already in the set is still accepted (it has been written on every
  // tick since the seal, so it is current), and a NEW key is refused:
  // `declareRead` returns false and `AtomicAccessor`'s constructor throws, so
  // the build fails rather than producing a pull node that would read a
  // missing value it would have had with elision off. Refusal was chosen over
  // backfill because backfill cannot be exact: an elided raw field's value was
  // never kept anywhere, and a flat-namespace builtin key's value depends on
  // which field last wrote it. A sealed set is also immutable, which is what
  // lets the per-tick lookups below run without a lock.
  //
  // ANYTHING ELSE THAT READS THIS STORE — an `IEventComputer` reading
  // `ctx.store`, a provider, an embedder calling `get` — and wants a raw field
  // or builtin under elision must call `declareRead` before the first tick.
  // Keys an `IEventComputer` writes itself are never elided.

  /// Declare that something reads `(streamKey, field)`. Returns true when the
  /// key is (now) in the set; false only when the set is sealed and the key
  /// is new, i.e. refused.
  bool declareRead(const std::string& streamKey, const std::string& field);

  /// Close the read set. Idempotent and thread-safe.
  void sealReads();

  bool readsSealed() const noexcept { return _readsSealed.load(std::memory_order_acquire); }

  /// The declared fields of `streamKey`, or null when it has none. ONLY valid
  /// once `readsSealed()` is true: the set is immutable from then on, so the
  /// pointer is stable for the life of the store and is read without a lock.
  /// Returns null when the set is not sealed.
  const std::unordered_set<std::string>* sealedReadFieldsFor(const std::string& streamKey) const;

  /// Diagnostic: the declared keys, sorted. A snapshot, like `snapshot()`.
  std::vector<std::pair<std::string, std::string>> readKeys() const;

  // ── ENC-1900: READ INTEREST (chart-fill SPEC D-y) ─────────────────────────
  //
  // The store's half of "is this key read?": a declared pull read
  // (`declareRead`) or a live lookback (`declareLookback`). The Dispatcher
  // adds its Listeners; `engine::ComputeContext::isRead` /
  // `readInterestGeneration` combine the two and are what a computer calls.

  /// True when `(streamKey, field)` has a declared pull read or a live
  /// lookback declaration. Two hash lookups, no copy: lock-free on the read
  /// set once sealed, else under its mutex; the lookback lookup under a
  /// shared lock.
  bool isKeyRead(const std::string& streamKey, const std::string& field) const;

  /// Moves whenever `isKeyRead` may have changed for some key: a NEW pull read
  /// is declared (a repeat of a declared key, or a refused one, changes
  /// nothing and does not move it), or a lookback is declared or withdrawn.
  /// Never moves on a write. Lock-free. It is bumped AFTER the change is
  /// visible, so a reader that loads it first and then asks `isKeyRead` either
  /// sees the change or sees the generation move on its next load.
  std::uint64_t readInterestGeneration() const noexcept {
    return _readGen.load(std::memory_order_acquire) +
           _lookbackGen.load(std::memory_order_acquire);
  }

private:
  // ENC-1841. `value` is what `get` returns: the latest arrival for an
  // undeclared or declared key alike: the latest ARRIVAL. `versions` is
  // empty unless the key is declared (`lookbackNs >= 0`); then it is sorted
  // by event time, `kUntimed` marking an untimed write. `pruned`: some
  // version older than the lookback was dropped since the last untimed write.
  struct Slot {
    ArgType      value;
    // -1: undeclared. Else the widest declared lookback (a diagnostic and the
    // "declared" marker); what is kept is `retention` (ENC-1871).
    std::int64_t lookbackNs{-1};
    AsOfRetention retention;
    bool         pruned{false};
    // The event time of `value` (0: untimed), kept for every key so that a
    // later declaration turns the value it finds into a timed base version.
    std::int64_t valueEventNs{0};
    // ENC-1842: written by `setDerivedAt` — a version at `t` changed every
    // later one too, so `asOfChangedUntil` answers "forever" for it.
    bool         derived{false};
    std::deque<std::pair<std::int64_t, ArgType>> versions;
    // ENC-1882: derived only — sorted times a recompute left with NO value
    // (every write there threw; the version before it is in force). Read by
    // `asOfChangedUntil` alone, so a change that emptied a time still
    // re-samples the bars after it. Trimmed with `versions`.
    std::vector<std::int64_t> noValueAt;
  };
  using FieldMap = std::unordered_map<std::string, Slot>;

  // Under `_mutex` (unique). Return null when a cap refuses a new key.
  Slot* slotForWrite(const std::string& streamKey, const std::string& field);
  Slot* slotForWrite(FieldMap& fm, const std::string& streamKey, const std::string& field);
  // Returns how many versions the cap dropped (ENC-1870). Sets
  // `*lateWritePruned` when the write itself was erased on insert (ENC-1871).
  std::size_t write(Slot& s, ArgType value, std::int64_t eventTimeNs,
                    bool* lateWritePruned);
  // Trim `s.versions` to its retention and the cap; returns the cap's drops.
  std::size_t prune(Slot& s);
  void pruneRetention(Slot& s);
  std::size_t pruneCap(Slot& s);
  // ENC-1882: trim `noValueAt` to the kept versions and the cap.
  void trimNoValue(Slot& s) const;
  // Outside `_mutex`: count and warn once.
  void countCapDrops(std::size_t n, const std::string& streamKey, const std::string& field);
  void countLateWritePruned(const std::string& streamKey, const std::string& field);
  void countUnknownRead(const std::string& streamKey, const std::string& field,
                        std::int64_t eventTimeNs) const;
  // ENC-1871: one live declaration (`declareLookback`'s arguments).
  struct Decl {
    std::int64_t lookbackNs;
    std::shared_ptr<const AsOfFloor> floor;
  };
  // Under `_mutex`: what `decls` keep, and the widest lookback (-1: none).
  static AsOfRetention retentionOf(const std::vector<Decl>& decls);
  static std::int64_t widestOf(const std::vector<Decl>& decls);
  // ENC-1869: under `_mutex`; appends the live watchers of `(streamKey,
  // field)` to `out`, skipping ones already in it.
  void collectWatchers(const std::string& streamKey, const std::string& field,
                       std::vector<std::shared_ptr<AsOfWatcher>>& out);
  static void notify(const std::vector<std::shared_ptr<AsOfWatcher>>& ws,
                     std::int64_t eventTimeNs);

  mutable std::shared_mutex _mutex;
  // ENC-1340: writer-starvation guard. `std::shared_mutex` on libstdc++ is a
  // `pthread_rwlock_t` with DEFAULT attributes — PTHREAD_RWLOCK_PREFER_READER_NP
  // — so an arriving reader may join a live shared acquisition even while a
  // writer is already blocked. A reader population that never lets the shared
  // count reach zero starves that writer for as long as it keeps reading, with
  // no bound. Writers publish here before they block and an arriving reader
  // stands down (bounded) while it is non-zero, so the count can drain. Read
  // the full argument, and why this is a HINT rather than a fair lock, in
  // src/core/AtomicStore.cpp.
  std::atomic<unsigned> _writersQueued{0};
  std::unordered_map<std::string, FieldMap> _data;
  std::size_t _maxStreamKeys{0};         // 0 = unlimited
  std::size_t _maxFieldsPerStreamKey{0}; // 0 = unlimited
  // ENC-1841: declared lookbacks, including for keys not written yet. Under
  // `_mutex`. ENC-1870: one entry per live declaration; ENC-1871: each with
  // its clock's floor. An empty list is erased.
  std::unordered_map<std::string,
      std::unordered_map<std::string, std::vector<Decl>>> _lookbacks;
  std::size_t _maxAsOfVersions{kMaxAsOfVersions};   // ENC-1870, under `_mutex`
  std::atomic<std::uint64_t> _asOfVersionsDropped{0};
  std::atomic<bool> _warnedAsOfCap{false};
  // ENC-1871. Mutable: a const read counts its own unknown answer.
  mutable std::atomic<std::uint64_t> _asOfUnknownReads{0};
  mutable std::atomic<bool> _warnedUnknownRead{false};
  std::atomic<std::uint64_t> _asOfLateWritesPruned{0};
  std::atomic<bool> _warnedLateWritePruned{false};
  std::atomic<std::uint64_t> _lookbackGen{0};   // ENC-1842: bumped on (un)declare
  // ENC-1869: watchers per key. Under `_mutex`. Empty in a tree with no
  // bucketing clock, so the write path pays one `empty()` check.
  std::unordered_map<std::string,
      std::unordered_map<std::string, std::vector<std::weak_ptr<AsOfWatcher>>>> _watchers;

  // ENC-1843: lookback gates by owner. Under `_gatesMutex`.
  std::mutex _gatesMutex;
  std::vector<std::pair<const void*, LookbackGate>> _gates;
  // ENC-1920: read-declared hooks by owner. Under `_gatesMutex`.
  std::vector<std::pair<const void*, ReadDeclaredHook>> _readHooks;
  void fireReadDeclared(const std::string& streamKey, const std::string& field);

  // ENC-1627. Guarded by `_readsMutex` until `_readsSealed`; immutable after.
  mutable std::mutex _readsMutex;
  std::atomic<bool>  _readsSealed{false};
  std::unordered_map<std::string, std::unordered_set<std::string>> _reads;
  std::atomic<std::uint64_t> _readGen{0};   // ENC-1900: bumped on a new pull read
};

} // namespace krn

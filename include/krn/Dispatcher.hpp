#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "krn/AtomicStore.hpp"

#include <unordered_set>
#include "krn/FunctionMap.hpp"
#include "krn/Event.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/StreamValue.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

namespace krn {

// ENC-1486. The record ingress path's symbol resolver, forward-declared:
// `Dispatcher` only names it. `SymbolId` restates SymbolTable.hpp's alias (a
// redeclaration of the same alias is legal). Since ENC-1557 the engine names
// no record type at all: `onRecord` takes a `FieldSource`.
namespace data {
class SymbolTable;
using SymbolId = std::uint32_t;
}  // namespace data

/**
 * Dispatcher routes incoming events to subscribed listeners and maintains
 * per-field raw-value history so FunctionMap builtins (mean, sum, stddev, …)
 * can be recomputed on each update.
 *
 * Domain-specific computations live in IEventComputer implementations sourced
 * from EventComputerRegistry. The dispatcher caches per-type computer
 * instances lazily on first event of each type, so late-registered factories
 * are picked up automatically. Computers may call notifyListeners() to
 * deliver values to subscribers.
 */
class Dispatcher {
public:
  Dispatcher(krn::rt::ThreadPool* threadPool, AtomicStore* store,
                   const util::Config& cfg = util::Config{});

  // Append an event computer after construction. Primarily used by tests and
  // code paths that want a computer without going through
  // EventComputerRegistry. Connectors should prefer the registry path so the
  // dispatcher's per-type cache picks them up automatically.
  //
  // ENC-1843: `asOfWrites` is this computer's `FillDeclaration::asOfWrites`
  // (it writes only through `ComputeContext::setAt` / `setVersions`). A
  // computer added without it makes this Dispatcher refuse every as-of
  // lookback (see `refuseNotAsOfComputers`); added while a lookback is
  // live, it is refused itself (throws std::logic_error).
  void addComputer(std::unique_ptr<engine::IEventComputer> computer,
                   bool asOfWrites = false);

  // ENC-1843 (chart-fill SPEC M6, D-g history = live). A clock that re-reads
  // bars as of their event time (`BucketTime` over a pull child) declares a
  // lookback on each key it reads. That is exact only while every computer
  // that can write the store writes by event time. So this Dispatcher installs
  // this as its store's lookback gate (`AtomicStore::addLookbackGate`): it
  // throws, refusing the declaration and with it the tree's build, while any
  // computer it can run — every factory in `EventComputerRegistry` (a computer
  // may write any field of any stream, as the fill walk also assumes) and
  // every `addComputer` one — does not declare `asOfWrites`. Undeclared counts
  // as not. The message names each culprit. Refused, never approximated.
  // The other direction is refused too: while a lookback is live, a computer
  // that does not declare it is not instantiated for a newly seen event type
  // (a factory registered after the build; logged at Error) and is refused
  // by `addComputer`. A `GroupSplit` under the clock builds its per-key
  // children later, so there the refusal is per key at run time (logged; the
  // key binds nothing), not at build.
  void refuseNotAsOfComputers(const std::string& streamKey,
                              const std::string& field) const;

  void registerListener(const std::string& symbol,
                        const std::string& field,
                        std::shared_ptr<INode> listener);

  void unregisterListener(const std::string& symbol,
                          const std::string& field,
                          std::shared_ptr<INode> listener);

  // ENC-1338 — DIAGNOSTIC SNAPSHOT of the nodes currently registered on
  // (symbol, field). Empty when nothing is registered there.
  //
  // Snapshot semantics, exactly like `notifyListeners`: the listener lock is
  // held only while copying the `shared_ptr`s out, and the returned vector is
  // a copy. It is NOT a synchronisation point and a registration may land or
  // be torn down the instant it returns — do not build routing on it.
  //
  // It exists so the strand a DAG is really running on can be observed from
  // OUTSIDE the DAG. `ClientSession::handleSubscribe` mints the request's
  // strand and hands it to `buildForRequest`, which hands it to every
  // `Listener` it builds and registers here; reading it back off a registered
  // `Listener` is the only route from a live WebSocket subscription to the
  // executor it was actually given. Used by
  // `tests/ws/SubscriptionStrandMintTest.cpp`.
  std::vector<std::shared_ptr<INode>> listenersFor(const std::string& symbol,
                                                   const std::string& field) const;

  // ENC-1900 (chart-fill SPEC D-y): the Listener half of "is this key read?".
  // `engine::ComputeContext::isRead` / `readInterestGeneration` combine it
  // with the store's half and are what a computer calls.
  //
  // `hasListener`: a Listener is registered on (symbol, field). One shared
  // lock and two lookups in the published snapshot; nothing is copied.
  bool hasListener(const std::string& symbol, const std::string& field) const;

  // Moves on every registerListener and on every unregisterListener that
  // removed one (one that finds nothing changes nothing and does not move
  // it). Never moves on a tick. Lock-free; bumped after the change is
  // published, under the same lock `hasListener` takes.
  std::uint64_t listenerGeneration() const noexcept {
    return _listenerGen.load(std::memory_order_acquire);
  }

  // ENC-1291. How many subscriptions are live RIGHT NOW, across every
  // (symbol, field).
  //
  // This exists because SPEC specs/2026-09-20-krn-join-correctness section 1.5
  // — a rejected build stranding every `Listener` it had already registered,
  // an unbounded client-reachable leak — had no direct observation point. The
  // only way to see it was to tick and watch for a value arriving at a
  // terminal, which is blind whenever the stranded Listener's downstream is
  // already dead (its downstream is a weak_ptr, so a Listener whose downstream
  // died is still SUBSCRIBED and still costs `onTick` work, while delivering
  // nothing anyone can observe). That is exactly the shape a rejected fan-in
  // build leaves behind, and it is why `ArityMismatchIsRefusedBeforeAnything
  // Subscribes` was green against a builder that validated far too late.
  //
  // Read it as an observability accessor, not as engine state: nothing in
  // src/ calls it.
  std::size_t subscriptionCount() const;

  /// ENC-1842 diagnostic for tests: how many entries the (symbol, field)
  /// history holds (0 when none). A snapshot, like `subscriptionCount`.
  std::size_t historyLength(const std::string& symbol, const std::string& field) const;

  // ENC-1625. `util::Config::inlineDagDrive` as this Dispatcher was built with
  // it. Read by the strand mint sites (`tree::buildForRequest`,
  // `ClientSession::handleSubscribe`) to pick the DAG's executor; nothing on
  // the delivery path reads it.
  bool inlineDagDrive() const noexcept { return _cfg.inlineDagDrive; }

  // ENC-1627. `util::Config::storeWriteElision` as this Dispatcher was built
  // with it. When true, `ingest` seals the store's pull-read set on its first
  // tick and writes raw fields and builtin atomics only to declared keys
  // (`AtomicStore::declareRead`).
  bool storeWriteElision() const noexcept { return _cfg.storeWriteElision; }

  // Generic event ingress. Invokes every registered computer, then fans the
  // raw payload fields out to direct-field subscribers.
  //
  // CONCURRENCY CONTRACT (ENC-791/M11): onTick() may be called from multiple
  // ingress threads concurrently. The per-type computer cache is filled under a
  // lock, but IEventComputer::compute() runs OUTSIDE that lock, so the same
  // cached computer instance can have compute() entered concurrently for the
  // same event type. IEventComputer implementations (supplied by connectors)
  // MUST therefore make compute() safe to call concurrently — either stateless
  // or internally synchronised. The Dispatcher adds no further serialisation.
  //
  // ORDERED DELIVERY REQUIRES SINGLE-THREADED INGRESS PER SYMBOL (ENC-1005,
  // SPEC specs/2026-09-20-krn-join-correctness D3). Read this as a PRECONDITION
  // of D3, not as a property of it.
  //
  // The per-request strand serialises everything DOWNSTREAM of a Listener, and
  // this method's fan-out is upstream of one. Within ONE onTick call the order
  // is deterministic — `_listeners`' inner container is a `std::map<field,...>`,
  // so `ask` precedes `bid` — and `deliver()` preserves it by calling a
  // strand-bearing Listener inline. Two CONCURRENT onTick calls interleave
  // their inline posts, and the strand then faithfully preserves an order that
  // was already scrambled here. Measured on a corpus-86 DAG: 0 of 2000 tuples
  // wrong with one ingress thread, 1596 of 2000 wrong with two (1444 of them
  // `ask` paired with `ask` — SPEC section 1.1 defect 4, back in full).
  //
  // It is not reachable in the shipped server: `src/main.cpp` runs `ioc.run()`
  // on exactly one thread and every ingress source hangs off that one
  // io_context. It is one `for (...) threads.emplace_back([&]{ioc.run();})`
  // away, and that is a change nobody would expect to break join correctness —
  // which is why it is written here, on the contract that permits it, rather
  // than left to be rediscovered. Making D3 hold under concurrent ingress needs
  // a decision ENC-1005 did not have the remit to take: either serialise
  // ingress per symbol, which the paragraph above explicitly refuses, or carry
  // a sequence number on the value — the provenance-token design SPEC D2
  // rejected. Raised on ENC-1005 for the SPEC to rule on.
  void onTick(const Event& tick);

  // ENC-1486 — RECORD INGRESS. The same ingress, with the JSON DOM removed.
  //
  // Design: specs/2026-10-14-krn-data-layer/SPEC.md D1, D3, D13;
  //         krn-data's docs/data-layer.md §C2, §C6, §6.
  //
  // WHY A SECOND ENTRY POINT. `onTick`'s unit of work is a
  // `shared_ptr<rapidjson::Document>`: it walks `MemberBegin()..MemberEnd()`
  // constructing a `std::string` per member per tick for the raw-admission
  // ledger, and every `IEventComputer` then probes it by name. For a chart
  // tick that is irrelevant. At MBO rates — tens of millions of records per
  // symbol-day — it is the dominant cost, not the math
  // (krn-data's docs/data-layer.md §C6). A record arrives with its fields already
  // resolved, so this path constructs no DOM and no per-field string.
  //
  // THE ENGINE NAMES NO RECORD TYPE (ENC-1557, purity SPEC D4). The caller
  // hands over the record's interned `symbolId` and an `engine::FieldSource`
  // over its fields — for a `krn::data::TickRecord` that is krn_data's
  // `RecordFieldSource` (krn-data's data/include/krn/data/RecordFieldSource.hpp).
  // Resolving the id, and refusing an unresolvable one, stays here.
  //
  // THE JSON PATH IS UNCHANGED AND STAYS. Ingress sources that deliver a JSON
  // DOM keep using `onTick`. Two ingress shapes is a
  // cost; folding them is a bigger one (krn-data's docs/data-layer.md §C2).
  //
  // A GRAPH CANNOT TELL WHICH ENTRY POINT FED IT, and that is structural
  // rather than asserted: both entry points are three-line adapters over one
  // private `ingest()` taking a `const engine::FieldSource&`, so the
  // raw-admission ledger, the history buffers, `computeAndStoreAtomics`, the
  // `AtomicStore` keys, the computer sets and `deliver()`'s ordering are one
  // implementation reached two ways (SPEC D1). Pinned by
  // krn-data's data/tests/RecordIngressParityTest.cpp, which drives one logical tick
  // down both paths and compares deliveries IN ORDER and store contents.
  //
  // THE SYMBOL IS STILL HEAP-COPIED HERE, deliberately. `StreamValue` carries
  // `std::string symbol`, so this method resolves `header.symbolId` back to a
  // ticker through `setSymbolTable()`'s table — one `std::string` per record,
  // plus `StreamValue`'s own copy per delivered value. ENC-1481's interning
  // removed the copy on the INGRESS side only. Removing it from the value path
  // is step 4 of ENC-1487's five-step benchmark ("interned symbols") and must
  // stay separately measurable, so it is NOT done here: doing it now would
  // merge two data points and misattribute B2.
  //
  // EVENT TIME IS AN ARGUMENT, NOT A FIELD (ENC-1760, chart-fill SPEC D-f).
  // `header.tsEventNs` is still not exposed as a field (krn-data's
  // data/include/krn/data/RecordFieldSource.hpp has the mapping and why); the
  // caller hands it to the typed overload below as `eventTimeNs`, and it is
  // stamped on every value the record produces — exactly as `Event::eventTimeNs`
  // is on the JSON path, so a graph still cannot tell which entry point fed it.
  // This two-argument form supplies none (0).
  //
  // PRECONDITIONS. `setSymbolTable()` must have been called with a table that
  // knows `symbolId`; otherwise this is a no-op (there is no stream
  // key to route on, and routing under "" would be wrong rather than
  // degraded). Single-threaded ingress is a precondition here for exactly the
  // reason it is on `onTick` — see that method's ORDERED DELIVERY note.
  //
  // This two-argument form routes to `recordEventType()` ("tick"), the record
  // twin of `Event::type`'s default. A record of any other type uses the
  // overload below.
  void onRecord(data::SymbolId symbolId, const engine::FieldSource& fields);

  // ENC-1760. The untyped form WITH an event time — a `TickRecord`'s
  // `header.tsEventNs` — so a caller need not spell `recordEventType()` to
  // date its values. Same as `onRecord(id, recordEventType(), fields, t)`.
  void onRecord(data::SymbolId symbolId, const engine::FieldSource& fields,
                std::int64_t eventTimeNs);

  // ENC-1605. The same path for a record of an explicit event type: it reaches
  // exactly the computers an `Event` with `type == eventType` reaches, through
  // the same `ingest` body, so a connector with its own record type (one whose
  // computer is registered under its own name) needs no engine change. The
  // engine attaches no meaning to the string; it only selects computer sets.
  // Refusals and preconditions are those of the two-argument form.
  //
  // ENC-1760: `eventTimeNs` is the record's own timestamp (epoch ns, e.g. a
  // `TickRecord`'s `header.tsEventNs`), stamped on every value it produces.
  // 0 = none, which is what the defaulted argument keeps for existing callers.
  void onRecord(data::SymbolId symbolId,
                const std::string& eventType,
                const engine::FieldSource& fields,
                std::int64_t eventTimeNs = 0);

  // ENC-1486. Installs the `symbolId` -> ticker resolver the record path needs.
  // Non-owning; the table must outlive every `onRecord` call. Set once at
  // wiring time, before ingress starts — the pointer is atomic so that a later
  // install is not a data race, but the table itself is only read here.
  void setSymbolTable(const data::SymbolTable* symbols);

  // ENC-1486. The event type the two-argument `onRecord` routes to, i.e. which
  // `IEventComputer`s see a record that names no type. It is the default of
  // `Event::type` ("tick"), so an untyped record reaches exactly the computers
  // an untyped `Event{sym, payload}` reaches. Not a knob: changing it would
  // split the two defaults apart. A record of another type does not change
  // this; it carries its own type through the three-argument `onRecord`
  // (ENC-1605), exactly as an `Event` carries `type`. Exposed so the parity
  // test asserts the two defaults agree instead of restating the literal.
  static const std::string& recordEventType();

  // Public hook that IEventComputer implementations call to deliver a computed
  // value to listeners subscribed on (symbol, field). Snapshot semantics — the
  // listener lock is held only while taking the symbol's copy-on-write
  // snapshot (one shared_ptr; ENC-1634), never while delivering.
  //
  // ENC-1760 — EVENT TIME. Called synchronously from inside
  // `IEventComputer::compute()` (i.e. during this Dispatcher's own ingest, on
  // the ingress thread), the value carries the event time of the tick being
  // computed, so a computer needs no change to date what it derives. Called
  // from anywhere else it carries 0 ("no event time"); a caller that knows the
  // time — a computer delivering after `compute()` returned, from
  // `ComputeContext::eventTimeNs` — uses the overload below.
  //
  // ENC-1931 — A PUSH FROM INSIDE THE COMPUTER LOOPS IS DELIVERED AFTER THEM.
  // Inside this Dispatcher's ingest the value is dated, warmed and given its
  // listener snapshot at the call, and delivered once every computer of the
  // tick has run (after the late reads declared there are answered, before
  // the raw fan-out), in call order. A reader the delivery builds (a split
  // child, pool-less) therefore declares its read outside every compute and
  // is answered by `IEventComputer::onLateRead` before its first read,
  // whether or not another request reads the key; and a Listener it builds is
  // reached from the next tick's pushes on, the raw fan-out's rule. A node
  // that pulls a key on receiving the push reads every computer's write of
  // the tick, not only the writes of the computers that ran before the
  // pusher. If a computer throws, the pushes already made are still delivered
  // before the exception propagates. Anywhere else the call delivers at once
  // (and a reader it builds is answered synchronously inside it — see
  // `IEventComputer::onLateRead`).
  void notifyListeners(const std::string& symbol,
                       const std::string& field,
                       double value);
  void notifyListeners(const std::string& symbol,
                       const std::string& field,
                       double value,
                       std::int64_t eventTimeNs);

  // ENC-1839 (chart-fill D-p, M4): whether the store value of
  // (symbol, field) as of eventTimeNs is warm, for a pulled read. A key no
  // event computer has written is a raw field: warm. A key a computer wrote is
  // warm from the first write that computer made with its own declared
  // warm-up met (its count of records of its event type for this stream
  // before the write, and its span of event time), and cold again from any
  // later write by a computer that was not. ENC-1904: a computer that declares
  // its outputs per field (`FillDeclaration::outputsDeclared`) is judged, for
  // a listed field, by that field's own warm-up, and an unlisted field is
  // never warm. A stream or key past the tracking
  // bounds (maxSymbols, maxFieldsPerSymbol) answers cold.
  bool derivedWarmAt(const std::string& symbol, const std::string& field,
                     std::int64_t eventTimeNs) const;

  // ENC-1839: told by ComputeContext of each store write a computer makes
  // during this Dispatcher's ingest, with the writing computer's warmth.
  void noteComputerWrite(const std::string& symbol, const std::string& field,
                         std::int64_t eventTimeNs);

private:
  // ENC-1486. THE ingress body — the whole of what used to be the tail of
  // `onTick`, with every JSON read replaced by a `FieldSource` call. Both
  // `onTick` and `onRecord` are adapters over this and add nothing of their
  // own, which is what makes "a graph cannot tell which entry point fed it" a
  // structural property instead of a hope (SPEC
  // specs/2026-10-14-krn-data-layer/SPEC.md D1).
  //
  // `eventType` selects the computer sets, exactly as `Event::type` did.
  //
  // `eventTimeNs` (ENC-1760) is stamped on every value this tick delivers —
  // raw, builtin-derived and computer-notified — and handed to the computers
  // through `ComputeContext`.
  void ingest(const std::string& symbol,
              const std::string& eventType,
              const engine::FieldSource& fields,
              std::int64_t eventTimeNs);

  // ENC-1005 / SPEC D3. The single routing decision for every value this
  // Dispatcher hands to a subscriber: pool post (the default, unchanged) or an
  // inline call for a node that re-posts onto its own serializing executor.
  // Defined in Dispatcher.cpp with the full rationale.
  void deliver(const std::shared_ptr<INode>& node, const StreamValue& out);

  // Recompute FunctionMap builtins over `history` and publish them.
  //
  // ATOMIC-KEY CONTRACT (ENC-792/M9, amended by ENC-1008).
  //
  // The stored key shape is a CLIENT-VISIBLE string, not an internal detail:
  // `field` in a WS subscribe request is read straight out of the request JSON
  // by TreeBuilder for both `Listener` and `AtomicAccessor` (TreeBuilder.cpp
  // ~257 and ~480), and AtomicAccessor resolves it against this store. There is
  // no version negotiation on it. That is why the shape is switchable by config
  // rather than simply changed.
  //
  // OFF — `cfg.atomicKeyNamespaceByField == false` (the default, and the
  // pre-ENC-1008 behaviour): builtin atomics live in a FLAT per-symbol namespace
  // keyed by bare function name (mean, sum, stddev, …) — the same key shape
  // Listeners bind to, AtomicAccessor reads, and MarketTA writes. `field` is not
  // folded into the key: a symbol is ASSUMED to have a single primary value
  // field driving its builtins. When that assumption does not hold — two fields
  // of one symbol both driving `mean` — they share the one key and the last
  // field written wins, silently losing the other. That is the ENC-1008 defect.
  //
  // ON — `cfg.atomicKeyNamespaceByField == true`: the stored key is
  // `<field>.<fn>` (`price.mean`, `size.mean`), so each source field keeps its
  // own derived values and neither is lost.
  //
  // What flipping it changes, exactly:
  //   * AtomicStore keys for DERIVED builtins move from `<fn>` to `<field>.<fn>`.
  //     This is the breaking half, and the reason the default is OFF. It has
  //     two shapes, and the second is nastier:
  //       - For the 53 builtin names nothing else writes, an `AtomicAccessor`
  //         bound to the bare name stops resolving — a loud failure.
  //       - For `mean`, `median` and `spread`, which MarketTickComputer ALSO
  //         writes (over price history, MarketTA.cpp ~91-92 and ~391), the bare
  //         key keeps resolving and silently returns MarketTA's value instead
  //         of the Dispatcher's. Today the Dispatcher wins the key by running
  //         after the computers; with the flag on it vacates it. That also
  //         splits push from pull for those three names — a Listener on bare
  //         `mean` still gets the Dispatcher's per-field mean while an
  //         AtomicAccessor on bare `mean` now reads MarketTA's price mean.
  //         Pinned by AtomicKeyNamespaceTest
  //         .MarketTAKeepsTheBareKeyAliveWithADifferentValue.
  //   * Listener PUSH is unchanged. Subscribers on the bare `<fn>` still receive
  //     every value exactly as before; `<field>.<fn>` becomes ADDITIONALLY
  //     subscribable. So the WS streaming surface is identical in both states.
  //   * Only builtins written by THIS function move. Connector-written atomics
  //     (MarketTA's bare `lastPrice`/`sma_5`/…, `ob.*`) and the ENC-1007 raw
  //     injected fields are untouched in both states.
  //   * More distinct store keys per symbol, so `maxFieldsPerSymbol` /
  //     AtomicStore::setCaps budgets are consumed faster. The failure mode is a
  //     silent drop: past the cap AtomicStore::set discards NEW keys, so
  //     flipping this can stop some OTHER producer's key being admitted.
  //   * The key is a plain `field + "." + fn` concatenation, so a field named
  //     after an existing dotted key prefix can collide with it: a field `ob`
  //     driving the builtin `spread` writes `ob.spread` (ob::Provider's key),
  //     and a field `synthetic` driving `sin` writes `synthetic.sin`
  //     (SyntheticConnector's). Narrow, opt-in-only, documented in
  //     krn-common's docs/atomic-keys.md.
  //
  // ENC-1627: `readKeys` is the symbol's sealed pull-read set when
  // `storeWriteElision` is on (null when the symbol has none), and is ignored
  // when `elide` is false. Only the store write consults it; the compute and
  // the Listener delivery are unconditional, exactly as with elision off.
  void computeAndStoreAtomics(const std::string& symbol,
                              const std::string& field,
                              const std::vector<double>& history,
                              bool elide = false,
                              const std::unordered_set<std::string>* readKeys = nullptr,
                              std::int64_t eventTimeNs = 0);

private:
  // ENC-1842 (chart-fill SPEC M6, slice 2): one field's history, in EVENT-TIME
  // order — a straggler is inserted at its own time, after any entry at the
  // same time (the later arrival wins, as in the fill). An untimed tick takes
  // the newest entry's time, so it appends (its builtins are written untimed).
  //
  // It keeps the last `taHistoryMax` entries, and, when a clock reader
  // declared a lookback on one of the builtin keys this field writes, also
  // every entry the versions inside its retention need (ENC-1871: back to the
  // reading clock's floor, `AsOfRetention::cutoffNs`, bounded by the store's
  // version cap plus one window): those at or after the cutoff plus `taHistoryMax` before
  // them. No time keeps more than `taHistoryMax` entries (an older one at the
  // same time is in no window again), so an untimed stream or one repeating
  // a time stays at `taHistoryMax`. Bounded like ENC-1841's raw versions:
  // only for declared keys, by distinct event times x lookback.
  //
  // COST: a straggler on a declared key recomputes each kept later version
  // over its own window — O(entries since it x taHistoryMax) per subscribed
  // builtin, on the ingress thread. Bounded by the lookback, not small.
  //
  // ENC-1882: each entry also carries its ARRIVAL number (`_histArrivals`,
  // one counter across the Dispatcher). Under the flat key namespace every
  // field of a symbol writes the same `<fn>` slot, and the fill's version at
  // a time is the last one written there that did not throw. The arrival
  // numbers give that order across fields (see `writeBuiltinVersions`).
  struct HistEntry {
    std::int64_t  first;    // event time (ns)
    double        second;   // the value
    std::uint64_t seq;      // arrival number
  };
  struct FieldHistory {
    std::deque<HistEntry> entries;
    std::uint64_t lookbackGen{~std::uint64_t{0}};   // store generation seen
    // ENC-1871: what its keys keep, merged; floors are read live per tick.
    AsOfRetention retention;
  };

  // A tick's view of one field's history, for the builtins. `entries` is a
  // suffix of the history; `window` the last `taHistoryMax` values (what a
  // builtin's current value is computed over). `fromIdx`: the first entry
  // (index into `entries`) whose time a straggler changed, or npos for an
  // in-order tick; `timed`: false for an untimed tick.
  struct HistoryView {
    std::vector<HistEntry> entries;
    std::vector<double> window;
    std::size_t fromIdx{static_cast<std::size_t>(-1)};
    std::int64_t changedAtNs{0};   // the straggler's own time (0: in order)
    bool timed{false};
  };

  // ENC-1842: `ingest` runs the builtins in two phases — `Store` for every
  // field of the tick (compute + store write, results kept), then `Deliver`
  // per field (fan-out from the kept results). `Both` is the one-call form.
  enum class BuiltinPhase { Store, Deliver, Both };
  using BuiltinResults = std::unordered_map<std::string, std::optional<double>>;

  void storeAndDeliverBuiltins(const std::string& symbol,
                               const std::string& field,
                               const HistoryView& view,
                               bool elide,
                               const std::unordered_set<std::string>* readKeys,
                               std::int64_t eventTimeNs,
                               BuiltinPhase phase,
                               BuiltinResults* results,
                               std::vector<std::shared_ptr<AsOfWatcher>>* deferred = nullptr);

  // One builtin's timed store write for a tick (see the call site).
  void writeBuiltinVersions(const std::string& symbol,
                            const std::string& field,
                            const std::string& storedKey,
                            const Func& fn,
                            const HistoryView& view,
                            std::optional<double> current,
                            std::vector<std::shared_ptr<AsOfWatcher>>* deferred);

  // The retention declared on the builtin keys `field` writes, merged
  // (ENC-1871: the oldest cutoff of them all).
  AsOfRetention builtinRetention(const std::string& symbol,
                                 const std::string& field) const;

  // Per-field history buffers per (symbol, field)
  std::unordered_map<
      std::string,
      std::unordered_map<std::string, FieldHistory>
  > _histories;

  // Listener lists per (symbol, field), COPY-ON-WRITE (ENC-1634).
  //
  // Each symbol's field map is IMMUTABLE once published. `registerListener` /
  // `unregisterListener` build a new map from the current one and swap the
  // `shared_ptr` under the unique lock; a symbol whose last subscription goes
  // is erased, so a published map is never empty. A reader copies ONE
  // `shared_ptr` under the shared lock and walks the map with no lock held.
  //
  // That is how the Dispatcher keeps its no-lock-while-calling-out rule —
  // `onValue()`/`post()` never run under `_listenerMutex`, because a node may
  // (un)register from inside `onValue` and that takes the unique lock — while
  // no longer paying for it with a copy. Until ENC-1634
  // `computeAndStoreAtomics` deep-copied this whole map (every vector, every
  // `shared_ptr` refcount) on every call, i.e. per field per tick.
  //
  // The snapshot a reader holds is exactly the copy it used to make: a change
  // published while it iterates is seen by the reader's NEXT acquisition, not
  // by this one. Inner container is `std::map`, so field order is
  // deterministic; each vector is in registration order.
  using FieldListeners =
      std::map<std::string, std::vector<std::shared_ptr<INode>>>;
  std::unordered_map<std::string, std::shared_ptr<const FieldListeners>>
      _listeners;

  // One `shared_ptr` copy of `symbol`'s current map under the shared lock;
  // null when nothing is subscribed on the symbol.
  std::shared_ptr<const FieldListeners>
  listenerSnapshot(const std::string& symbol) const;

  // Computers added explicitly via addComputer(). Filtered by eventType() on
  // every onTick. Kept separate from the registry-driven cache so test code
  // can inject computers without touching the global EventComputerRegistry.
  // Guarded by _computersMutex: addComputer() may append concurrently with
  // onTick() iterating (ENC-791/M8). Reads dominate, so a shared_mutex; onTick
  // snapshots the raw pointers under a shared lock and computes outside it.
  std::vector<std::unique_ptr<engine::IEventComputer>> _computers;
  // ENC-1843: the event types of `_computers` entries added without
  // `asOfWrites`, for the lookback gate's message. Same lock.
  std::vector<std::string> _directNotAsOf;
  mutable std::shared_mutex _computersMutex;

  // ENC-1839: per (stream, event type) that has registry computers, the
  // records ingested before now and the first one's event time — what each
  // computer's declared warm-up is counted in. And per (stream, field) a
  // computer wrote, from when its value is warm. Bounded like the raw ledger:
  // past the bound nothing is tracked and the answer is cold.
  struct TypeCount {
    std::uint64_t records{0};
    std::int64_t  firstNs{0};
    std::int64_t  newestNs{0};   // ENC-1920: the newest event time ingested
  };
  // ENC-1920: the store's read-declared hook. Asks every cached registry
  // computer whose event type this stream has ingested to answer the key
  // (`IEventComputer::onLateRead`) and sets the key's warmth from the
  // answers. Never throws.
  void answerLateRead(const std::string& symbol, const std::string& field);
  struct KeyWarm {
    std::optional<std::int64_t> warmSinceNs;
  };
  mutable std::mutex _warmMx;
  std::unordered_map<std::string, TypeCount> _typeCounts;   // symbol + '\x1f' + type
  std::unordered_map<std::string, std::unordered_map<std::string, KeyWarm>> _keyWarm;
  bool _keyWarmOverflow{false};
  // Advances the (symbol, type) count; returns the counts BEFORE this record.
  std::optional<TypeCount> noteIngested(const std::string& symbol,
                                        const std::string& eventType,
                                        std::int64_t eventTimeNs);
  // ENC-1843: the store's lookback gate holds this weakly, so a gate that
  // outlives this Dispatcher (the store usually does) does nothing, and the
  // destructor never has to touch a store that may already be gone. The gate
  // is never removed: a dead one stays in the store, inert. Like every other
  // use of a Dispatcher, a build must not overlap its destruction.
  struct GateSelf { Dispatcher* d; };   // ENC-1920: the read hook too
  std::shared_ptr<GateSelf> _gateSelf;

  // Per-type cache of computers built from EventComputerRegistry. Populated
  // lazily on first event of a given type — every `onTick` for an unseen
  // type calls EventComputerRegistry::createAll(type) and caches the result
  // for the lifetime of this Dispatcher. Late-registered factories are
  // therefore picked up on the first event of their type.
  // ENC-1839: each with its declared warm-up depth.
  struct TypedComputer {
    std::unique_ptr<engine::IEventComputer> computer;
    engine::HistoryDepth                    need;
    // ENC-1904: per output field, when the computer declares its outputs.
    std::shared_ptr<const engine::EventComputerRegistry::OutputNeeds> outputs;
  };
  std::unordered_map<std::string, std::vector<TypedComputer>>
                                          _computersByType;
  mutable std::mutex                      _computerCacheMx;

  // ENC-1007: admission ledger for RAW injected fields. `maxSymbols` is
  // documented as "maximum distinct symbols tracked before rejecting new
  // ones", so the raw-injection path has to honour it too — it must not be a
  // second, unbounded way into the AtomicStore. Kept separate from
  // `_histories` on purpose: admitting an injected field into the history map
  // would consume the per-symbol field budget that listened fields compete
  // for, changing which fields get histories. This ledger only records what
  // has been admitted, and holds no values.
  std::unordered_map<std::string, std::unordered_set<std::string>> _rawAdmitted;
  mutable std::shared_mutex _rawMutex;

  // ENC-1486. The record path's symbolId -> ticker resolver; null until
  // `setSymbolTable()` is called, which is why `onRecord` is a no-op in that
  // state. Atomic because installation and ingress are different phases and a
  // torn read of a pointer is not worth the argument; the load is relaxed-cost
  // and happens once per record, not once per field.
  std::atomic<const data::SymbolTable*> _symbols{nullptr};

  // ENC-1486. `onRecord`'s two refusals are ONCE-ONLY diagnostics, per
  // Dispatcher.
  //
  // THE REASON IS BENCHMARK INTEGRITY, NOT LOG TIDINESS. Both refusals are
  // reached per RECORD, and this path exists to carry MBO — tens of millions
  // of records per symbol-day. A `Warn` per record costs a
  // `std::to_string(symbolId)` and a `vector<Field>` allocation each time, so
  // a misconfigured `SymbolTable` in a harness would not merely spam a log: it
  // would DOMINATE the measurement, and ENC-1487 would report a plausible,
  // wrong, unattributable rows/sec for step 2 and compare it against B1. SPEC
  // specs/2026-10-14-krn-data-layer/SPEC.md D13 makes that number the one the
  // whole project is sized by, so making B2 accidentally measure logging is
  // precisely the failure class this slice exists to avoid.
  //
  // `Logger` has no rate limiting of its own (util/Logger.hpp is the whole
  // API), so the flag is the mechanism. They are logged AT ALL because the
  // alternative is worse: an unresolvable symbolId drops EVERY record, and a
  // silently empty chart is a far longer debugging session than one warning.
  std::atomic<bool> _warnedNoSymbolTable{false};
  std::atomic<bool> _warnedUnresolvedSymbol{false};

  mutable std::shared_mutex _histMutex;
  std::uint64_t _histArrivals{0};   // ENC-1882: HistEntry::seq; under _histMutex
  mutable std::shared_mutex _listenerMutex;
  std::atomic<std::uint64_t> _listenerGen{0};   // ENC-1900, see listenerGeneration
  krn::rt::ThreadPool* _threadPool;
  AtomicStore*         _store;
  util::Config         _cfg;
  std::size_t          _maxHistory;
  std::size_t          _maxSymbols;
  std::size_t          _maxFieldsPerSymbol;
};

} // namespace krn

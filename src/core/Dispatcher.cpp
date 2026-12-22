#include "krn/Dispatcher.hpp"

#include <limits>
#include "krn/engine/JsonFieldSource.hpp"
#include "krn/nodes/DeliveryBatch.hpp"
#include "krn/util/Logger.hpp"

#include <algorithm>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

using namespace krn;

namespace {
// ENC-1760. The event time of the ingest running on THIS thread, and which
// Dispatcher is running it. Set by `ingest` for the duration of its computer
// loop, so a computer's synchronous `notifyListeners(sym, field, v)` is dated
// by the tick it is computing with no change to the computer. Keyed on the
// Dispatcher so a computer notifying some OTHER Dispatcher never borrows this
// one's time, and restored on scope exit so a nested ingest cannot leak its
// time to the outer one.
// ENC-1931: one push a computer made inside the computer loops — the
// listeners it reaches (the symbol's snapshot as of the push, held alive by
// `keep`) and the value, dated and warmed as of the push.
struct DeferredPush {
  std::shared_ptr<const void>                    keep;
  const std::vector<std::shared_ptr<INode>>*     targets { nullptr };
  StreamValue                                    out;
};

struct IngestTime {
  const Dispatcher* owner  { nullptr };
  std::int64_t      timeNs { 0 };
  bool              warm   { false };   // ENC-1839: the computers' warm-up is met
  // ENC-1904: the running computer's per-field warm-up (null: `warm` judges
  // every field), and the record count it is judged against.
  const engine::EventComputerRegistry::OutputNeeds* outputs { nullptr };
  bool              counted   { false };
  std::uint64_t     records   { 0 };
  std::int64_t      firstNs   { 0 };
  // ENC-1920: reads declared during the computer loops, answered after them.
  std::vector<std::pair<std::string, std::string>>* lateReads { nullptr };
  // ENC-1931: the computers' pushes made during the loops, delivered after
  // them (see `ingest`). Null outside the loops: a push is delivered at once.
  std::vector<DeferredPush>* pushes { nullptr };
};
thread_local IngestTime tlIngest{};

class IngestTimeScope {
public:
  IngestTimeScope(const Dispatcher* d, std::int64_t t, bool warm) : saved_(tlIngest) {
    tlIngest = IngestTime{ d, t, warm };
  }
  ~IngestTimeScope() { tlIngest = saved_; }
  IngestTimeScope(const IngestTimeScope&) = delete;
  IngestTimeScope& operator=(const IngestTimeScope&) = delete;
private:
  IngestTime saved_;
};

// ENC-1839: whether a computer needing NEED is warm on a record with BEFORE
// records of its type ahead of it (the first at BEFORE.firstNs), at eventTimeNs.
template <class Count>
bool needMet(const engine::HistoryDepth& need, const std::optional<Count>& before,
             std::int64_t eventTimeNs) {
  if (!before) return false;
  if (before->records < need.count) return false;
  if (need.spanNs <= 0) return true;
  return eventTimeNs != 0 && before->firstNs != 0 &&
         eventTimeNs - before->firstNs >= need.spanNs;
}

// ENC-1904: the warm bit of a value the running computer produces under
// FIELD, inside this thread's ingest. A computer that declares its outputs per
// field is judged by that field's own warm-up, and a computer that lists none
// by its single per-computer depth (`warm`). A field missing from a declared
// list is a declaration defect: NEVER warm (undeclared means cold), so the
// fill widens until its data runs out and answers no data, never a guess.
struct Before { std::uint64_t records; std::int64_t firstNs; };

// The warm bit of a value under FIELD from a computer with per-computer need
// NEED and per-field needs OUTPUTS (null: NEED judges every field), on a
// record with BEFORE records of its type ahead of it, at eventTimeNs.
bool warmFor(const engine::HistoryDepth& need,
             const engine::EventComputerRegistry::OutputNeeds* outputs,
             const std::string& field, const std::optional<Before>& before,
             std::int64_t eventTimeNs) {
  if (!outputs) return needMet(need, before, eventTimeNs);
  auto it = outputs->find(field);
  if (it == outputs->end()) return false;
  return needMet(it->second, before, eventTimeNs);
}

bool ingestWarmFor(const std::string& field) {
  const auto* m = tlIngest.outputs;
  if (!m) return tlIngest.warm;
  std::optional<Before> before;
  if (tlIngest.counted) before = Before{tlIngest.records, tlIngest.firstNs};
  return warmFor({}, m, field, before, tlIngest.timeNs);
}

// ENC-1920: the Dispatcher whose late-read hook (`answerLateRead`) this thread
// is inside. Its computers' writes there do not judge the key's warmth (the
// answer does), and their `notifyListeners` is dropped.
thread_local const Dispatcher* tlLateReadOwner = nullptr;
} // namespace

void Dispatcher::addComputer(std::unique_ptr<engine::IEventComputer> c,
                             bool asOfWrites) {
  if (!c) return;
  std::string type(c->eventType());
  // ENC-1843: the gate's other half for a computer added after a clock
  // declared its as-of lookback (the gate never saw it). A setup-time call:
  // it is not ordered against a concurrent build's declaration.
  if (!asOfWrites && _store && _store->hasLookbacks())
    throw std::logic_error(
        "Dispatcher::addComputer: a computer for event type '" + type +
        "' that does not write by event time (asOfWrites) is refused while a "
        "clock here re-reads bars as of event time (chart-fill SPEC M6, ENC-1843)");
  // Guard the append: onTick() may be iterating _computers from an ingress
  // thread. Without the lock this is a data race plus a potential
  // iterator-invalidating realloc (ENC-791/M8).
  std::unique_lock<std::shared_mutex> lock(_computersMutex);
  if (!asOfWrites) _directNotAsOf.reserve(_directNotAsOf.size() + 1);
  _computers.push_back(std::move(c));
  if (!asOfWrites) _directNotAsOf.push_back(std::move(type));
}

void Dispatcher::refuseNotAsOfComputers(const std::string& streamKey,
                                        const std::string& field) const {
  std::vector<std::string> culprits;
  for (const auto& c : engine::EventComputerRegistry::fillDeclarations()) {
    const std::string who =
        (c.name.empty() ? "event computer #" + std::to_string(c.index) + " (unnamed)"
                        : "event computer '" + c.name + "'") +
        " for event type '" + c.eventType + "'";
    if (!c.fill) {
      culprits.push_back(who + " (undeclared)");
      continue;
    }
    try {
      if (!c.fill(_cfg).asOfWrites) culprits.push_back(who);
    } catch (const std::exception& ex) {
      culprits.push_back(who + " (its declaration threw: " + ex.what() + ")");
    } catch (...) {
      culprits.push_back(who + " (its declaration threw)");
    }
  }
  {
    std::shared_lock<std::shared_mutex> lock(_computersMutex);
    for (const auto& type : _directNotAsOf)
      culprits.push_back("an addComputer() computer for event type '" + type + "'");
  }
  if (culprits.empty()) return;
  std::string list;
  for (const auto& c : culprits) list += (list.empty() ? "" : "; ") + c;
  throw std::runtime_error(
      "as-of read of '" + field + "' on '" + streamKey + "' refused: a clock here "
      "re-reads bars as of their event time, and " + list +
      (culprits.size() == 1 ? " does" : " do") +
      " not declare that it writes the store by event time "
      "(FillDeclaration::asOfWrites), so a bar re-read after a late tick could "
      "differ from the fill; refused, never approximated (chart-fill SPEC M6, "
      "ENC-1843)");
}

Dispatcher::Dispatcher(rt::ThreadPool* threadPool,
                                   AtomicStore* store,
                                   const util::Config& cfg)
  : _threadPool(threadPool)
  , _store(store)
  , _cfg(cfg)
  , _maxHistory(static_cast<std::size_t>(std::max(1, cfg.taHistoryMax)))
  , _maxSymbols(static_cast<std::size_t>(std::max(1, cfg.maxSymbols)))
  , _maxFieldsPerSymbol(static_cast<std::size_t>(std::max(1, cfg.maxFieldsPerSymbol)))
  , _gateSelf(std::make_shared<GateSelf>(GateSelf{this}))
{
  // ENC-1843: see `refuseNotAsOfComputers`.
  if (_store) {
    std::weak_ptr<GateSelf> weak = _gateSelf;
    _store->addLookbackGate(this, [weak](const std::string& sk, const std::string& f) {
      if (auto self = weak.lock()) self->d->refuseNotAsOfComputers(sk, f);
    });
    // ENC-1920: a read declared after data started flowing is answered by
    // the computers before the reader's first read.
    _store->addReadDeclaredHook(this, [weak](const std::string& sk, const std::string& f) {
      if (auto self = weak.lock()) self->d->answerLateRead(sk, f);
    });
  }
}

// ENC-1634 — COPY-ON-WRITE. See `_listeners` in the header. A writer never
// mutates a published map: it copies the symbol's current one, edits the copy
// and swaps the pointer, all under the unique lock, so a reader that took the
// old pointer keeps iterating a map nobody will touch again. The copy here is
// O(this symbol's subscriptions) and happens once per (un)registration — the
// cost the per-call copy in `computeAndStoreAtomics` used to pay per field per
// tick.
void Dispatcher::registerListener(const std::string& symbol,
                                        const std::string& field,
                                        std::shared_ptr<INode> listener)
{
  std::unique_lock<std::shared_mutex> lock(_listenerMutex);
  // Build the new map BEFORE touching `_listeners`, so a throw (bad_alloc)
  // leaves it exactly as it was — never a null slot that subscriptionCount or
  // unregisterListener would dereference.
  auto it = _listeners.find(symbol);
  auto next = it != _listeners.end()
                  ? std::make_shared<FieldListeners>(*it->second)
                  : std::make_shared<FieldListeners>();
  (*next)[field].emplace_back(std::move(listener));
  if (it != _listeners.end()) {
    it->second = std::move(next);
  } else {
    _listeners.emplace(symbol, std::move(next));
  }
  _listenerGen.fetch_add(1, std::memory_order_acq_rel);   // ENC-1900
}

std::size_t Dispatcher::subscriptionCount() const {
  std::shared_lock<std::shared_mutex> lock(_listenerMutex);
  std::size_t n = 0;
  for (const auto& [symbol, byField] : _listeners) {
    (void)symbol;
    for (const auto& [field, subs] : *byField) { (void)field; n += subs.size(); }
  }
  return n;
}

std::size_t Dispatcher::historyLength(const std::string& symbol,
                                      const std::string& field) const {
  std::shared_lock<std::shared_mutex> lock(_histMutex);
  auto s = _histories.find(symbol);
  if (s == _histories.end()) return 0;
  auto f = s->second.find(field);
  return f == s->second.end() ? 0 : f->second.entries.size();
}

void Dispatcher::unregisterListener(const std::string& symbol,
                                          const std::string& field,
                                          std::shared_ptr<INode> listener)
{
  std::unique_lock<std::shared_mutex> lock(_listenerMutex);
  auto symIt = _listeners.find(symbol);
  if (symIt == _listeners.end()) return;
  const FieldListeners& current = *symIt->second;
  auto fldIt = current.find(field);
  if (fldIt == current.end()) return;
  const auto& vec = fldIt->second;
  // Not registered on this field: nothing changes, so publish nothing.
  if (std::find(vec.begin(), vec.end(), listener) == vec.end()) return;

  auto next = std::make_shared<FieldListeners>(current);
  auto& nvec = (*next)[field];
  nvec.erase(std::remove(nvec.begin(), nvec.end(), listener), nvec.end());
  if (nvec.empty()) next->erase(field);
  if (next->empty()) {
    _listeners.erase(symIt);
  } else {
    symIt->second = std::move(next);
  }
  _listenerGen.fetch_add(1, std::memory_order_acq_rel);   // ENC-1900
}

// ENC-1900. See the header.
bool Dispatcher::hasListener(const std::string& symbol, const std::string& field) const {
  std::shared_lock<std::shared_mutex> lock(_listenerMutex);
  auto sit = _listeners.find(symbol);
  if (sit == _listeners.end()) return false;
  auto fit = sit->second->find(field);
  return fit != sit->second->end() && !fit->second.empty();
}

std::shared_ptr<const Dispatcher::FieldListeners>
Dispatcher::listenerSnapshot(const std::string& symbol) const {
  std::shared_lock<std::shared_mutex> lock(_listenerMutex);
  auto sit = _listeners.find(symbol);
  if (sit == _listeners.end()) return nullptr;
  return sit->second;
}

// ENC-1338. See the header: a diagnostic snapshot, never a synchronisation
// point. Returns a copy of the field's vector out of the symbol's snapshot,
// exactly what it returned when it copied it under the lock.
std::vector<std::shared_ptr<INode>>
Dispatcher::listenersFor(const std::string& symbol,
                         const std::string& field) const {
  const auto snap = listenerSnapshot(symbol);
  if (!snap) return {};
  auto fit = snap->find(field);
  if (fit == snap->end()) return {};
  return fit->second;
}

// ENC-1486. An ADAPTER, nothing more: wrap the DOM and hand it to `ingest`.
// Everything this method used to do below `if (tick.symbol.empty())` now lives
// in `ingest`, verbatim, with each JSON read replaced by the equivalent
// `FieldSource` call. See `Dispatcher::onRecord` (src/core/DispatcherRecord.cpp)
// for the other adapter and `include/krn/Dispatcher.hpp` for why there is only
// one body.
void Dispatcher::onTick(const Event& tick) {
  if (tick.symbol.empty() || !tick.payload) return;
  const engine::JsonFieldSource fields(*tick.payload);
  ingest(tick.symbol, tick.type, fields, tick.eventTimeNs);
}

// ENC-1486 — THE ingress body, shared by `onTick` and `onRecord`.
//
// This is the pre-ENC-1486 tail of `onTick` with three substitutions and no
// other change:
//
//   payload->IsObject()                       -> fields.isObject()
//   MemberBegin()..MemberEnd() + IsNumber     -> fields.forEachNumber(sink)
//   HasMember(f) / (*payload)[f].GetDouble()  -> fields.has(f) / tryGetNumber
//
// The `try`/`catch` that used to wrap the value read is gone. rapidjson's
// `operator[]` does not throw — it asserts — so the catch was unreachable and
// its warning log had never fired; the two reachable outcomes (absent field,
// present non-numeric field) were both a silent `continue` and still are.
void Dispatcher::ingest(const std::string& symbol,
                        const std::string& eventType,
                        const engine::FieldSource& fields,
                        std::int64_t eventTimeNs) {
  // ENC-1996: one tick is one update to every request DAG it reaches. Every
  // Listener delivery below (computer pushes, builtins, raw fields) is
  // collected per strand and posted as ONE task under a DeliveryBatch when
  // this returns, so a join fed by two Listeners of one tick (Pack{ask, bid})
  // emits once, whole (krn/nodes/DeliveryBatch.hpp).
  TickDelivery tickDelivery;

  // ENC-1007: publish the RAW injected fields into the AtomicStore before
  // anything derived runs.
  //
  // Previously the store only ever received DERIVED atomics (FunctionMap
  // builtins, written by computeAndStoreAtomics below) and connector-computed
  // values. The injected value itself went to Listeners and was then dropped,
  // so an externally computed series — a client bringing its own RSI rather
  // than having krn recompute it — could not be read by AtomicAccessor and so
  // could not be driven from an Interval clock (§8.1).
  //
  // Deliberately NOT gated on having a registered Listener: an
  // Interval-driven AtomicAccessor is a PULL consumer that registers with
  // nothing, so requiring a Listener would leave §8.1 unachievable in exactly
  // the configuration it describes.
  //
  // Ordering matters. This runs FIRST, so both IEventComputer writes and the
  // builtin atomics below overwrite a raw field of the same name rather than
  // the other way round. Builtin atomics share a flat per-symbol namespace
  // keyed by bare function name (ENC-792/M9), so a raw field literally called
  // `mean` collides with the builtin `mean`; keeping the derived value as the
  // last writer means no existing Listener or AtomicAccessor binding changes
  // meaning. ENC-1008 namespaces the two apart when
  // `atomicKeyNamespaceByField` is on: the derived value moves to
  // `<field>.<fn>`, so a raw injected `mean` is no longer contested by the
  // builtin `mean`. It does NOT make collisions impossible — the namespaced
  // key is a plain concatenation, so a raw field literally named `alpha.mean`
  // is still clobbered by field `alpha`'s derived `mean`. With the flag off
  // (the default) the ordering above still decides, unchanged.
  //
  // Cardinality is bounded by AtomicStore's existing caps (maxSymbols /
  // maxFieldsPerSymbol, applied in main.cpp), which drop only NEW keys past
  // the cap and always update existing ones — so an unbounded stream of novel
  // field names cannot grow the store without limit.
  //
  // ENC-1486, found by an adversarial pass and recorded because it is on the
  // high-cardinality path now: A FIELDLESS TICK STILL BURNS A `_rawAdmitted`
  // SYMBOL SLOT. The ledger entry is created before anything is known about
  // how many fields will be admitted, so an all-`kNoPrice`/zero-size
  // record — which emits nothing — consumes one of `maxSymbols` and can
  // block raw admission for a later symbol. This is NOT a parity break: a
  // JSON `{}` payload, which is that record's equivalent tick, does exactly
  // the same, and `IdenticalForAFieldlessTick` pins that. It is a resource
  // quirk of the shared body, pre-existing on the JSON path and inherited
  // rather than introduced. Fixing it means deferring the ledger insert until
  // the first admitted field, which changes the JSON path's cap accounting and
  // therefore needs its own ticket.
  // ENC-1627 — STORE-WRITE ELISION (B2 step 5; `util::Config::
  // storeWriteElision`). Off: `elide` is false and every write below is the
  // one it always was. On: this tick first seals the store's pull-read set
  // (a no-op after the first tick), then the raw-field write and the builtin
  // write each skip any key not in it. The set is immutable once sealed, so
  // `readKeys` is looked up once here, without a lock, and stays valid.
  //
  // What elision deliberately does NOT touch, so that every declared key ends
  // each tick holding exactly what it holds with the setting off: the
  // raw-admission ledger below (an elided field still consumes its
  // `maxFieldsPerSymbol` slot, so a declared field is admitted or refused
  // exactly as before), the histories, which builtins are computed, the
  // Listener deliveries, and `IEventComputer` writes.
  const bool elide = _cfg.storeWriteElision && _store != nullptr;
  const std::unordered_set<std::string>* readKeys = nullptr;
  if (elide) {
    _store->sealReads();
    readKeys = _store->sealedReadFieldsFor(symbol);
  }

  // ENC-1842: the watchers (ENC-1869) this tick's raw and builtin writes reach,
  // told once at the end of the store phase below.
  std::vector<std::shared_ptr<AsOfWatcher>> deferredWatchers;

  if (_store && fields.isObject()) {
    std::vector<std::pair<std::string, ArgType>> raw;
    {
      // Admission is bounded by the SAME maxSymbols / maxFieldsPerSymbol
      // budget that bounds history, so raw injection cannot become a second,
      // unbounded way into the store. Enforced here rather than left to
      // AtomicStore's own caps because an embedder may construct a capped
      // Dispatcher over an uncapped store (main.cpp caps both; tests do not).
      std::unique_lock<std::shared_mutex> lock(_rawMutex);
      auto sit = _rawAdmitted.find(symbol);
      if (sit == _rawAdmitted.end()) {
        if (_rawAdmitted.size() >= _maxSymbols) {
          sit = _rawAdmitted.end();  // symbol cap reached — reject wholesale
        } else {
          sit = _rawAdmitted.emplace(symbol,
                                     std::unordered_set<std::string>{}).first;
        }
      }
      if (sit != _rawAdmitted.end()) {
        // The admission filter, unchanged, expressed as a sink so one copy of
        // it serves both ingress shapes. An abstract sink and not a
        // `std::function`: this captures three pointers, past libstdc++'s
        // small-object buffer, so a `std::function` would heap-allocate once
        // per tick on the path built to remove an allocation per tick.
        struct Admit final : engine::NumericFieldSink {
          std::unordered_set<std::string>*                     admitted;
          std::vector<std::pair<std::string, ArgType>>*        out;
          std::size_t                                          cap;
          bool                                                 elide;
          const std::unordered_set<std::string>*               keep;
          // Explicit ctor: a class that declares a virtual override is not an
          // aggregate, so braced init of the members alone does not compile.
          Admit(std::unordered_set<std::string>* a,
                std::vector<std::pair<std::string, ArgType>>* o,
                std::size_t c, bool e,
                const std::unordered_set<std::string>* k)
            : admitted(a), out(o), cap(c), elide(e), keep(k) {}
          void field(const std::string& name, double value) override {
            if (admitted->find(name) == admitted->end()) {
              if (admitted->size() >= cap) return;
              admitted->insert(name);
            }
            // ENC-1627: elided AFTER admission, so the ledger is unchanged.
            if (elide && !(keep && keep->contains(name))) return;
            out->emplace_back(name, ArgType{ value });
          }
        } admit( &sit->second, &raw, _maxFieldsPerSymbol, elide, readKeys );
        raw.reserve(fields.fieldCountHint());
        fields.forEachNumber(admit);
      }
    }
    if (!raw.empty()) {
      // ENC-1841: timed, so a key a bucketing clock declared keeps each
      // value at its own event time (an undeclared key is unaffected).
      _store->setBatchAt(symbol, raw, eventTimeNs, &deferredWatchers);
    }
  }

  // ENC-1843: a computer's timed writes (`ctx.setAt` / `setVersions`) add
  // their watchers to this tick's deferred set, told once below with the raw
  // fields' and builtins'.
  engine::ComputeContext ctx{ _store, this, _threadPool, eventTimeNs,
                              &deferredWatchers };
  // ENC-1760: dates every synchronous `notifyListeners` a computer makes from
  // here to the end of the computer loops. Scoped to exactly those loops —
  // the fan-out below stamps its own values explicitly.
  std::optional<IngestTimeScope> timeScope;
  timeScope.emplace(this, eventTimeNs, /*warm=*/false);
  // ENC-1920: a read declared from inside a computer's own compute (a reader
  // its push built inline) is answered after the computer loops, never by
  // re-entering a computer mid-compute.
  std::vector<std::pair<std::string, std::string>> deferredLateReads;
  tlIngest.lateReads = &deferredLateReads;
  // ENC-1931: and a computer's push is delivered after the loops too. A
  // reader that push builds inline (a GroupSplit child, pool-less) then
  // declares its read outside every compute, so the computers answer it
  // (`answerLateRead`, synchronously) before its first read — the same
  // reader, alone or beside a co-tenant, reads the same value. Each push keeps
  // the listener snapshot, time and warm bit it had when it was made, and the
  // pushes are delivered in the order they were made: a Listener built by
  // one is reached from the next tick's pushes on, the rule the raw fan-out
  // below has always had (ENC-1634).
  std::vector<DeferredPush> deferredPushes;
  tlIngest.pushes = &deferredPushes;

  // Per-type cache fed from EventComputerRegistry. First event of a given
  // type instantiates the registered factories; subsequent events reuse the
  // cached instances. Late-registered factories are picked up the first time
  // an event of their type arrives.
  std::vector<engine::IEventComputer*> typedComputers;
  std::vector<engine::HistoryDepth> needs;   // ENC-1839, parallel
  // ENC-1904, parallel. Owned by the cached TypedComputer, which lives as long
  // as the computer pointer beside it.
  std::vector<const engine::EventComputerRegistry::OutputNeeds*> outputNeeds;
  {
    std::lock_guard<std::mutex> lk(_computerCacheMx);
    auto it = _computersByType.find(eventType);
    if (it == _computersByType.end()) {
      // ENC-1843: the other half of the lookback gate. A factory registered
      // after a clock declared its as-of lookback was never seen by the gate,
      // so one that does not write by event time is refused HERE: it is not
      // instantiated (its keys stay unwritten) rather than leaking untimed
      // values into bars that are re-read as of event time.
      const bool asOfLive = _store && _store->hasLookbacks();
      std::vector<TypedComputer> fresh;
      for (auto& c : engine::EventComputerRegistry::createAllDeclared(eventType, _cfg)) {
        if (asOfLive && !c.asOfWrites) {
          util::logger().log(util::LogLevel::Error,
            "Dispatcher: event computer refused — it does not declare "
            "FillDeclaration::asOfWrites and a clock here re-reads bars as of "
            "event time; it will not run on this Dispatcher (chart-fill SPEC M6, "
            "ENC-1843)",
            {{"eventType", eventType}});
          continue;
        }
        fresh.push_back(TypedComputer{std::move(c.computer), c.depth, std::move(c.outputs)});
      }
      it = _computersByType.emplace(eventType, std::move(fresh)).first;
    }
    typedComputers.reserve(it->second.size());
    for (auto& c : it->second) {
      typedComputers.push_back(c.computer.get());
      needs.push_back(c.need);
      outputNeeds.push_back(c.outputs.get());
    }
  }
  // ENC-1839: counted only where a computer will read it, so a stream with
  // none pays nothing.
  const auto before = typedComputers.empty()
                        ? std::optional<TypeCount>{}
                        : noteIngested(symbol, eventType, eventTimeNs);
  // NOTE (ENC-791/M11): compute() runs outside _computerCacheMx, so the same
  // cached instance can be entered concurrently by parallel ingress threads.
  // IEventComputer implementations must be concurrency-safe — see the contract
  // on Dispatcher::onTick() in the header.
  //
  // ENC-1931: the end of the loops — answer the reads declared in them, then
  // deliver their pushes. Also run when a computer throws, before the throw
  // goes on, so the pushes other computers made this tick are still
  // delivered, as they were when a push was delivered inline.
  const auto endLoops = [&] {
    timeScope.reset();
    for (const auto& [sk, f] : deferredLateReads) answerLateRead(sk, f);   // ENC-1920
    for (const auto& p : deferredPushes)
      for (const auto& node : *p.targets) deliver(node, p.out);
    deferredPushes.clear();
  };
  try {
  for (std::size_t i = 0; i < typedComputers.size(); ++i) {
    // ENC-1839: this computer's values (notified or written) are warm iff its
    // own declared warm-up is met for this stream.
    tlIngest.warm = needMet(needs[i], before, eventTimeNs);
    // ENC-1904: and, for a computer that declares its outputs per field, each
    // value by its own field's warm-up (`ingestWarmFor`).
    tlIngest.outputs = outputNeeds[i];
    tlIngest.counted = before.has_value();
    tlIngest.records = before ? before->records : 0;
    tlIngest.firstNs = before ? before->firstNs : 0;
    if (auto* c = typedComputers[i]) c->compute(symbol, fields, ctx);
  }
  // Direct computers (addComputer) declare nothing: their values are cold.
  tlIngest.warm = false;
  tlIngest.outputs = nullptr;

  // Computers added directly via addComputer() — kept for tests and code
  // paths that want to inject without the global registry. Snapshot the
  // matching raw pointers under a shared lock (addComputer() only ever
  // appends, so the pointers stay valid), then compute outside the lock so a
  // computer's compute() can re-enter the dispatcher safely (ENC-791/M8).
  std::vector<engine::IEventComputer*> directComputers;
  {
    std::shared_lock<std::shared_mutex> lock(_computersMutex);
    directComputers.reserve(_computers.size());
    for (auto& c : _computers) {
      if (c && c->eventType() == eventType) directComputers.push_back(c.get());
    }
  }
  for (auto* c : directComputers) {
    c->compute(symbol, fields, ctx);
  }
  } catch (...) {
    endLoops();
    throw;
  }
  endLoops();

  // Walk, from one listener snapshot, each subscribed field this tick carries
  // together with ALL of its Listeners.
  //
  // ENC-1624: GROUPED BY FIELD, and the grouping is the fix. This used to be a
  // flat list of (field, listener) PAIRS, and the loop below appended the raw
  // value to the history and ran `computeAndStoreAtomics` once per PAIR. With
  // N Listeners on `price`, each price entered `_histories[symbol]["price"]`
  // N times and every builtin was recomputed N times over that corrupted
  // window, so a derived value depended on how many unrelated subscriptions
  // shared its source field. A value now enters its history once per field,
  // the builtins run once per field, and only the raw delivery fans out.
  //
  // Delivery order is unchanged: fields in `_listeners`' (std::map) order, and
  // within a field its Listeners in registration order — the same sequence the
  // flat pair list produced. What disappears is the repeated derived delivery
  // that used to sit between a field's second and later Listeners.
  //
  // ENC-1634: the per-tick collection is now the symbol's copy-on-write
  // snapshot itself — one `shared_ptr` taken under the shared lock, walked
  // with no lock held. It is the same set the copy held: taken once, before
  // any delivery, so a Listener that (un)registers from inside `onValue` is
  // seen from the next tick on (and by the next `computeAndStoreAtomics`
  // call, which takes its own snapshot), never by the rest of this fan-out.
  const auto symListeners = listenerSnapshot(symbol);
  if (!symListeners) {
    AtomicStore::notifyWatchers(deferredWatchers, eventTimeNs);
    return;
  }

  // ENC-1842: TWO PASSES. The first updates every field's history and writes
  // its builtins to the store; the second delivers, in exactly the order the
  // single pass did (per field: its builtins, then its raw value). The raw
  // fields are already in the store (above); without the split a Listener on
  // an earlier field — a clock — fired before a later field's builtins of the
  // same tick were written, so a straggler re-sampled bars from builtin
  // versions that did not include it yet.
  struct FieldPass {
    const std::string*                         field;
    const std::vector<std::shared_ptr<INode>>* nodes;
    double                                     raw;
    HistoryView                                view;
    BuiltinResults                             results;
  };
  std::vector<FieldPass> passes;

  for (const auto& [field, nodes] : *symListeners) {
    if (nodes.empty() || !fields.has(field)) continue;
    double raw = 0.0;
    if (!fields.tryGetNumber(field, raw)) continue;

    // The caps reject the FIELD, and with it every Listener on it, exactly as
    // before: the per-pair version decided the same way for each pair, since
    // a rejected field is never inserted.
    // ENC-1842: the history is in event-time order and the builtins are
    // written as of event time (see `FieldHistory` in the header).
    HistoryView view;
    view.timed = eventTimeNs != 0;
    {
      // Read before the lock: a declaration is rare, and a stale generation
      // only makes the next tick re-read the lookback.
      const std::uint64_t gen = _store ? _store->lookbackGeneration() : 0;
      std::unique_lock<std::shared_mutex> lock(_histMutex);
      if (_histories.find(symbol) == _histories.end() &&
          _histories.size() >= _maxSymbols) {
        continue;
      }
      auto& symFields = _histories[symbol];
      if (symFields.find(field) == symFields.end() &&
          symFields.size() >= _maxFieldsPerSymbol) {
        continue;
      }
      auto& fh = symFields[field];
      if (fh.lookbackGen != gen) {
        fh.retention   = builtinRetention(symbol, field);
        fh.lookbackGen = gen;
      }
      auto& e = fh.entries;
      const std::int64_t t =
          view.timed ? eventTimeNs : (e.empty() ? 0 : e.back().first);
      // After every entry at or before `t`: in order this is an append.
      auto pos = view.timed
          ? std::upper_bound(e.begin(), e.end(), t,
                             [](std::int64_t x, const auto& v) { return x < v.first; })
          : e.end();
      const bool late = pos != e.end();
      // Two statements: `insert(...) - e.begin()` may read `begin()` before a
      // front insert moves it.
      const auto inserted = e.insert(pos, HistEntry{t, raw, ++_histArrivals});
      std::size_t idx = static_cast<std::size_t>(inserted - e.begin());

      // The new entry ends its time's group. An entry with `_maxHistory`
      // later ones at its own time is in no window ever again (a window ends
      // at a group's end, and a later entry at that time lands after it), so
      // a group never holds more than `_maxHistory`. This is what bounds an
      // untimed stream (every tick joins the newest group) and a stream that
      // repeats one event time.
      {
        const auto groupFirst = std::lower_bound(
            e.begin(), e.end(), t,
            [](const auto& v, std::int64_t x) { return v.first < x; });
        const std::size_t g0 = static_cast<std::size_t>(groupFirst - e.begin());
        if (idx + 1 - g0 > _maxHistory) {
          e.erase(groupFirst);
          --idx;
        }
      }

      // Trim: the last `_maxHistory` entries, and with a declared key the
      // `_maxHistory` entries before the first one inside its retention —
      // ENC-1871: measured from the READING CLOCK's floor (`AsOfRetention`),
      // not from this field's newest entry, which may run ahead of it.
      // `keepAll` (a clock that has seen no data yet) is still bounded: past
      // the store's version cap plus one window, the oldest goes, as the
      // store's own cap drops (and counts) the versions it would have fed.
      const bool declared = fh.retention.declared();
      const std::int64_t cutoff = declared ? fh.retention.cutoffNs(e.back().first) : 0;
      const bool keepAll  = declared && cutoff == std::numeric_limits<std::int64_t>::min();
      const bool keepSpan = declared && !keepAll;
      const std::size_t hardCap = !declared ? 0
          : (_store ? _store->maxAsOfVersions() : kMaxAsOfVersions) + _maxHistory;
      while (e.size() > _maxHistory && (!keepAll || e.size() > hardCap)) {
        if (keepSpan && e.size() <= hardCap) {
          const auto firstIn = std::lower_bound(
              e.begin(), e.end(), cutoff,
              [](const auto& v, std::int64_t x) { return v.first < x; });
          if (static_cast<std::size_t>(firstIn - e.begin()) <= _maxHistory) break;
        }
        e.pop_front();
        // The new entry itself was the oldest: it is gone, nothing changed.
        if (idx == 0) { idx = static_cast<std::size_t>(-1); }
        else if (idx != static_cast<std::size_t>(-1)) { --idx; }
      }

      // What the builtins need: the window for the current value, and for a
      // straggler that stayed in the history every entry from `_maxHistory`
      // before it (the versions after it are recomputed over their own
      // windows). The base the store keeps below its lookback is found by
      // the recompute, which never reaches before `idx`.
      const std::size_t n = e.size();
      const std::size_t w = std::min(n, _maxHistory);
      view.window.reserve(w);
      for (std::size_t i = n - w; i < n; ++i) view.window.push_back(e[i].second);
      if (late && view.timed && idx != static_cast<std::size_t>(-1)) {
        // A version older than the store keeps (below the base in force at
        // the cutoff) is never read: start no earlier than that base's time.
        std::size_t start = idx;
        if (keepSpan) {
          auto firstIn = std::lower_bound(
              e.begin(), e.end(), cutoff,
              [](const auto& v, std::int64_t x) { return v.first < x; });
          if (firstIn != e.begin()) {
            const std::int64_t baseT = std::prev(firstIn)->first;
            const auto baseFirst = std::lower_bound(
                e.begin(), e.end(), baseT,
                [](const auto& v, std::int64_t x) { return v.first < x; });
            start = std::max(start, static_cast<std::size_t>(baseFirst - e.begin()));
          }
        }
        const std::size_t from = start >= _maxHistory ? start - _maxHistory : 0;
        view.entries.assign(e.begin() + static_cast<std::ptrdiff_t>(from), e.end());
        view.fromIdx = start - from;
        view.changedAtNs = t;
      } else {
        view.entries.push_back(e.back());
      }
    }

    passes.push_back(FieldPass{&field, &nodes, raw, std::move(view), {}});
    FieldPass& p = passes.back();
    storeAndDeliverBuiltins(symbol, field, p.view, elide, readKeys, eventTimeNs,
                            BuiltinPhase::Store, &p.results, &deferredWatchers);
  }
  // ENC-1842: ENC-1869's watchers hear this tick ONCE, after every raw and
  // builtin key it changed is written (one value, one notification).
  AtomicStore::notifyWatchers(deferredWatchers, eventTimeNs);

  for (FieldPass& p : passes) {
    storeAndDeliverBuiltins(symbol, *p.field, p.view, elide, readKeys, eventTimeNs,
                            BuiltinPhase::Deliver, &p.results);
    const StreamValue out{ symbol, p.raw, 0, eventTimeNs, 0, {}, /*warm=*/true };   // ENC-1839: raw is warm
    for (auto& node : *p.nodes) {
      deliver(node, out);
    }
  }
}

// ENC-1005 / SPEC specs/2026-09-20-krn-join-correctness D3, D4.
//
// WHY THIS IS NOT ALWAYS A POOL POST. The per-DAG strand orders everything
// DOWNSTREAM of a Listener. It cannot order what happens UPSTREAM of one — and
// this hop is upstream. `onTick` walks its `_listeners` entry for the symbol,
// whose inner container is a `std::map<field, ...>`, so it produces `ask`
// before `bid` deterministically; posting each notification as an independent
// pool task then hands that order straight back to the scheduler. At four
// workers the two tasks run concurrently, each calls `Listener::onValue`, and
// whichever wins reaches the strand first. The strand would faithfully preserve
// an order that was already scrambled one hop earlier.
//
// So a node that says `deliversOnOwnExecutor()` is called INLINE, on the
// ingress thread, in the order this loop produced. It does almost no work
// there — take a lock, lock a weak_ptr, enqueue — and hands the value to its
// strand, which is what gets the real compute off the ingress thread. The pool
// hop is not removed, it is moved one node downstream, to the place that can
// keep the order.
//
// EVERYTHING ELSE IS UNCHANGED. `INode::deliversOnOwnExecutor()` defaults to
// false and only `nodes::Listener` overrides it, only when it holds a strand.
// A Listener on the legacy unordered path, and every raw `INode` that tests
// register directly, still gets exactly the pool post it got before.
void Dispatcher::deliver(const std::shared_ptr<INode>& node,
                         const StreamValue& out) {
  if (!node) return;
  if (node->deliversOnOwnExecutor()) {
    node->onValue(out);
    return;
  }
  if (_threadPool) {
    auto n = node;
    _threadPool->post([n, out]() {
      if (n) n->onValue(out);
    });
  } else {
    node->onValue(out);
  }
}

void Dispatcher::notifyListeners(const std::string& symbol,
                                       const std::string& field,
                                       double value) {
  // ENC-1760: inside this Dispatcher's own ingest the tick's time, else none.
  const std::int64_t t = (tlIngest.owner == this) ? tlIngest.timeNs : 0;
  notifyListeners(symbol, field, value, t);
}

// ENC-1839 (chart-fill D-p, M4): what a computer's declared warm-up is
// counted in: the records of ITS event type for the stream, before this one.
std::optional<Dispatcher::TypeCount> Dispatcher::noteIngested(const std::string& symbol,
                                                              const std::string& eventType,
                                                              std::int64_t eventTimeNs) {
  std::lock_guard<std::mutex> lk(_warmMx);
  std::string k;
  k.reserve(symbol.size() + 1 + eventType.size());
  k.append(symbol).push_back('\x1f');
  k.append(eventType);
  auto it = _typeCounts.find(k);
  if (it == _typeCounts.end()) {
    // Bounded like the raw ledger: past it nothing is tracked (cold).
    if (_typeCounts.size() >= _maxSymbols * 16) return std::nullopt;
    it = _typeCounts.emplace(std::move(k), TypeCount{0, eventTimeNs, eventTimeNs}).first;
  }
  const TypeCount before = it->second;
  ++it->second.records;
  it->second.newestNs = std::max(it->second.newestNs, eventTimeNs);   // ENC-1920
  return before;
}

void Dispatcher::noteComputerWrite(const std::string& symbol, const std::string& field,
                                   std::int64_t eventTimeNs) {
  if (tlLateReadOwner == this) return;   // ENC-1920: the answer judges it
  const bool warm = (tlIngest.owner == this) && ingestWarmFor(field);
  std::lock_guard<std::mutex> lk(_warmMx);
  auto sit = _keyWarm.find(symbol);
  if (sit == _keyWarm.end()) {
    if (_keyWarm.size() >= _maxSymbols) { _keyWarmOverflow = true; return; }
    sit = _keyWarm.emplace(symbol, std::unordered_map<std::string, KeyWarm>{}).first;
  }
  auto fit = sit->second.find(field);
  if (fit == sit->second.end()) {
    if (sit->second.size() >= _maxFieldsPerSymbol) { _keyWarmOverflow = true; return; }
    fit = sit->second.emplace(field, KeyWarm{}).first;
  }
  KeyWarm& kw = fit->second;
  if (!warm) kw.warmSinceNs.reset();   // a cold writer: cold from here
  else if (!kw.warmSinceNs) kw.warmSinceNs = eventTimeNs;
}

bool Dispatcher::derivedWarmAt(const std::string& symbol, const std::string& field,
                               std::int64_t eventTimeNs) const {
  std::lock_guard<std::mutex> lk(_warmMx);
  auto sit = _keyWarm.find(symbol);
  if (sit == _keyWarm.end()) return !_keyWarmOverflow;   // no computer wrote it: raw
  auto fit = sit->second.find(field);
  if (fit == sit->second.end()) return !_keyWarmOverflow;
  const auto& w = fit->second.warmSinceNs;
  return w && eventTimeNs >= *w;
}

// ENC-1920 (chart-fill SPEC D-g: history = live; refuse, never approximate).
// See `IEventComputer::onLateRead`. Runs on the thread that declared the read,
// before that reader's first read. Only registry computers already built for
// an event type this stream has ingested are asked: before the stream's first
// record of a type, its computers see the reader at their first compute
// anyway. Direct computers (`addComputer`) declare nothing and are not asked.
void Dispatcher::answerLateRead(const std::string& symbol, const std::string& field) {
  if (!_store || tlLateReadOwner == this) return;   // no re-entry from an answer
  // Declared from inside this Dispatcher's computer loops (a computer's push
  // built the reader inline): answered once the loops are done, so a
  // computer is never re-entered mid-compute. The ENC-1900 rule covers the
  // reader's read inside that push (re-check the generation after a push).
  if (tlIngest.owner == this && tlIngest.lateReads) {
    tlIngest.lateReads->emplace_back(symbol, field);
    return;
  }
  struct Candidate {
    engine::IEventComputer*                              computer;
    engine::HistoryDepth                                 need;
    const engine::EventComputerRegistry::OutputNeeds*    outputs;
    std::string                                          eventType;
  };
  std::vector<Candidate> candidates;
  {
    std::lock_guard<std::mutex> lk(_computerCacheMx);
    for (const auto& [type, computers] : _computersByType)
      for (const auto& c : computers)
        if (c.computer)
          candidates.push_back(Candidate{c.computer.get(), c.need, c.outputs.get(), type});
  }
  for (const auto& cand : candidates) {
    std::optional<TypeCount> now;
    {
      std::lock_guard<std::mutex> lk(_warmMx);
      std::string k;
      k.reserve(symbol.size() + 1 + cand.eventType.size());
      k.append(symbol).push_back('\x1f');
      k.append(cand.eventType);
      if (auto it = _typeCounts.find(k); it != _typeCounts.end()) now = it->second;
    }
    if (!now || now->records == 0) continue;   // no data of its type has flowed yet

    engine::LateRead read{symbol, field, _store->retention(symbol, field), now->newestNs};
    // The answer's writes tell no bucketing clock (see onLateRead): collected
    // here and dropped, never called under the declaring reader's locks.
    std::vector<std::shared_ptr<AsOfWatcher>> untold;
    engine::ComputeContext ctx{ _store, this, _threadPool, now->newestNs, &untold };
    std::optional<std::int64_t> answer;
    bool threw = false;
    {
      const Dispatcher* saved = tlLateReadOwner;
      tlLateReadOwner = this;
      try {
        answer = cand.computer->onLateRead(read, ctx);
      } catch (const std::exception& e) {
        threw = true;
        util::logger().log(util::LogLevel::Error,
          "Dispatcher: IEventComputer::onLateRead threw; the key is marked cold",
          {{"symbol", symbol}, {"field", field}, {"err", e.what()}});
      } catch (...) {
        threw = true;
        util::logger().log(util::LogLevel::Error,
          "Dispatcher: IEventComputer::onLateRead threw; the key is marked cold",
          {{"symbol", symbol}, {"field", field}});
      }
      tlLateReadOwner = saved;
    }
    if (!answer && !threw) continue;   // not its key

    // Warm only when the computer's own declared warm-up is met for this
    // stream as of its newest record (what that record's compute was judged
    // by), and then only from the time it says its answer is exact.
    const std::optional<Before> before =
        Before{now->records - 1, now->firstNs};
    const bool warm =
        !threw && warmFor(cand.need, cand.outputs, field, before, now->newestNs);

    std::lock_guard<std::mutex> lk(_warmMx);
    auto sit = _keyWarm.find(symbol);
    if (sit == _keyWarm.end()) {
      if (_keyWarm.size() >= _maxSymbols) { _keyWarmOverflow = true; continue; }
      sit = _keyWarm.emplace(symbol, std::unordered_map<std::string, KeyWarm>{}).first;
    }
    auto fit = sit->second.find(field);
    const bool existed = fit != sit->second.end();
    if (!existed) {
      if (sit->second.size() >= _maxFieldsPerSymbol) { _keyWarmOverflow = true; continue; }
      fit = sit->second.emplace(field, KeyWarm{}).first;
    }
    KeyWarm& kw = fit->second;
    if (!warm)          kw.warmSinceNs.reset();                         // cold, never guessed
    else if (!existed)  kw.warmSinceNs = *answer;
    // else: the key was computed all along. Its warmth came from real
    // computes and stays as it is, so a late reader never changes what a
    // co-tenant reads; a cold one is warmed by its next warm write.
  }
}

void Dispatcher::notifyListeners(const std::string& symbol,
                                 const std::string& field,
                                 double value,
                                 std::int64_t eventTimeNs) {
  // ENC-1920: a late-read answer writes the store only; a value notified
  // from it was produced by no tick.
  if (tlLateReadOwner == this) {
    util::logger().log(util::LogLevel::Warn,
      "Dispatcher: notifyListeners from IEventComputer::onLateRead dropped "
      "(a late-read answer writes the store only)",
      {{"symbol", symbol}, {"field", field}});
    return;
  }
  // ENC-1634: deliver straight out of the snapshot; it is immutable, and
  // holding it keeps every target alive exactly as the copied vector did.
  const auto snap = listenerSnapshot(symbol);
  if (!snap) return;
  auto fit = snap->find(field);
  if (fit == snap->end()) return;
  const auto& targets = fit->second;
  if (targets.empty()) return;

  // ENC-1839: a computer's value is warm once the stream has ingested what
  // THAT computer declares it needs (its count of records of its event type,
  // its span); before that it may be a partial-history value, e.g. an SMA of
  // fewer ticks. Outside an ingest, as warm as the key it names.
  const bool warm = (tlIngest.owner == this) ? ingestWarmFor(field)
                                             : derivedWarmAt(symbol, field, eventTimeNs);
  StreamValue out{ symbol, value, 0, eventTimeNs, 0, {}, warm };
  // ENC-1931: inside this Dispatcher's computer loops, delivered after them
  // (see `ingest`), from this snapshot.
  if (tlIngest.owner == this && tlIngest.pushes) {
    tlIngest.pushes->push_back(DeferredPush{snap, &targets, std::move(out)});
    return;
  }
  for (auto& node : targets) {
    deliver(node, out);
  }
}

// The pre-ENC-1842 entry point: `history` is one tick's window, in order, and
// the tick (at `eventTimeNs`, 0 untimed) is its newest entry.
void Dispatcher::computeAndStoreAtomics(const std::string& symbol,
                                              const std::string& field,
                                              const std::vector<double>& history,
                                              bool elide,
                                              const std::unordered_set<std::string>* readKeys,
                                              std::int64_t eventTimeNs)
{
  HistoryView view;
  view.timed  = eventTimeNs != 0;
  view.window = history;
  if (!history.empty()) view.entries.push_back(HistEntry{eventTimeNs, history.back(), 0});
  storeAndDeliverBuiltins(symbol, field, view, elide, readKeys, eventTimeNs,
                          BuiltinPhase::Both, nullptr);
}

// ENC-1842. The widest lookback a clock reader declared on a store key this
// field's builtins write: `<fn>` (flat) or `<field>.<fn>` (namespaced).
AsOfRetention Dispatcher::builtinRetention(const std::string& symbol,
                                          const std::string& field) const {
  if (!_store) return {};
  const bool nsByField = _cfg.atomicKeyNamespaceByField;
  const std::string prefix = field + ".";
  auto& fmap = FunctionMap::instance();
  AsOfRetention widest;
  for (const auto& [key, kept] : _store->declaredLookbacks(symbol)) {
    std::string fn;
    if (nsByField) {
      if (key.size() <= prefix.size() || key.compare(0, prefix.size(), prefix) != 0)
        continue;
      fn = key.substr(prefix.size());
    } else {
      fn = key;
    }
    bool isBuiltin = false;
    try {
      isBuiltin = static_cast<bool>(fmap.getFunction(fn));
    } catch (const std::exception&) {   // not a builtin: a raw or computer key
    }
    if (isBuiltin) widest.merge(kept);
  }
  return widest;
}

// ENC-1842. `current` is `fn` over `view.window`, the value as of the newest
// entry. In order, or for an undeclared key, that is the one version written.
// For a straggler on a declared key: every distinct time from the change on
// that the store would keep, each over its own window.
void Dispatcher::writeBuiltinVersions(const std::string& symbol,
                                      const std::string& field,
                                      const std::string& storedKey,
                                      const Func& fn,
                                      const HistoryView& view,
                                      std::optional<double> current,
                                      std::vector<std::shared_ptr<AsOfWatcher>>* deferred) {
  auto value = [](std::optional<double> d) -> std::optional<ArgType> {
    if (!d) return std::nullopt;
    return ArgType{*d};
  };
  const auto& e = view.entries;
  const std::int64_t newest = e.back().first;
  constexpr std::size_t kNone = static_cast<std::size_t>(-1);
  const AsOfRetention kept =
      view.fromIdx == kNone ? AsOfRetention{} : _store->retention(symbol, storedKey);
  if (!kept.declared()) {
    // A current value that threw writes nothing, as before.
    if (current)
      _store->setDerivedAt(symbol, storedKey, {{newest, value(current)}},
                           view.changedAtNs, deferred);
    return;
  }
  // Start at the change, or at the base the store keeps below its cutoff if
  // that is later (anything older is pruned on write).
  std::size_t start = view.fromIdx;
  // ENC-1871: the cutoff the store prunes this key to (its reading clock's
  // floor); INT64_MIN keeps everything.
  const std::int64_t cutoff = kept.cutoffNs(newest);
  if (cutoff != std::numeric_limits<std::int64_t>::min()) {
    auto firstIn = std::lower_bound(
        e.begin(), e.end(), cutoff,
        [](const auto& v, std::int64_t x) { return v.first < x; });
    if (firstIn != e.begin()) {
      const std::int64_t baseT = std::prev(firstIn)->first;
      const auto baseFirst = std::lower_bound(
          e.begin(), e.end(), baseT,
          [](const auto& v, std::int64_t x) { return v.first < x; });
      start = std::max(start, static_cast<std::size_t>(baseFirst - e.begin()));
    }
  }
  // ENC-1882. The fill's version at a time is the LAST write there that did
  // not throw. Each entry at that time was one write when the fill replayed
  // it, over its own field's window up to it: map order inside a tick,
  // arrival order across ticks (the arrival numbers give both). Under the
  // flat key namespace every field of the symbol writes this key; a
  // namespaced key has one writer. So for each time from the change on, try
  // the writes there newest first; the first that does not throw is the
  // version, and if all throw the fill wrote none (whatever this key held at
  // it is removed). A write of another field is recomputed too: it is
  // unchanged unless a later one threw, and then the version may be this
  // field's own earlier write or another field's.
  //
  // Read from the live histories: `view.entries` holds only this field's
  // entries since shortly before the change. A field of this tick still to
  // come is not in its history yet; its own pass writes after this one, as in
  // the fill. An entry the per-time cap dropped (`taHistoryMax` later ones at
  // its time) is no candidate; it can be the fill's only if all of those
  // later writes threw.
  struct Write { std::uint64_t seq; const std::deque<HistEntry>* hist; std::size_t idx; };
  std::vector<std::pair<std::int64_t, std::optional<ArgType>>> versions;
  {
    std::shared_lock<std::shared_mutex> lock(_histMutex);
    const auto symIt = _histories.find(symbol);
    if (symIt == _histories.end()) return;
    std::vector<const std::deque<HistEntry>*> writers;
    if (_cfg.atomicKeyNamespaceByField) {
      const auto f = symIt->second.find(field);
      if (f == symIt->second.end()) return;
      writers.push_back(&f->second.entries);
    } else {
      for (const auto& [name, fh] : symIt->second) writers.push_back(&fh.entries);
    }
    const auto byTime = [](const auto& v, std::int64_t x) { return v.first < x; };
    std::vector<Write> at;
    std::vector<double> window;
    for (std::size_t g = start; g < e.size(); ++g) {
      // `g` ends its time's group when the next entry is later (or none).
      if (g + 1 < e.size() && e[g + 1].first == e[g].first) continue;
      const std::int64_t t = e[g].first;
      at.clear();
      for (const auto* h : writers) {
        auto it = std::lower_bound(h->begin(), h->end(), t, byTime);
        for (; it != h->end() && it->first == t; ++it)
          at.push_back(Write{it->seq, h, static_cast<std::size_t>(it - h->begin())});
      }
      std::sort(at.begin(), at.end(),
                [](const Write& a, const Write& b) { return a.seq > b.seq; });
      std::optional<double> v;
      for (const Write& w : at) {
        const std::size_t lo = w.idx + 1 > _maxHistory ? w.idx + 1 - _maxHistory : 0;
        window.clear();
        for (std::size_t i = lo; i <= w.idx; ++i) window.push_back((*w.hist)[i].second);
        try {
          v = fn(window);
          break;
        } catch (const std::exception&) {
        }
      }
      versions.emplace_back(t, value(v));
    }
  }

  if (!versions.empty())
    _store->setDerivedAt(symbol, storedKey, versions, view.changedAtNs, deferred);
}

void Dispatcher::storeAndDeliverBuiltins(const std::string& symbol,
                                         const std::string& field,
                                         const HistoryView& view,
                                         bool elide,
                                         const std::unordered_set<std::string>* readKeys,
                                         std::int64_t eventTimeNs,
                                         BuiltinPhase phase,
                                         BuiltinResults* results,
                                         std::vector<std::shared_ptr<AsOfWatcher>>* deferred)
{
  const std::vector<double>& history = view.window;
  const bool deliverNow = phase != BuiltinPhase::Store;
  // ENC-1008. `field` is folded into the stored key only when
  // `atomicKeyNamespaceByField` is on; see the ATOMIC-KEY CONTRACT on the
  // declaration in Dispatcher.hpp for what the two states mean and what
  // flipping the flag breaks. OFF is the pre-ENC-1008 flat namespace
  // (ENC-792/M9) and must stay bit-identical to it.
  const bool nsByField = _cfg.atomicKeyNamespaceByField;
  // Built once rather than per-builtin: forEach below runs over all 56
  // registered reducers, and this is the per-tick hot path.
  const std::string nsPrefix = nsByField ? field + "." : std::string{};
  auto& fmap = FunctionMap::instance();

  // Snapshot this symbol's subscribers once. If nothing is subscribed there is
  // no listener to notify and no atomic worth materialising, so bail before
  // touching FunctionMap at all (ENC-792/M10). We must not hold
  // _listenerMutex while invoking onValue()/post() below (re-entrant
  // (un)registerListener would deadlock on the unique_lock). Until ENC-1634
  // that was bought by deep-copying the symbol's whole map here, on every
  // call; it is now the copy-on-write snapshot — one shared_ptr under the
  // shared lock — and the walk below is lock-free over an immutable map.
  const auto snap = listenerSnapshot(symbol);
  if (!snap) return;
  const FieldListeners& symListeners = *snap;
  if (symListeners.empty()) return;

  // Compute ONLY the builtins that have a subscriber for this symbol. The old
  // path recomputed all ~50 builtins (some O(N log N)) over the full history on
  // every field tick and set() each into the store regardless of subscription;
  // the subscription check now precedes the (potentially expensive) compute
  // (ENC-792/M10). Behaviour for subscribed functions is unchanged.
  fmap.forEach([&](const std::string& fnName, const Func& fn) {
    if (!fn) return;

    // Subscription gate (ENC-792/M10): skip the compute entirely when nothing
    // is listening. With namespacing on, EITHER key counts as a subscription —
    // the bare name keeps working so push behaviour does not change, and
    // `<field>.<fn>` becomes additionally subscribable.
    auto bareIt = symListeners.find(fnName);
    auto nsIt   = symListeners.end();
    std::string nsKey;
    if (nsByField) {
      nsKey = nsPrefix + fnName;
      nsIt  = symListeners.find(nsKey);
    }
    if (bareIt == symListeners.end() && nsIt == symListeners.end()) {
      return;  // not subscribed -> skip compute
    }

    // ENC-1842: the Deliver phase reuses what the Store phase computed and
    // wrote; a builtin subscribed only since then (from inside an earlier
    // delivery of this tick) is computed and written now, as it always was.
    if (phase == BuiltinPhase::Deliver && results) {
      auto it = results->find(fnName);
      if (it != results->end()) {
        if (!it->second) return;   // it threw in the Store phase
        const StreamValue derived{ symbol, *it->second, 0, eventTimeNs, 0, {}, /*warm=*/true };
        if (bareIt != symListeners.end())
          for (auto& l : bareIt->second) deliver(l, derived);
        if (nsIt != symListeners.end())
          for (auto& l : nsIt->second) deliver(l, derived);
        return;
      }
    }

    double result = 0.0;
    try {
      result = fn(history);
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Warn,
                              "Dispatcher: atomic function error",
                              { {"symbol", symbol}, {"fn", fnName},
                                {"err", ex.what()} });
      if (results) (*results)[fnName] = std::nullopt;
      // ENC-1842: a straggler still changed the versions before now; the
      // fill computed them, so recompute them (the current one is removed).
      const std::string& key = nsByField ? nsKey : fnName;
      if (_store && view.timed && view.fromIdx != static_cast<std::size_t>(-1) &&
          (!elide || (readKeys && readKeys->contains(key))))
        writeBuiltinVersions(symbol, field, key, fn, view, std::nullopt, deferred);
      return;
    }
    if (results) (*results)[fnName] = result;

    // ENC-1627: with elision on, only a declared pull read is stored. The
    // value is still computed above and still delivered below.
    const std::string& storedKey = nsByField ? nsKey : fnName;
    if (_store && (!elide || (readKeys && readKeys->contains(storedKey)))) {
      // The ONE line this ticket is about. Flat `<fn>` is a single slot shared
      // by every field of the symbol, so a second field driving the same
      // builtin destroys the first field's value. `<field>.<fn>` gives each
      // source field its own slot.
      //
      // ENC-1842 (chart-fill M6): written AS OF EVENT TIME. The current value
      // is the version at the history's newest time (an in-order tick's own).
      // A straggler changed the value as of its own time and every later one,
      // so for a key a clock reader declared a lookback on, each of those
      // versions the store keeps is recomputed over its own window — the
      // last `taHistoryMax` entries at or before it, exactly what the fill,
      // replaying in event-time order, computed there. An untimed tick writes
      // untimed, as before.
      if (!view.timed || view.entries.empty()) {
        _store->set(symbol, storedKey, result);
      } else {
        writeBuiltinVersions(symbol, field, storedKey, fn, view, result, deferred);
      }
    }

    if (!deliverNow) return;
    // Same routing rule as the raw-field path — see Dispatcher::deliver.
    const StreamValue derived{ symbol, result, 0, eventTimeNs, 0, {}, /*warm=*/true };
    const auto notify = [&](const std::vector<std::shared_ptr<INode>>& targets) {
      for (auto& listener : targets) {
        deliver(listener, derived);
      }
    };

    if (bareIt != symListeners.end()) notify(bareIt->second);
    if (nsIt   != symListeners.end()) notify(nsIt->second);
  });
}

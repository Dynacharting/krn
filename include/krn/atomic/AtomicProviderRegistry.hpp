#pragma once
#include <cstdint>
#include <string>
#include <unordered_map>
#include <functional>
#include <optional>
#include <mutex>
#include <unordered_set>

#include "krn/engine/FillDeclaration.hpp"

namespace krn {

// Minimal, thread-safe registry that lets AtomicAccessor resolve keys by namespace (prefix before first '.')
class AtomicProviderRegistry {
public:
  using ProviderFn = std::function<double(const std::string& symbol, const std::string& fullKey)>;

  // ENC-1844 (chart-fill SPEC M6, slice 4; D-g history = live). The AS-OF
  // resolve: the provider's answer as of event time `asOfEventTimeNs` (ns
  // since the epoch, always > 0). Optional; a namespace registered without
  // one is read through its `ProviderFn` exactly as before, whatever the
  // clock — and (ENC-1892) the fill walk refuses every tree that reads it,
  // whatever it declares: fillable needs both the declaration and this.
  //
  // WHEN IT IS CALLED. `AtomicAccessor` falls back to a provider when the
  // store has no value for the key. It asks as of a time only when it reads
  // the store as of a time — a bucketing clock (`BucketTime`, `Interval`)
  // declared a lookback to it — and the clock's value is timed. The time is
  // the clock's event time: a bar's own LAST event time, also when the bar is
  // re-fired for a straggler (M12). Every other read (an untimed clock, a
  // `Listener`-clocked accessor, the fill walk's warm-up probe) calls the
  // `ProviderFn`.
  //
  // WHAT A PROVIDER OWES FOR LIVE = FILL (the plugin owner's job, D-e). The
  // engine passes the time; it cannot check the answer. An as-of resolve
  // must:
  //  1. Answer from data at event times <= `asOfEventTimeNs` only, never a
  //     later one, also when that data arrived late (D-f, no look-ahead). Two
  //     events at the same time: the later arrival wins, as in the store.
  //  2. Keep its history back at least as far as the reading clock's lateness
  //     (M3): a re-fired bar asks as of a time that old. A time older than
  //     anything kept is not answered with a newer state — throw, and the
  //     read is empty (rule 3 of the store's `getAsOf`: unknown, never a
  //     newer version).
  //  3. Be a function of the data replayed only (D-o), so a fill built from
  //     L1 gives the same answer — declared with `declareFill`.
  // Known limit: a change to a provider's state re-fires no bar by itself.
  // The store's timed writes reach the clock as watched versions (ENC-1869);
  // a provider has no such path, so a bar re-reads a provider only when it is
  // re-fired for another reason (its clock's straggler, a watched store key).
  // A provider whose state can change at a past time without the clock's
  // data carrying it is therefore not live = fill, and should not declare
  // itself replayable.
  using AsOfProviderFn = std::function<double(const std::string& symbol,
                                              const std::string& fullKey,
                                              std::int64_t asOfEventTimeNs)>;

  // Tag instance — registry methods are static, so this is purely a handle for
  // EngineRegistries to expose alongside the per-instance singletons.
  static AtomicProviderRegistry& singleton() {
    static AtomicProviderRegistry s;
    return s;
  }

  // Register (or replace) a provider function for a namespace prefix.
  //
  // ENC-1764: a REPLACED provider is a different provider, so its fill
  // declaration is dropped with the old function and the namespace is
  // undeclared until `declareFill` is called again. Register, then declare.
  //
  // ENC-1874: registering also records `ns` as a PROVIDER NAMESPACE for the
  // life of the process (`wasProviderNamespace`). Nothing un-records it, so
  // once a namespace has had a provider the fill walk never again reads a key
  // under it as a raw field: with no declaration it is refused as undeclared.
  static void registerNamespace(const std::string& ns, ProviderFn fn) {
    std::lock_guard<std::mutex> lk(mx());
    map()[ns] = Resolvers{ std::move(fn), {} };
    fills().erase(ns);
    providerNamespaces().insert(ns);
  }

  // ENC-1764 — register a provider together with its fill declaration
  // (`krn/engine/FillDeclaration.hpp`), in one step. An empty `fill` leaves
  // the namespace undeclared.
  static void registerNamespace(const std::string& ns, ProviderFn fn,
                                engine::ComponentFillFn fill) {
    registerNamespace(ns, std::move(fn), AsOfProviderFn{}, std::move(fill));
  }

  // ENC-1844 — register a provider with its as-of resolve (`AsOfProviderFn`,
  // above) beside its latest-state `fn`, and its fill declaration, in one
  // step. An empty `asOf` registers a provider with no as-of resolve; an
  // empty `fill` leaves the namespace undeclared. Replacing a namespace
  // replaces both functions: a re-registration without `asOf` has none.
  // `fill` has no default on purpose: with one, `registerNamespace(ns, fn,
  // {})` would be ambiguous with the fill overload above.
  static void registerNamespace(const std::string& ns, ProviderFn fn,
                                AsOfProviderFn asOf,
                                engine::ComponentFillFn fill) {
    std::lock_guard<std::mutex> lk(mx());
    map()[ns] = Resolvers{ std::move(fn), std::move(asOf) };
    if (fill) fills()[ns] = std::move(fill);
    else      fills().erase(ns);
    providerNamespaces().insert(ns);
  }

  // Remove a namespace's provider; returns true if one was erased.
  //
  // ENC-1874: the FILL DECLARATION STAYS. A plugin withdraws its providers in
  // `stop()` (krn-common's MarketConnector calls `clear()`), and the fill
  // process registers plugins without ever starting them — but a stop must
  // not turn a tree the plugin declared unfillable into a fillable one. A
  // declaration therefore lasts as long as the registration that made it:
  // it changes only when the namespace is registered again (replace, above)
  // or `declareFill` is called again. The fill walk refuses a key under a
  // declared namespace whose provider is gone (chart-fill SPEC D-u: refuse,
  // never approximate).
  static bool unregisterNamespace(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    return map().erase(ns) > 0;
  }

  // Clear all providers. ENC-1874: fill declarations and the record of which
  // namespaces have had a provider are kept, as for `unregisterNamespace`.
  static void clear() {
    std::lock_guard<std::mutex> lk(mx());
    map().clear();
  }

  // TESTS ONLY (ENC-1874). Forget `ns` entirely: provider, fill declaration
  // and the record that it ever had a provider. Production code has no reason
  // to call it — a plugin that stops withdraws its provider, not its
  // declaration.
  static void forgetNamespaceForTest(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    map().erase(ns);
    fills().erase(ns);
    providerNamespaces().erase(ns);
  }

  // ENC-1764 — declare whether namespace `ns`'s provider is replayable and its
  // history depth. A provider is read when a value is read (SPEC §2.4 item 1;
  // since ENC-1844 as of the reading bar's event time when it registered an
  // `AsOfProviderFn`), so it is replayable only when data triggers
  // the read and its value is a function of the data replayed (D-o). A
  // provider with no declaration makes every tree that reads it unfillable.
  // ENC-1892: so does a provider declared replayable that registered no
  // `AsOfProviderFn` — the fill walk requires both, because without the as-of
  // lookup a bar reads the provider's newest state (look-ahead).
  static void declareFill(const std::string& ns, engine::ComponentFillFn fill) {
    if (!fill) return;
    std::lock_guard<std::mutex> lk(mx());
    fills()[ns] = std::move(fill);
  }
  static void declareFill(const std::string& ns, engine::FillDeclaration decl) {
    declareFill(ns, engine::ComponentFillFn{
                      [d = std::move(decl)](const util::Config&) { return d; }});
  }

  // True iff a provider is registered for namespace `ns` (no '.').
  static bool hasNamespace(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    return map().count(ns) > 0;
  }

  // ENC-1874 — true iff a provider has EVER been registered for `ns` in this
  // process, whether or not one is registered now. The fill walk uses it so a
  // withdrawn, undeclared provider is refused rather than read as raw data.
  static bool wasProviderNamespace(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    return providerNamespaces().count(ns) > 0;
  }

  // ENC-1874 — everything the fill walk needs about `ns`, read under ONE
  // lock, so a concurrent replace cannot pair one provider's declaration with
  // another provider's presence.
  struct FillView {
    engine::ComponentFillFn fill;            // empty = undeclared
    bool                    registered { false };
    bool                    everRegistered { false };
    // ENC-1892: the registered provider has an as-of resolve
    // (`AsOfProviderFn`). The walk treats a provider as fillable only when it
    // is declared replayable AND has one: without it a fill reads the
    // provider's newest state, which is look-ahead (refuse, never
    // approximate).
    bool                    hasAsOf { false };
  };
  static FillView fillView(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    FillView v;
    if (auto it = fills().find(ns); it != fills().end()) v.fill = it->second;
    v.registered     = map().count(ns) > 0;
    v.everRegistered = providerNamespaces().count(ns) > 0;
    if (auto it = map().find(ns); it != map().end())
      v.hasAsOf = static_cast<bool>(it->second.asOf);
    return v;
  }

  // A copy of `ns`'s declaration, or an empty function when there is none.
  static engine::ComponentFillFn fillDeclaration(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    auto it = fills().find(ns);
    return it == fills().end() ? engine::ComponentFillFn{} : it->second;
  }

  // Try to resolve and evaluate a key of the form "<ns>.<rest>"
  // Returns std::nullopt if no provider is found.
  static std::optional<double> tryResolve(const std::string& symbol, const std::string& key) {
    return resolve(symbol, key, 0);
  }

  // ENC-1844 — resolve as of event time `asOfEventTimeNs`: through the
  // namespace's `AsOfProviderFn` when it registered one and the time is set
  // (> 0), otherwise exactly `tryResolve`. A throw from either is a miss.
  static std::optional<double> tryResolveAsOf(const std::string& symbol, const std::string& key,
                                              std::int64_t asOfEventTimeNs) {
    return resolve(symbol, key, asOfEventTimeNs);
  }

  // ENC-1844 — true iff `ns`'s provider registered an as-of resolve.
  static bool hasAsOf(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    auto it = map().find(ns);
    return it != map().end() && static_cast<bool>(it->second.asOf);
  }

  // ENC-1575: a namespace a plugin declares PIPELINE-ONLY is written into the
  // AtomicStore but never pushed through Dispatcher::notifyListeners, so a
  // Listener bound to one of its keys would register and never fire. Listener
  // refuses such keys at construction. Independent of registerNamespace(): a
  // namespace may be flagged with or without a provider.
  //
  // `ns` is a whole namespace (no '.'); returns false, and flags nothing, for
  // an empty or dotted one.
  static bool markPipelineOnly(const std::string& ns) {
    if (ns.empty() || ns.find('.') != std::string::npos) return false;
    std::lock_guard<std::mutex> lk(mx());
    pipelineOnly().insert(ns);
    return true;
  }

  static bool unmarkPipelineOnly(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    return pipelineOnly().erase(ns) > 0;
  }

  // True iff `key` has the form "<ns>.<rest>" and <ns>, the text before the
  // FIRST '.', is exactly a flagged namespace. A key with no '.' is never
  // pipeline-only, so a flagged `ob` refuses `ob.x` but not `obsolete`.
  static bool isPipelineOnlyKey(const std::string& key) {
    auto dot = key.find('.');
    if (dot == std::string::npos) return false;
    std::lock_guard<std::mutex> lk(mx());
    return pipelineOnly().count(key.substr(0, dot)) > 0;
  }

  // ENC-1865 — a namespace a plugin declares NOT REPLAYABLE without
  // registering a provider for it: values it writes straight into the engine
  // (the AtomicStore, `Dispatcher::notifyListeners`) from state that a replay
  // would rebuild from empty. The fill walk refuses any tree that reads a key
  // under it, naming the namespace and `reason` (chart-fill SPEC §2.4 item 1:
  // refuse, never approximate). It wins over a provider's declaration for the
  // same namespace. Independent of registerNamespace() and not cleared by
  // clear(), like `markPipelineOnly`: a plugin's `stop()` clearing its
  // providers does not make its state replayable.
  //
  // `ns` is a whole namespace (no '.'); returns false, and marks nothing, for
  // an empty or dotted one. Marking again replaces the reason. Unlike
  // `isPipelineOnlyKey`, the walk also counts the bare key `ns` (no '.') as
  // under the namespace: that can only over-refuse, never miss a read.
  //
  // The mark must be made in `registerWith`, not `start()`, and whatever the
  // plugin's runtime switches say: the fill process calls only `registerWith`.
  static bool markNotReplayable(const std::string& ns, std::string reason) {
    if (ns.empty() || ns.find('.') != std::string::npos) return false;
    std::lock_guard<std::mutex> lk(mx());
    notReplayable()[ns] = std::move(reason);
    return true;
  }

  static bool unmarkNotReplayable(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    return notReplayable().erase(ns) > 0;
  }

  // The reason `ns` (a whole namespace) was marked not replayable, or nullopt.
  static std::optional<std::string> notReplayableReason(const std::string& ns) {
    std::lock_guard<std::mutex> lk(mx());
    auto it = notReplayable().find(ns);
    if (it == notReplayable().end()) return std::nullopt;
    return it->second;
  }

private:
  struct Resolvers {
    ProviderFn     fn;
    AsOfProviderFn asOf;   // ENC-1844; empty = no as-of resolve
  };

  static std::optional<double> resolve(const std::string& symbol, const std::string& key,
                                       std::int64_t asOfEventTimeNs) {
    auto dot = key.find('.');
    if (dot == std::string::npos) return std::nullopt;
    const std::string ns = key.substr(0, dot);

    // Copy the provider function under lock, then call outside lock
    // to avoid blocking all concurrent resolves while one provider executes.
    Resolvers p;
    {
      std::lock_guard<std::mutex> lk(mx());
      auto it = map().find(ns);
      if (it == map().end()) return std::nullopt;
      p = it->second;
    }
    try {
      if (asOfEventTimeNs > 0 && p.asOf) return p.asOf(symbol, key, asOfEventTimeNs);
      if (!p.fn) return std::nullopt;
      return p.fn(symbol, key);
    } catch (...) {
      return std::nullopt;
    }
  }

  static std::unordered_set<std::string>& providerNamespaces() {
    static std::unordered_set<std::string> instance;
    return instance;
  }
  static std::unordered_map<std::string, std::string>& notReplayable() {
    static std::unordered_map<std::string, std::string> instance;
    return instance;
  }
  static std::unordered_map<std::string, engine::ComponentFillFn>& fills() {
    static std::unordered_map<std::string, engine::ComponentFillFn> instance;
    return instance;
  }
  static std::unordered_set<std::string>& pipelineOnly() {
    static std::unordered_set<std::string> instance;
    return instance;
  }
  static std::unordered_map<std::string, Resolvers>& map() {
    static std::unordered_map<std::string, Resolvers> instance;
    return instance;
  }
  static std::mutex& mx() {
    static std::mutex m;
    return m;
  }
};

} // namespace krn

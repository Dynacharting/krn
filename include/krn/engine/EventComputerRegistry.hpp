#pragma once
#include <cstdint>
#include <limits>
#include <algorithm>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/util/Config.hpp"

namespace krn::engine {

// Registry of **factories** that produce per-dispatcher IEventComputer instances.
// Dispatchers call createAll() on first event of each type to get their own
// fresh set of computers — this isolates state (e.g. per-symbol TA histories)
// between dispatcher instances, which matters in tests that spin up multiple
// dispatchers.
//
// Factories receive the dispatcher's util::Config so connector-supplied
// computers (e.g. MarketTickComputer) can honor per-dispatcher tuning.
// Connectors that do not need the config can register a no-arg factory via
// the convenience overload below.
class EventComputerRegistry {
public:
  using Factory = std::function<std::unique_ptr<IEventComputer>(const util::Config&)>;

  // Tag instance — see EventTypeRegistry::singleton() for rationale.
  static EventComputerRegistry& singleton() {
    static EventComputerRegistry s;
    return s;
  }

  // Register a config-aware factory for an event type. Multiple factories per
  // type are retained in registration order. Always succeeds.
  static void registerFactory(std::string eventType, Factory factory) {
    if (!factory) return;
    std::lock_guard lk(mx());
    map()[std::move(eventType)].push_back(Entry{std::move(factory), {}, {}});
  }

  // ENC-1764 — register a factory together with its fill declaration
  // (`krn/engine/FillDeclaration.hpp`) and a name the fill walk reports it by.
  // A factory registered through either overload above is UNDECLARED, and an
  // undeclared computer makes every tree unfillable: a computer may write any
  // field of any stream, so the walk cannot rule one out of a tree.
  static void registerFactory(std::string eventType, std::string name,
                              Factory factory, ComponentFillFn fill) {
    if (!factory) return;
    std::lock_guard lk(mx());
    map()[std::move(eventType)].push_back(
        Entry{std::move(factory), std::move(name), std::move(fill)});
  }
  // Same, for a no-arg factory (the shape the reference plugin uses).
  static void registerFactory(std::string eventType, std::string name,
                              std::function<std::unique_ptr<IEventComputer>()> nullary,
                              FillDeclaration decl) {
    if (!nullary) return;
    registerFactory(std::move(eventType), std::move(name),
                    Factory{[f = std::move(nullary)](const util::Config&) { return f(); }},
                    std::move(decl));
  }
  static void registerFactory(std::string eventType, std::string name,
                              Factory factory, FillDeclaration decl) {
    registerFactory(std::move(eventType), std::move(name), std::move(factory),
                    ComponentFillFn{[d = std::move(decl)](const util::Config&) {
                      return d;
                    }});
  }

  // One row per registered factory, for the fill walk. Sorted by event type,
  // then registration order, so a report is deterministic. `fill` is empty
  // for an undeclared factory; `name` is empty when none was given.
  struct FillInfo {
    std::string     eventType;
    std::size_t     index { 0 };   // registration order within eventType
    std::string     name;
    ComponentFillFn fill;
  };
  static std::vector<FillInfo> fillDeclarations() {
    std::vector<FillInfo> out;
    {
      std::lock_guard lk(mx());
      for (auto& [type, entries] : map())
        for (std::size_t i = 0; i < entries.size(); ++i)
          out.push_back(FillInfo{type, i, entries[i].name, entries[i].fill});
    }
    std::sort(out.begin(), out.end(), [](const FillInfo& a, const FillInfo& b) {
      return a.eventType != b.eventType ? a.eventType < b.eventType
                                        : a.index < b.index;
    });
    return out;
  }

  // Convenience overload: register a no-arg factory. The dispatcher's cfg is
  // ignored. Useful for tests and computers whose construction is configless.
  static void registerFactory(std::string eventType,
                              std::function<std::unique_ptr<IEventComputer>()> nullary) {
    if (!nullary) return;
    registerFactory(std::move(eventType),
                    [f = std::move(nullary)](const util::Config&) { return f(); });
  }

  // Instantiate every registered computer for the given event type, in
  // registration order. Each call yields fresh instances. Factories receive
  // the supplied cfg (default-constructed if omitted).
  static std::vector<std::unique_ptr<IEventComputer>>
  createAll(std::string_view eventType, const util::Config& cfg = util::Config{}) {
    std::vector<Factory> factoriesCopy;
    {
      std::lock_guard lk(mx());
      auto it = map().find(std::string(eventType));
      if (it == map().end()) return {};
      factoriesCopy.reserve(it->second.size());
      for (auto& e : it->second) factoriesCopy.push_back(e.factory);
    }
    std::vector<std::unique_ptr<IEventComputer>> out;
    out.reserve(factoriesCopy.size());
    for (auto& f : factoriesCopy) {
      if (auto c = f(cfg)) out.push_back(std::move(c));
    }
    return out;
  }

  // ENC-1843: `createAll`, with each instance's `FillDeclaration::asOfWrites`
  // (false when undeclared, or when the declaration throws for `cfg`).
  // ENC-1839: and its declared warm-up depth; an undeclared or throwing
  // declaration needs "all of it" (the maximum), so its values never warm.
  // ENC-1904: and, when it declares its outputs per field
  // (`FillDeclaration::outputsDeclared`), each listed field's own depth (the
  // larger, for a field listed twice). Null when it does not: `depth` then
  // judges every value, as it judges a field missing from the map.
  using OutputNeeds = std::unordered_map<std::string, HistoryDepth>;
  struct Created {
    std::unique_ptr<IEventComputer>    computer;
    bool                               asOfWrites { false };
    HistoryDepth                       depth {};
    std::shared_ptr<const OutputNeeds> outputs {};
  };
  static std::shared_ptr<const OutputNeeds> outputNeedsOf(const FillDeclaration& d) {
    if (!d.outputsDeclared) return nullptr;
    auto m = std::make_shared<OutputNeeds>();
    for (const auto& o : d.outputDepths) {
      auto [it, fresh] = m->emplace(o.field, o.depth);
      if (!fresh) it->second = HistoryDepth::larger(it->second, o.depth);
    }
    return m;
  }
  static std::vector<Created>
  createAllDeclared(std::string_view eventType, const util::Config& cfg) {
    std::vector<Entry> entries;
    {
      std::lock_guard lk(mx());
      auto it = map().find(std::string(eventType));
      if (it == map().end()) return {};
      entries = it->second;
    }
    std::vector<Created> out;
    out.reserve(entries.size());
    for (auto& e : entries) {
      auto c = e.factory(cfg);
      if (!c) continue;
      bool asOf = false;
      HistoryDepth depth{std::numeric_limits<std::int64_t>::max(),
                         std::numeric_limits<std::uint64_t>::max()};
      std::shared_ptr<const OutputNeeds> outputs;
      if (e.fill) {
        try {
          const FillDeclaration d = e.fill(cfg);
          asOf    = d.asOfWrites;
          depth   = d.depth;
          outputs = outputNeedsOf(d);
        } catch (...) {
          asOf = false;
          depth = HistoryDepth{std::numeric_limits<std::int64_t>::max(),
                               std::numeric_limits<std::uint64_t>::max()};
          outputs.reset();
        }
      }
      out.push_back(Created{std::move(c), asOf, depth, std::move(outputs)});
    }
    return out;
  }

  static std::size_t factoryCount(std::string_view eventType) {
    std::lock_guard lk(mx());
    auto it = map().find(std::string(eventType));
    return it == map().end() ? 0 : it->second.size();
  }

  static void clear() {
    std::lock_guard lk(mx());
    map().clear();
  }

  struct Entry {
    Factory         factory;
    std::string     name;   // ENC-1764: for the fill walk's report
    ComponentFillFn fill;   // ENC-1764: empty = undeclared
  };
  using Table = std::unordered_map<std::string, std::vector<Entry>>;

  // TESTS ONLY. Swaps the whole registry for `next` and returns what was
  // there, so a test can see a known set of computers and then put the
  // process's back. `clear()` cannot do that: there is no way to restore what
  // it wiped, and other tests' factories live here for the whole binary.
  static Table exchangeForTest(Table next) {
    std::lock_guard lk(mx());
    map().swap(next);
    return next;
  }

private:
  static Table& map() {
    static Table m;
    return m;
  }
  static std::mutex& mx() {
    static std::mutex m;
    return m;
  }
};

} // namespace krn::engine

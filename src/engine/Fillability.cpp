// ENC-1764 — replayable and history-depth declarations, and the fill tree walk.
// Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1, D-o, D-p.
// The contract is in include/krn/engine/Fillability.hpp and
// include/krn/engine/FillDeclaration.hpp.
#include "krn/engine/Fillability.hpp"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <limits>
#include <map>
#include <set>
#include <string>

#include "krn/FunctionMap.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/nodes/Aggregate.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Worker.hpp"
#include "krn/util/Config.hpp"

namespace krn::engine {
namespace {

// Deeper than any request the builders accept; past it the walk refuses rather
// than recursing without bound on hostile input.
constexpr int kMaxWalkDepth = 64;

constexpr std::int64_t kNsPerMs = 1'000'000;

std::string strMember(const rapidjson::Value& v, const char* k) {
  if (!v.IsObject()) return {};
  auto it = v.FindMember(k);
  return (it != v.MemberEnd() && it->value.IsString()) ? it->value.GetString()
                                                       : std::string{};
}

// The window period exactly as the builders read it: `ms`, else `periodMs`.
// A non-positive or missing period is a build error; it declares no span.
std::int64_t periodNs(const rapidjson::Value& v) {
  for (const char* k : {"ms", "periodMs"}) {
    auto it = v.FindMember(k);
    // int64, as TreeBuilder's `periodMsOf` reads it (ENC-1898: a period is no
    // longer capped at an hour, so it may exceed an int's range).
    if (it != v.MemberEnd() && it->value.IsInt64()) {
      const std::int64_t ms = it->value.GetInt64();
      return ms > 0 && ms <= eventtime::kMaxPeriodMs ? ms * kNsPerMs : 0;
    }
  }
  return 0;
}

// A node that reads one atomic key of one stream: `field`, and an explicit
// `streamKey` when it names one (absent = the request's own stream).
FillDeclaration readsFieldOfStream(const rapidjson::Value& v) {
  auto d = FillDeclaration::replayableWith();
  if (auto f = strMember(v, "field"); !f.empty()) d.reads.push_back(f);
  if (auto s = strMember(v, "streamKey"); !s.empty()) d.streams.push_back(s);
  return d;
}

bool isPlainBuiltin(const std::string& name) {
  if (name.empty()) return false;
  try {
    (void)FunctionMap::instance().getFunction(name);
    return true;
  } catch (...) {
    return false;
  }
}

// True iff `key` names a value `Dispatcher::computeAndStoreAtomics` produces:
// a plain FunctionMap builtin under its bare name (pushed in BOTH key modes —
// namespacing moves only the store key), or `<field>.<fn>` when
// `atomicKeyNamespaceByField` is on.
bool isDispatcherBuiltinKey(const std::string& key, const util::Config& cfg) {
  if (isPlainBuiltin(key)) return true;
  if (!cfg.atomicKeyNamespaceByField) return false;
  const auto dot = key.rfind('.');
  if (dot == std::string::npos || dot == 0) return false;
  return isPlainBuiltin(key.substr(dot + 1));
}

struct Walk {
  const util::Config& cfg;
  FillAnalysis        out;

  // The planned warm-up: every span, and component (record) counts. A node's
  // count is values at its own input and is not planned (`reportsWarmup`).
  HistoryDepth planned;

  std::set<std::string> streams;
  std::set<std::string> refusedComponents;   // one refusal per component
  // ENC-1904: every atomic key a node of the tree reads (`reads`), so a
  // computer that declares its outputs per field adds only the warm-up of the
  // fields this tree reads.
  std::set<std::string> readKeys;

  // A node "holds history" when it declares a span or a count, or reports its
  // warm-up. ENC-1839: such a node must carry the warm/cold flag
  // (`tracksWarmth`); the ones that do may chain freely, because the bit on
  // each value says whether it was built from warm inputs.
  // `carriesSilence` (ENC-1902): it declares `tracksWarmth` and `reportsWarmup`.
  struct Placed { std::string type, path; bool carriesSilence{false}; };
  std::vector<Placed> historyNodes;
  std::vector<Placed> lazyNodes;
  std::vector<Placed> valueDroppers;   // ENC-1839: FillDeclaration::dropsByValue
  // ENC-1920: every atomic key read by a node below a lazily built node
  // (`buildsLazily`), with the path of its first such reader. Such a reader is
  // built mid-replay, so a computer that writes the key must answer it
  // (`FillDeclaration::answersLateReads`).
  int lazyDepth { 0 };
  std::map<std::string, std::string> lazyReads;

  void refuse(std::string culprit, std::string path, std::string reason) {
    out.refusals.push_back(
        FillRefusal{std::move(culprit), std::move(path), std::move(reason)});
  }
  void refuseComponentOnce(const std::string& culprit, const std::string& path,
                           std::string reason) {
    if (refusedComponents.insert(culprit).second)
      refuse(culprit, path, std::move(reason));
  }

  // Evaluates a component declaration, turning a throw into a refusal.
  template <class Fn, class... A>
  bool evaluate(const Fn& fn, const std::string& culprit, const std::string& path,
                FillDeclaration* d, const A&... args) {
    try {
      *d = fn(args...);
      return true;
    } catch (const std::exception& e) {
      refuse(culprit, path, std::string("its fill declaration threw: ") + e.what());
    } catch (...) {
      refuse(culprit, path, "its fill declaration threw");
    }
    return false;
  }

  // ENC-1865: a component's L1 sources join the union once it is accepted.
  // An empty name is a declaration defect: refused, never guessed at.
  bool addL1Sources(const FillDeclaration& d, const std::string& culprit,
                    const std::string& path) {
    for (const auto& s : d.l1Sources)
      if (s.empty()) {
        refuseComponentOnce(culprit, path, "it declares an empty L1 source name");
        return false;
      }
    out.l1Sources.insert(d.l1Sources.begin(), d.l1Sources.end());
    return true;
  }

  void readKey(const std::string& key, const std::string& path) {
    // ENC-1865: a key under a namespace a plugin marked not replayable. Its
    // values are written straight into the engine from state replay rebuilds
    // from empty, so no declaration of this tree can make it fillable.
    // Checked first, so the namespace is what is named, even for a key that
    // is also a field-namespaced builtin (`flow.ofi.mean`). The namespace is
    // the text before the first '.', or the whole key when it has none.
    {
      const std::string ns = key.substr(0, key.find('.'));
      if (auto why = AtomicProviderRegistry::notReplayableReason(ns)) {
        refuseComponentOnce("key prefix '" + ns + "'", path,
            "it is read as '" + key + "' and its plugin declares the prefix not "
            "replayable" + (why->empty() ? std::string() : ": " + *why));
        return;
      }
    }

    // A Dispatcher builtin is NOT a function of this tree's data. It is
    // computed only for raw fields some Listener in the PROCESS subscribes
    // (src/core/Dispatcher.cpp, the per-field loop in `ingest`), its history
    // grows only while one does, and under flat keys every subscribed field of
    // the stream overwrites one shared slot and re-notifies it. So its value
    // and its cadence depend on other requests, which replay cannot
    // reproduce. Refused (D-o: never filled approximately). The connector
    // computers that also write some of these names are judged separately.
    if (isDispatcherBuiltinKey(key, cfg)) {
      refuse("Dispatcher builtin '" + key + "'", path,
             "its value is computed only over raw fields that some Listener in "
             "the process subscribes, so it depends on requests outside this "
             "tree and replay cannot reproduce it (chart-fill SPEC D-o)");
      return;
    }

    const auto dot = key.find('.');
    // ENC-1892: a leading '.' is the EMPTY namespace, which a provider can be
    // registered under and `resolve` reads (`.x` → ns ""). It goes through the
    // same checks; with no provider ever and no declaration it is raw, below.
    if (dot == std::string::npos) return;
    const std::string ns = key.substr(0, dot);

    // ENC-1874: the provider's registration, not its presence right now,
    // decides. A plugin's `stop()` withdraws its providers but not their
    // declarations (`AtomicProviderRegistry::unregisterNamespace`), and a
    // namespace that has ever had a provider is never again read as a raw
    // field. Only a dotted key under a namespace that has had no provider and
    // carries no declaration is raw data here.
    auto view = AtomicProviderRegistry::fillView(ns);   // one locked read
    auto& fn = view.fill;
    const bool registered = view.registered;
    if (!fn && !registered && !view.everRegistered) return;

    const std::string culprit = "atomic provider '" + ns + "'";
    if (!fn) {
      refuseComponentOnce(culprit, path,
          "it is read as '" + key + "' and declares neither whether it is "
          "replayable nor its history depth; undeclared means unfillable "
          "(chart-fill SPEC §2.4 item 1)");
      return;
    }
    FillDeclaration d;
    if (!evaluate(fn, culprit, path, &d, cfg)) return;
    if (!d.replayable) {
      refuseComponentOnce(culprit, path,
          "it is read as '" + key + "' and declares itself not replayable" +
          (d.reason.empty() ? std::string() : ": " + d.reason));
      return;
    }
    // Declared replayable, but no provider is registered now: its plugin has
    // stopped (or withdrew it), so a read resolves nothing. Refused, never
    // filled with whatever that read would yield.
    if (!registered) {
      refuseComponentOnce(culprit, path,
          "it is read as '" + key + "' and its provider is not registered "
          "(its plugin withdrew it, e.g. in stop()), so a replayed read "
          "resolves nothing");
      return;
    }
    // ENC-1892: declared replayable, but registered with no as-of resolve
    // (`AtomicProviderRegistry::AsOfProviderFn`). A bar would read its newest
    // state, not its state as of the bar's event time: look-ahead. The
    // declaration alone is a convention; the as-of lookup is what makes it
    // exact. Refused, never approximated (chart-fill SPEC D-p, M6).
    if (!view.hasAsOf) {
      refuseComponentOnce(culprit, path,
          "it is read as '" + key + "' and declares itself replayable but "
          "implements no as-of lookup (AsOfProviderFn), so a replayed bar "
          "would read its newest value, not its value as of the bar's event "
          "time (look-ahead)");
      return;
    }
    if (!addL1Sources(d, culprit, path)) return;
    planned += d.depth;
  }

  // Returns true when the node is accepted and builds its sub-nodes lazily.
  bool node(const rapidjson::Value& spec, const std::string& type,
            const std::string& path) {
    const std::string culprit = "node type '" + type + "'";
    if (!NodeTypeRegistry::contains(type)) {
      refuse(culprit, path, "it is not a registered node type");
      return false;
    }
    auto fn = NodeTypeRegistry::fillDeclaration(type);
    if (!fn) {
      refuse(culprit, path,
             "it declares neither whether it is replayable nor its history "
             "depth; undeclared means unfillable (chart-fill SPEC §2.4 item 1)");
      return false;
    }
    FillDeclaration d;
    if (!evaluate(fn, culprit, path, &d, spec, cfg)) return false;
    if (!d.replayable) {
      refuse(culprit, path,
             "it declares itself not replayable" +
             (d.reason.empty() ? std::string() : ": " + d.reason));
      return false;
    }
    if (!addL1Sources(d, culprit, path)) return false;
    HistoryDepth span;
    span.spanNs = d.depth.spanNs;
    planned += span;
    if (d.reportsWarmup) out.nodesReportWarmup = true;
    const bool holdsHistory = d.reportsWarmup || d.depth.spanNs > 0 || d.depth.count > 0;
    if (holdsHistory) historyNodes.push_back({type, path});
    // ENC-1839 (D-p, M4): a history node that does not carry the warm/cold
    // flag could pass a result built from cold inputs as warm, and the region
    // evaluator keeps every warm output. Refused, never approximated.
    if (holdsHistory && !d.tracksWarmth)
      refuse(culprit, path,
             "it holds history and does not carry the warm/cold flag "
             "(FillDeclaration::tracksWarmth, StreamValue::warm), so a value it "
             "built from cold inputs could be filled as warm (chart-fill SPEC D-p, "
             "M4, ENC-1839)");
    const bool carries = d.tracksWarmth && d.reportsWarmup;
    if (d.buildsLazily) lazyNodes.push_back({type, path, carries});
    if (d.dropsByValue) valueDroppers.push_back({type, path, carries});
    for (const auto& s : d.streams) streams.insert(s);
    for (const auto& k : d.reads) {
      readKeys.insert(k);
      if (lazyDepth > 0) lazyReads.emplace(k, path);   // ENC-1920
      readKey(k, path);
    }
    return d.buildsLazily;
  }

  // Generic descent: any object with a string `type` is a node; every member
  // of every object and every element of every array is searched, so a node
  // type's sub-nodes are found wherever its JSON puts them.
  void visit(const rapidjson::Value& v, const std::string& path, int depth) {
    if (depth > kMaxWalkDepth) {
      refuse("request", path,
             "it nests deeper than " + std::to_string(kMaxWalkDepth) + " levels");
      return;
    }
    if (v.IsArray()) {
      for (rapidjson::SizeType i = 0; i < v.Size(); ++i)
        visit(v[i], path + "[" + std::to_string(i) + "]", depth + 1);
      return;
    }
    if (!v.IsObject()) return;
    bool lazy = false;
    if (auto t = v.FindMember("type"); t != v.MemberEnd() && t->value.IsString())
      lazy = node(v, t->value.GetString(), path);
    // ENC-1920: everything below a lazy builder is built lazily.
    if (lazy) ++lazyDepth;
    for (auto m = v.MemberBegin(); m != v.MemberEnd(); ++m)
      visit(m->value, path + "." + m->name.GetString(), depth + 1);
    if (lazy) --lazyDepth;
  }

  void computers() {
    for (const auto& c : EventComputerRegistry::fillDeclarations()) {
      const std::string culprit =
          c.name.empty()
            ? "event computer #" + std::to_string(c.index) + " for event type '" +
                c.eventType + "' (unnamed)"
            : "event computer '" + c.name + "' for event type '" + c.eventType + "'";
      if (!c.fill) {
        refuse(culprit, "",
               "it is registered and declares neither whether it is replayable "
               "nor its history depth; a computer may write any field of any "
               "stream, so every tree depends on it, and undeclared means "
               "unfillable (chart-fill SPEC §2.4 item 1)");
        continue;
      }
      FillDeclaration d;
      if (!evaluate(c.fill, culprit, "", &d, cfg)) continue;
      if (!d.replayable) {
        refuse(culprit, "",
               "it declares itself not replayable" +
               (d.reason.empty() ? std::string() : ": " + d.reason));
        continue;
      }
      // ENC-1843 (chart-fill SPEC M6, D-g history = live): the fill replays
      // in event-time order, so a computer that writes by arrival is exact in
      // the fill and not in live, where a late tick would leave its bar
      // different from the fill's. Refused, never approximated.
      if (!d.asOfWrites) {
        refuse(culprit, "",
               "it does not declare that it writes the store by event time "
               "(FillDeclaration::asOfWrites: ComputeContext::setAt / "
               "setVersions), so a live bar that took a late tick would differ "
               "from the fill (chart-fill SPEC M6, ENC-1843)");
        continue;
      }
      // ENC-1920 (chart-fill SPEC D-g): a lazily built child reads one of
      // this computer's keys, and the computer does not answer a read
      // declared after data started flowing. Live, the child's first read
      // finds the key only if another request happened to read it, so live
      // != fill. Refused, never approximated.
      if (!d.answersLateReads) {
        const std::pair<const std::string, std::string>* hit = nullptr;
        for (const auto& r : lazyReads) {
          bool its = !d.outputsDeclared;   // undeclared: any key may be its
          for (const auto& o : d.outputDepths)
            if (o.field == r.first) its = true;
          if (its) { hit = &r; break; }
        }
        if (hit) {
          refuse(culprit, hit->second,
                 "a lazily built node reads '" + hit->first + "', which this "
                 "computer may write, and it does not declare that it answers a "
                 "read declared after data started flowing "
                 "(FillDeclaration::answersLateReads, IEventComputer::onLateRead), "
                 "so the child's first read would depend on what other requests "
                 "read (chart-fill SPEC D-g, ENC-1920)");
          continue;
        }
      }
      if (!addL1Sources(d, culprit, "")) continue;
      if (!d.outputsDeclared) {
        // The fallback: one per-computer warm-up, applied to every tree.
        planned += d.depth;
        continue;
      }
      // ENC-1904 (chart-fill SPEC D-p): the computer declared its outputs per
      // field, completely. Only the fields this tree reads warm it up — their
      // largest need, as they are met over one stream of records — and a tree
      // that reads none of them (a raw-price tree) waits for nothing here.
      HistoryDepth need;
      bool defect = false;
      for (const auto& o : d.outputDepths) {
        if (o.field.empty()) {
          refuseComponentOnce(culprit, "", "it declares an empty output field name");
          defect = true;
          break;
        }
        if (readKeys.contains(o.field)) need = HistoryDepth::larger(need, o.depth);
      }
      if (!defect) planned += need;
    }
  }

  void finish() {
    if (streams.size() > 1) {
      std::string list;
      for (const auto& s : streams) list += (list.empty() ? "'" : ", '") + s + "'";
      refuse("request", "",
             "it reads " + std::to_string(streams.size()) + " streams (" + list +
             "), so its output depends on how their records interleave; "
             "multi-symbol interleaving is refused (chart-fill SPEC D-o)");
    }

    // ENC-1764's first interim refusal (more than one history-holding node) is
    // gone: ENC-1839 puts a warm/cold bit on every value, and every history
    // node the walk accepts carries it (`tracksWarmth`, checked in `node`).
    // A Worker after a Worker, a Worker after a window's partial first bucket,
    // a window after a cold Worker: each emits cold until the values it holds
    // are all warm, and the region evaluator keeps only warm outputs.
    //
    // ENC-1902 (the second slice): a lazy builder and a node that drops or
    // routes by value are fillable in a tree that holds history WHEN THEY
    // CARRY ITS SILENCES. A value dropped cold, or a child built cold inside
    // the replay, can leave a downstream state short of what live has with no
    // cold value to show it. The builtins mark it on the next value they pass
    // (Filter, Switch) and report it to the warm-up ledger until then, and a
    // GroupSplit reports its children's ledgers and any child built after the
    // ledger was read; the region evaluator reads the ledger at the region's
    // lower edge and after the replay's last record. Such a node declares
    // both `tracksWarmth` and `reportsWarmup`; one that does not (a plugin
    // type that drops by value and says nothing about silence) is refused.
    if (!historyNodes.empty()) {
      auto requireSilenceCarried = [&](const std::vector<Placed>& nodes, const char* what) {
        for (const auto& n : nodes)
          if (!n.carriesSilence)
            refuse("node type '" + n.type + "'", n.path,
                   std::string("it ") + what + " and this tree holds history (" +
                   historyNodes.front().type + " at " + historyNodes.front().path +
                   "), and it does not declare that it carries the silence a cold "
                   "value leaves (FillDeclaration::tracksWarmth and "
                   "reportsWarmup), so a bucket could be filled as warm while "
                   "missing values live has (chart-fill SPEC D-p, M4, ENC-1902)");
      };
      requireSilenceCarried(lazyNodes, "builds its children lazily");
      requireSilenceCarried(valueDroppers, "drops or routes values by what they are");
    }

    out.warmup = planned;
  }
};

} // namespace

FillAnalysis analyzeFill(const rapidjson::Value& request, const util::Config& cfg) {
  Walk w{cfg, {}};
  try {
    if (!request.IsObject()) {
      w.refuse("request", "", "it is not a JSON object");
      return std::move(w.out);
    }
    const std::string streamKey = strMember(request, "streamKey");
    const std::string field     = strMember(request, "field");
    if (streamKey.empty() || field.empty()) {
      w.refuse("request", "", "it has no non-empty 'streamKey' and 'field'");
      return std::move(w.out);
    }
    w.streams.insert(streamKey);

    // The head Listener `buildForRequest` builds on (streamKey, field). It is
    // not in the JSON as a node, so it is declared through the "Listener"
    // type's declaration evaluated on the request itself.
    w.node(request, "Listener", "(head)");

    // Exactly what buildForRequest builds: the first of pipeline/stages that
    // is an array, and `node`.
    for (const char* k : {"pipeline", "stages"}) {
      auto it = request.FindMember(k);
      if (it != request.MemberEnd() && it->value.IsArray()) {
        w.visit(it->value, k, 1);
        break;
      }
    }
    if (auto it = request.FindMember("node");
        it != request.MemberEnd() && it->value.IsObject())
      w.visit(it->value, "node", 1);

    w.computers();
    w.finish();
  } catch (const std::exception& e) {
    w.refuse("request", "", std::string("the fill walk failed: ") + e.what());
  } catch (...) {
    w.refuse("request", "", "the fill walk failed");
  }
  return std::move(w.out);
}

// The engine's own declarations. Every builtin node is data-driven: none reads
// a clock (`krn_nodes_no_wall_clock` gates that) and the window nodes run on
// event time (ENC-1761). Depths:
//
//   Listener                   0 — plus, through `reads`, any provider the
//                              key's namespace names. A Dispatcher builtin key
//                              is refused (see `readKey`).
//   AtomicAccessor             as Listener, and REPORTS: the store's last value
//                              of a field may be any age.
//   Interval, BucketTime,      one period of event time: the bucket straddling
//   TumblingWindow             the region's lower edge needs data from its own
//                              start (D-p, I2). TRACKS WARMTH: the first bucket
//                              and a bucket holding a cold value are cold.
//   Worker                     REPORTS, count `Worker::kMaxAccumulated`: its
//                              function runs over every value it retained.
//                              TRACKS WARMTH: cold until a full window of warm
//                              entries.
//   Pack                       REPORTS: a field's latest value may be any age.
//                              TRACKS WARMTH: a record is warm iff every joined
//                              value is.
//   AtomicAccessor             (above) TRACKS WARMTH: its clock's bit.
//   Aggregate                  REPORTS, TRACKS WARMTH (ENC-1902): a barrier
//                              completion is warm once its phase is proven
//                              from the data; a keyed tuple iff its values
//                              are. More than `kMaxPhaseArity` inputs: NOT
//                              REPLAYABLE.
//   GroupSplit, SymbolSplit    0, BUILD LAZILY, REPORTS (its children's own
//                              ledgers, and a child built after the ledger
//                              was read), TRACKS WARMTH (ENC-1902).
//   Filter, Switch             0, DROP BY VALUE, REPORTS (a cold silence not
//                              yet marked), TRACKS WARMTH (ENC-1902).
//   everything else            0: stateless, or pure wiring.
void registerBuiltinFillDeclarations() {
  NodeTypeRegistry::declareFill("Listener",
      [](const rapidjson::Value& v, const util::Config&) { return readsFieldOfStream(v); });
  NodeTypeRegistry::declareFill("AtomicAccessor",
      [](const rapidjson::Value& v, const util::Config&) {
        auto d = readsFieldOfStream(v);
        d.reportsWarmup = true;
        d.tracksWarmth  = true;   // its sample carries its clock's bit
        return d;
      });

  for (const char* t : {"Interval", "BucketTime", "TumblingWindow"})
    NodeTypeRegistry::declareFill(t,
        [](const rapidjson::Value& v, const util::Config&) {
          HistoryDepth h;
          h.spanNs = periodNs(v);
          // ENC-1839: the first bucket, and a bucket with a cold value, is cold.
          return FillDeclaration::replayableWith(h).trackingWarmth();
        });

  {
    HistoryDepth h;
    h.count = Worker::kMaxAccumulated;
    NodeTypeRegistry::declareFill("Worker",
        FillDeclaration::replayableReportingWarmup(h).trackingWarmth());
  }
  NodeTypeRegistry::declareFill("Pack",
      FillDeclaration::replayableReportingWarmup().trackingWarmth());
  // ENC-1902: the barrier's phase is proven from the data (Aggregate.hpp);
  // a keyed tuple is warm iff its values are. Wider than the phase tracker
  // covers, it is refused, never approximated.
  NodeTypeRegistry::declareFill("Aggregate",
      [](const rapidjson::Value& v, const util::Config&) {
        std::size_t arity = 0;
        if (auto it = v.FindMember("inputs"); it != v.MemberEnd() && it->value.IsArray())
          arity = it->value.Size();
        if (auto it = v.FindMember("arity"); it != v.MemberEnd() && it->value.IsUint())
          arity = std::max<std::size_t>(arity, it->value.GetUint());
        if (arity > Aggregate::kMaxPhaseArity)
          return FillDeclaration::notReplayable(
              "it joins " + std::to_string(arity) + " inputs, and its tuple "
              "barrier's phase is tracked for at most " +
              std::to_string(Aggregate::kMaxPhaseArity) + " (ENC-1902), so a "
              "replay could not tell when it pairs values as live does");
        return FillDeclaration::replayableReportingWarmup().trackingWarmth();
      });

  // ENC-1902: a child is built inside the replay; the split reports its
  // child's own ledger, and any child built after the ledger was read.
  for (const char* t : {"GroupSplit", "SymbolSplit"}) {
    auto d = FillDeclaration::replayableReportingWarmup().trackingWarmth();
    d.buildsLazily = true;
    NodeTypeRegistry::declareFill(t, d);
  }
  for (const char* t : {"VectorReducer", "Field", "Expr", "Tee", "Chain", "Ref", "Let"})
    NodeTypeRegistry::declareFill(t, FillDeclaration::replayableWith());
  // ENC-1839, ENC-1902: they decide by the value, so a cold one can be
  // dropped where live keeps it. They mark the silence on the next value
  // they pass, and report it until then (Filter.hpp, Switch.hpp).
  for (const char* t : {"Filter", "Switch"}) {
    auto d = FillDeclaration::replayableReportingWarmup().trackingWarmth();
    d.dropsByValue = true;
    NodeTypeRegistry::declareFill(t, d);
  }
}

// ---------- WarmupLedger ----------

WarmupLedger::WarmupLedger(const util::Config& cfg)
  : cfg_(std::make_unique<util::Config>(cfg)) {}

WarmupLedger::~WarmupLedger() = default;

void WarmupLedger::record(const std::string& type, const rapidjson::Value& spec,
                          const std::shared_ptr<INode>& node) {
  if (!node) return;
  auto fn = NodeTypeRegistry::fillDeclaration(type);
  bool reports = false;
  if (fn) {
    try {
      reports = fn(spec, *cfg_).reportsWarmup;
    } catch (...) {
      reports = true;   // cannot tell: track it, so it surfaces rather than passes
    }
  }
  // An undeclared type is the walk's refusal, not the ledger's to track.
  if (!reports) return;
  std::lock_guard<std::mutex> lk(mx_);
  entries_.push_back(Entry{type + "#" + std::to_string(seen_++), node});
}

WarmupLedger::Status WarmupLedger::status() const {
  std::vector<Entry> snapshot;
  {
    std::lock_guard<std::mutex> lk(mx_);
    snapshot = entries_;
  }
  Status s;
  for (const auto& e : snapshot) {
    auto n = e.node.lock();
    if (!n) continue;
    const auto r = n->warmupSatisfied();
    if (!r)       s.unreported.push_back(e.name);
    else if (!*r) s.pending.push_back(e.name);
  }
  return s;
}

std::size_t WarmupLedger::tracked() const {
  std::lock_guard<std::mutex> lk(mx_);
  return entries_.size();
}

} // namespace krn::engine

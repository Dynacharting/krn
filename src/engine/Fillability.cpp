// ENC-1764 — replayable and history-depth declarations, and the fill tree walk.
// Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1, D-o, D-p.
// The contract is in include/krn/engine/Fillability.hpp and
// include/krn/engine/FillDeclaration.hpp.
#include "krn/engine/Fillability.hpp"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <limits>
#include <set>
#include <string>

#include "krn/FunctionMap.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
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
    if (it != v.MemberEnd() && it->value.IsInt()) {
      const int ms = it->value.GetInt();
      return ms > 0 ? static_cast<std::int64_t>(ms) * kNsPerMs : 0;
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

  // Node depths are tallied apart from component depths, because a node's
  // `count` is values at ITS input, not records of the stream (see
  // `finish()`).
  HistoryDepth nodeDepth;
  HistoryDepth componentDepth;
  std::int64_t maxNodeSpanNs { 0 };

  std::set<std::string> streams;
  std::set<std::string> refusedComponents;   // one refusal per component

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

  void readKey(const std::string& key, const std::string& path) {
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
    if (dot == std::string::npos || dot == 0) return;
    const std::string ns = key.substr(0, dot);
    if (!AtomicProviderRegistry::hasNamespace(ns)) return;

    const std::string culprit = "atomic provider '" + ns + "'";
    auto fn = AtomicProviderRegistry::fillDeclaration(ns);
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
    componentDepth += d.depth;
  }

  void node(const rapidjson::Value& spec, const std::string& type,
            const std::string& path) {
    const std::string culprit = "node type '" + type + "'";
    if (!NodeTypeRegistry::contains(type)) {
      refuse(culprit, path, "it is not a registered node type");
      return;
    }
    auto fn = NodeTypeRegistry::fillDeclaration(type);
    if (!fn) {
      refuse(culprit, path,
             "it declares neither whether it is replayable nor its history "
             "depth; undeclared means unfillable (chart-fill SPEC §2.4 item 1)");
      return;
    }
    FillDeclaration d;
    if (!evaluate(fn, culprit, path, &d, spec, cfg)) return;
    if (!d.replayable) {
      refuse(culprit, path,
             "it declares itself not replayable" +
             (d.reason.empty() ? std::string() : ": " + d.reason));
      return;
    }
    nodeDepth += d.depth;
    maxNodeSpanNs = std::max(maxNodeSpanNs, d.depth.spanNs);
    for (const auto& s : d.streams) streams.insert(s);
    for (const auto& k : d.reads) readKey(k, path);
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
    if (auto t = v.FindMember("type"); t != v.MemberEnd() && t->value.IsString())
      node(v, t->value.GetString(), path);
    for (auto m = v.MemberBegin(); m != v.MemberEnd(); ++m)
      visit(m->value, path + "." + m->name.GetString(), depth + 1);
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
      componentDepth += d.depth;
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

    // A node's `count` is values at its input. Upstream of it a window node
    // may re-rate the stream to one value per bucket, so N such values can
    // span N buckets of event time, not N records. Without knowing each node
    // type's shape the walk cannot tell which counts sit below which window,
    // so it bounds every node count by the widest window in the tree as well
    // as by records. Over-warm, never short.
    HistoryDepth w = componentDepth;
    w += nodeDepth;
    if (maxNodeSpanNs > 0 && nodeDepth.count > 0) {
      HistoryDepth rerated;
      const auto kMax = std::numeric_limits<std::int64_t>::max();
      const auto c = nodeDepth.count;
      rerated.spanNs =
          (c > static_cast<std::uint64_t>(kMax / maxNodeSpanNs))
            ? kMax
            : static_cast<std::int64_t>(c) * maxNodeSpanNs;
      w += rerated;
    }
    out.warmup = w;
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
//   Listener, AtomicAccessor   0 — plus, through `reads`, any provider the
//                              key's namespace names. A Dispatcher builtin key
//                              is refused (see `readKey`).
//   Interval, BucketTime,      one period of event time: the bucket straddling
//   TumblingWindow             the region's lower edge needs data from its own
//                              start (D-p, I2).
//   Worker                     `Worker::kMaxAccumulated` values: its function
//                              runs over every value it has retained.
//   Aggregate, Pack            1 value: each emit combines the latest value of
//                              every input.
//   everything else            0: stateless, or pure wiring.
void registerBuiltinFillDeclarations() {
  NodeTypeRegistry::declareFill("Listener",
      [](const rapidjson::Value& v, const util::Config&) { return readsFieldOfStream(v); });
  NodeTypeRegistry::declareFill("AtomicAccessor",
      [](const rapidjson::Value& v, const util::Config&) { return readsFieldOfStream(v); });

  for (const char* t : {"Interval", "BucketTime", "TumblingWindow"})
    NodeTypeRegistry::declareFill(t,
        [](const rapidjson::Value& v, const util::Config&) {
          HistoryDepth h;
          h.spanNs = periodNs(v);
          return FillDeclaration::replayableWith(h);
        });

  {
    HistoryDepth h;
    h.count = Worker::kMaxAccumulated;
    NodeTypeRegistry::declareFill("Worker", FillDeclaration::replayableWith(h));
  }
  {
    HistoryDepth h;
    h.count = 1;
    NodeTypeRegistry::declareFill("Aggregate", FillDeclaration::replayableWith(h));
    NodeTypeRegistry::declareFill("Pack",      FillDeclaration::replayableWith(h));
  }

  for (const char* t : {"VectorReducer", "Field", "Expr", "Filter", "Switch", "Tee",
                        "Chain", "GroupSplit", "SymbolSplit", "Ref", "Let"})
    NodeTypeRegistry::declareFill(t, FillDeclaration::replayableWith());
}

} // namespace krn::engine

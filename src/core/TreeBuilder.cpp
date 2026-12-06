#include "krn/TreeBuilder.hpp"
#include "krn/NodeRegistry.hpp"
#include "krn/nodes/DeliveryBatch.hpp"

#include <functional>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstring>
#include <numeric>
#include <cmath>
#include <limits>
#include <mutex>
#include <set>
#include <unordered_map>

// Node types
#include "krn/nodes/Listener.hpp"
#include "krn/nodes/Aggregate.hpp"
#include "krn/nodes/GroupSplit.hpp"
#include "krn/nodes/Worker.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/Interval.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/TumblingWindow.hpp"
#include "krn/nodes/EventTimeGrid.hpp"
#include "krn/nodes/VectorReducer.hpp"
#include "krn/nodes/Tee.hpp"
#include "krn/nodes/InputPort.hpp"
#include "krn/nodes/JoinBy.hpp"
#include "krn/nodes/Pack.hpp"
#include "krn/JsonValidator.hpp"
#include "krn/nodes/Field.hpp"
#include "krn/nodes/Expr.hpp"
#include "krn/nodes/Filter.hpp"
#include "krn/nodes/Switch.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/engine/Fillability.hpp"

// Runtime deps
#include "krn/AtomicStore.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"


//
// ---------- Tiny JSON helpers (anon namespace) ----------
//
namespace {

inline const rapidjson::Value& expectObj(const rapidjson::Value& v, const char* what) {
  if (!v.IsObject())
    throw std::runtime_error(std::string("TreeBuilder: expected object for ") + what);
  return v;
}

inline const char* expectType(const rapidjson::Value& v) {
  if (!v.HasMember("type") || !v["type"].IsString())
    throw std::runtime_error("TreeBuilder: node missing 'type'");
  return v["type"].GetString();
}

// ENC-1839: an AtomicAccessor's sample is warm only when its key's value is
// (Dispatcher::derivedWarmAt). No dispatcher: no gate, so every sample is cold.
krn::AtomicAccessor::WarmGate warmGate(const krn::tree::Deps& deps) {
  const krn::Dispatcher* d = deps.dispatcher;
  if (!d) return {};
  return [d](const std::string& sym, const std::string& field, std::int64_t t) {
    return d->derivedWarmAt(sym, field, t);
  };
}

inline std::string strOr(const rapidjson::Value& v,
                         const char*             k,
                         const std::string&      def = "") {
  return (v.HasMember(k) && v[k].IsString())
           ? std::string(v[k].GetString())
           : def;
}

inline int intOr(const rapidjson::Value& v, const char* k, int def) {
  return (v.HasMember(k) && v[k].IsInt()) ? v[k].GetInt() : def;
}

inline std::size_t sizeOr(const rapidjson::Value& v, const char* k, std::size_t def) {
  return (v.HasMember(k) && v[k].IsUint())
           ? static_cast<std::size_t>(v[k].GetUint())
           : def;
}

inline bool has(const rapidjson::Value& v, const char* k) {
  return v.HasMember(k);
}

// ENC-1823 (chart-fill D-g): a window's lateness bound, DECLARED on the node.
// Absent => -1, which the node reads as "one period" (the default Nick chose,
// 2026-12-01). Present => an integer in [0, kMaxLatenessMs], else the build
// refuses it: a mistyped bound must not silently become the default.
inline std::int64_t latenessMsOf(const rapidjson::Value& v, const char* who) {
  if (!v.HasMember("latenessMs")) return -1;
  const auto& l = v["latenessMs"];
  if (!l.IsInt64() || l.GetInt64() < 0)
    throw std::runtime_error(std::string(who) +
      ": 'latenessMs' must be a non-negative integer (milliseconds of event time)");
  if (l.GetInt64() > krn::eventtime::kMaxLatenessMs)
    throw std::runtime_error(std::string(who) + ": 'latenessMs' is too large");
  return l.GetInt64();
}

// ENC-1898 (chart-fill D-y, D-r): a window's PERIOD — `ms`, else `periodMs` —
// read as an int64 for every window type and its key-flow / output-key
// declarations alike, so they cannot disagree. Missing or not an integer => 0,
// which the builders refuse as "positive ... required". There is no policy cap
// (it was one hour, which refused a 1d candle); the only bound is the
// representation limit `kMaxPeriodMs`, past which a period in ns would
// overflow int64. The builders refuse a period past it by name.
inline std::int64_t periodMsOf(const rapidjson::Value& v) {
  for (const char* k : {"ms", "periodMs"}) {
    auto it = v.FindMember(k);
    if (it != v.MemberEnd() && it->value.IsInt64()) return it->value.GetInt64();
  }
  return 0;
}

// ENC-1911 (chart-fill: declared, not hard-coded): a BucketTime's grid offset,
// DECLARED on the node as `offsetMs` — an additive shift of the epoch grid, so
// a weekly bar starts Monday with 345600000 (4 days after the epoch's
// Thursday) and Sunday with 259200000. Absent => 0, the natural epoch
// alignment, never refused (Nick, 2026-12-03). Present => an integer, any sign
// (it is the same grid modulo the period), normalized into [0, periodMs); a
// mistyped offset is refused rather than silently read as 0. `periodMs` must
// already be validated positive.
inline std::int64_t offsetMsOf(const rapidjson::Value& v, std::int64_t periodMs,
                               const char* who) {
  auto it = v.FindMember("offsetMs");
  if (it == v.MemberEnd()) return 0;
  if (!it->value.IsInt64())
    throw std::runtime_error(std::string(who) +
      ": 'offsetMs' must be an integer (milliseconds added to the epoch-aligned grid)");
  return krn::eventtime::normalizeOffsetMs(it->value.GetInt64(), periodMs);
}

// ENC-1911: only BucketTime takes a grid offset today. A window that does not
// honour one refuses it by name instead of silently bucketing on the epoch grid.
inline void refuseOffsetUnsupported(const rapidjson::Value& v, const char* who) {
  if (v.HasMember("offsetMs"))
    throw std::runtime_error(std::string(who) +
      ": 'offsetMs' is not supported (only BucketTime declares a grid offset, ENC-1911)");
}

inline void refusePeriodTooLarge(std::int64_t ms, const char* who, const char* key) {
  if (ms > krn::eventtime::kMaxPeriodMs)
    throw std::runtime_error(std::string(who) + ": '" + key + "' exceeds maximum (" +
                             std::to_string(krn::eventtime::kMaxPeriodMs) + ")");
}

// ENC-1292 / SPEC specs/2026-09-20-krn-join-correctness D1 + section 5 Q3
// (RULED) and Q6 — READ THE DECLARED JOIN KEY OF A FAN-IN NODE.
//
// Deliberately NOT written as `strOr(v, "by", "streamKey")`, which is the shape
// every other optional member here uses. `strOr` gates on `IsString()` and
// silently falls back on anything else, and a silent fallback is precisely what
// Q3 ruled against: `JsonValidator::validateTree` is an open-vocabulary walk
// that never looks at a key, so `by:"streamkey"`, `by:"origin"` and `by:12`
// would all reach this point, take the default, and return a plausible WRONG
// NUMBER with no diagnostic in either repo. Every one of them is refused, by
// name where the name matters. See include/krn/nodes/JoinBy.hpp.
//
// The empty-`outStreamKey` check is Q6's: a `by:"none"` join ignores the symbol
// and therefore has no output identity unless it is given one.
// `buildForRequest` already refuses an empty top-level `streamKey`, so this is
// reachable only via `buildTree`/`buildNode` with no default — and it is
// checked again in the node's own constructor.
// Is every character whitespace (or is it empty)? A join that emits under `" "`
// is the same silent wrong answer on the wire as one emitting under `""`.
inline bool blank(const std::string& s) {
  for (unsigned char c : s) if (!std::isspace(c)) return false;
  return true;
}

inline krn::JoinBy joinByFor(const rapidjson::Value& v,
                             const char*             nodeType,
                             const std::string&      outStreamKey) {
  if (!v.HasMember("by")) return krn::JoinBy::StreamKey;   // D1's locked default

  // A REPEATED `by` IS REFUSED, NOT RESOLVED BY POSITION (ENC-1292, found by
  // adversarial review). RapidJSON keeps every member of a duplicated key and
  // `v["by"]` returns the FIRST, so `{"by":"none","by":"typo"}` was accepted
  // while `{"by":"typo","by":"none"}` was refused — the closed vocabulary was
  // order-dependent, which is a hole in Q3's ruling rather than an application
  // of it. Counting is O(members) and runs once per fan-in at build time.
  std::size_t byCount = 0;
  for (auto m = v.MemberBegin(); m != v.MemberEnd(); ++m)
    if (m->name.IsString() && std::strcmp(m->name.GetString(), "by") == 0)
      ++byCount;
  if (byCount > 1)
    throw std::runtime_error(
      std::string(nodeType) + ": 'by' is declared more than once. A repeated "
      "key is refused rather than resolved by position — whichever copy the "
      "parser happened to return would decide the join's correlation key "
      "silently (SPEC specs/2026-09-20-krn-join-correctness section 5 Q3).");

  if (!v["by"].IsString())
    throw std::runtime_error(
      std::string(nodeType) + ": 'by' must be a string — \"streamKey\" "
      "(default, correlate per symbol) or \"none\" (correlate by port alone, "
      "the cross-symbol join)");

  const krn::JoinBy by = krn::parseJoinBy(v["by"].GetString(), nodeType);

  if (by == krn::JoinBy::None && blank(outStreamKey))
    throw std::runtime_error(
      std::string(nodeType) + ": by:\"none\" ignores the symbol, so the joined "
      "stream has no identity of its own and must inherit the request's "
      "top-level 'streamKey' — but none is in scope here. Build this node "
      "through buildForRequest (which requires a non-empty 'streamKey'), or "
      "use the default by:\"streamKey\" (SPEC "
      "specs/2026-09-20-krn-join-correctness section 5 Q6).");

  return by;
}

} // namespace

//
// ---------- A FLAT Record terminal is legal; NESTING is refused (ENC-1470) ----------
//
// WHAT IS LEGAL. A request whose terminal receives a FLAT `krn::Record` — a
// `Pack` whose every field is a scalar — builds and emits (ENC-1700; SPEC
// specs/2026-11-30-manifest-view-plan D2, D11: the record IS the bar). It is
// serialised by `util::writeArgTypeJson` as a JSON object on the ordinary
// `update` frame, with `bucketStartMs` beside it when bucketed. Pinned by
// tests/treebuilder/RecordTerminalTest.cpp and
// `ClientSessionTest.SubscribeEmitsRecordValuedTerminalOnTheWire`.
//
// WHAT IS STILL REFUSED, AT BUILD, NAMING THE PATH AND THE SHAPE:
//   1. a NESTED Record — a `Pack` field whose value is itself a Record;
//   2. an array inside a Record — a `Pack` field whose value is an array
//      (a `TumblingWindow`'s vector);
//   3. an ARRAY-VALUED terminal — a vector reaching the request's terminal.
// A `Field` projecting a nested Record out (`Pack{q: Pack{..}} -> Field q`) is
// refused by rule 1, where the nested Record is built: there is no way to make
// a nested Record for a Field to project except building one.
//
// WHY. ENC-1386 (treaty PR #20) ruled the wire shape of a multi-field value:
// one subscription, one atomic tuple, its field set declared BY NAME, every
// field a scalar lane. It chose no representation for an array or a nested
// record — both are in its rejected list. Nick's ruling (2026-12-03 vision
// call, Q84/R11, on ENC-1470): NO nesting on the wire. The wire is a flat
// flood of data and the DynaCharting view manifest decides how it is pieced
// together, so krn does not organise it beforehand. A shape with no
// representation that is let through anyway becomes a plausible wrong value
// downstream (ENC-1398, ENC-1344, ENC-1336), so it is refused here instead.
//
// WHY NARROW, NOT DELETED, NOT WIDENED. Deleting this re-admits rules 1–3
// silently. Widening it back to "no Record terminal" (ENC-1293's D7) refuses
// the flat bar, which D2 requires. Do not do either; a new representation
// (ENC-1386's successor) is what lifts a rule, one rule at a time.
//
// WHAT IT IS. A static walk of the request JSON (`shapeInto`), run before any
// node is constructed, that asks one question per point of the tree: may a
// value here be a Record, or an array, and which node made it? It knows the
// ENGINE's node types. An unknown type (a plugin's) is "neither", so a new
// type needs no change here and is never refused by it — the walk only ever
// refuses a shape it is CERTAIN an engine node builds. Its known gap is the
// same direction: a value whose shape only the runtime knows (a `Worker`'s,
// a feed field's, a plugin node's) is not refused. Per-field lane KINDS are
// deliberately not checked (ENC-1386 declared none); only the nesting is.

namespace {

// Guard for the recursive JSON walks below (`findFanInWithUpstream`,
// `declaredInputIsSelfClocked`, `shapeInto`). Mirrors
// JsonValidator::MAX_TREE_DEPTH's role: a guard, not a semantic limit — past
// it the walk gives up conservatively and `buildOne` still runs and reports
// the real error.
constexpr int kMaxShapeDepth = 64;

// What values at one point of the tree MAY be. Each is the path of the node
// that makes that shape, empty when no value here can be one.
struct ValueShape {
  std::string recordAt;   // a krn::Record (built by a `Pack`)
  std::string arrayAt;    // an array (a `TumblingWindow`'s vector)
};

// Values from either branch reach the same output.
ValueShape unite(ValueShape a, const ValueShape& b) {
  if (a.recordAt.empty()) a.recordAt = b.recordAt;
  if (a.arrayAt.empty())  a.arrayAt  = b.arrayAt;
  return a;
}

// Build-time `Let` scope, so a `Ref` resolves to the shape its binding's
// producer emits. A binding is fed what the Let is fed (`upstream`), so in one
// scope its shape is fixed: `walked` caches it, and each binding is walked at
// most once per scope however many Refs read it. Without the cache, Lets whose
// bindings each read the previous one k times cost k^n (a 2.4 KB request took
// 37 s to build; found in ENC-1470's review).
struct ShapeScope {
  const rapidjson::Value* bindings { nullptr };
  ValueShape              upstream;
  std::string             path;
  const ShapeScope*       parent   { nullptr };
  mutable std::unordered_map<const rapidjson::Value*, ValueShape> walked;
};

std::string nestedRecordMessage(const std::string& packPath, const std::string& field,
                                const ValueShape& f) {
  const bool record = !f.recordAt.empty();
  return "buildForRequest: the Pack at " + packPath + " has field '" + field +
         "' whose value is " +
         (record ? "itself a Record (built by the Pack at " + f.recordAt +
                     "): a NESTED Record"
                 : "an array (produced by the TumblingWindow at " + f.arrayAt +
                     "): an ARRAY-VALUED Record field") +
         ", which is refused. A Record on the wire is flat: one scalar per "
         "field, its field set declared by name (ENC-1386); nesting has no wire "
         "representation, and the DynaCharting view manifest, not krn, "
         "assembles flat streams into one view (ENC-1470, ruling Q84/R11)." +
         (record ? " Projecting the inner Record out with a Field does not lift "
                   "this. Put the inner fields on this Pack, or subscribe to the "
                   "inner Pack on its own."
                 : " Reduce the window to a scalar first (a VectorReducer).");
}

std::string arrayTerminalMessage(const std::string& arrayAt) {
  return "buildForRequest: this request's terminal would receive an array "
         "(produced by the TumblingWindow at " + arrayAt + "): an ARRAY-VALUED "
         "terminal, which is refused. A value on the wire is a scalar or a flat "
         "Record (ENC-1386 chose no representation for an array; ENC-1470, "
         "ruling Q84/R11). Reduce the window to a scalar before the terminal "
         "(a VectorReducer), or Pack the reductions into one flat Record.";
}

// The shape of what `spec` (at `path`) emits, given the shape of what reaches
// it. Throws on a nested Record or an array-valued Record field.
ValueShape shapeInto(const rapidjson::Value& spec, const ValueShape& upstream,
                     const ShapeScope* scope, const std::string& path, int depth) {
  if (depth > kMaxShapeDepth) return {};
  if (!spec.IsObject() || !spec.HasMember("type") || !spec["type"].IsString())
    return {};                       // malformed — buildOne throws its own error
  const std::string type = spec["type"].GetString();
  auto sub = [&](const rapidjson::Value& s, const ValueShape& in,
                 const std::string& p, const ShapeScope* sc = nullptr) {
    return shapeInto(s, in, sc ? sc : scope, p, depth + 1);
  };
  auto arrayMember = [&](const char* key) -> const rapidjson::Value* {
    auto it = spec.FindMember(key);
    return (it != spec.MemberEnd() && it->value.IsArray()) ? &it->value : nullptr;
  };

  // The one engine node that builds a Record. Each field is a declared input,
  // clocked by what reaches the Pack.
  if (type == "Pack") {
    auto it = spec.FindMember("fields");
    if (it != spec.MemberEnd() && it->value.IsObject())
      for (auto m = it->value.MemberBegin(); m != it->value.MemberEnd(); ++m) {
        const std::string name = m->name.IsString() ? m->name.GetString() : "";
        const ValueShape f = sub(m->value, upstream, path + ".fields." + name);
        if (!f.recordAt.empty() || !f.arrayAt.empty())
          throw std::runtime_error(nestedRecordMessage(path, name, f));
      }
    return ValueShape{path, ""};
  }

  // The one engine node that emits an array (vector<double> per bucket).
  if (type == "TumblingWindow") return ValueShape{"", path};

  // Pass-through: forwards the value it received.
  if (type == "Filter") return upstream;

  // Threads its stages; the last feeds downstream.
  if (type == "Chain") {
    ValueShape cur = upstream;
    if (const auto* st = arrayMember("stages"))
      for (rapidjson::SizeType i = 0; i < st->Size(); ++i)
        cur = sub((*st)[i], cur, path + ".stages[" + std::to_string(i) + "]");
    return cur;
  }

  // Every branch emits into the one downstream.
  if (type == "Tee" || type == "Switch") {
    const char* key = type == "Tee" ? "outputs" : "cases";
    ValueShape out;
    if (const auto* br = arrayMember(key))
      for (rapidjson::SizeType i = 0; i < br->Size(); ++i)
        out = unite(out, sub((*br)[i], upstream,
                             path + "." + key + "[" + std::to_string(i) + "]"));
    if (type == "Switch" && spec.HasMember("default"))
      out = unite(out, sub(spec["default"], upstream, path + ".default"));
    return out;
  }

  // Forwards its inputs' values, member by member.
  if (type == "Aggregate") {
    ValueShape out;
    if (const auto* in = arrayMember("inputs"))
      for (rapidjson::SizeType i = 0; i < in->Size(); ++i)
        out = unite(out, sub((*in)[i], upstream,
                             path + ".inputs[" + std::to_string(i) + "]"));
    return out;
  }

  // One child per group, fed the routed values.
  if (type == "GroupSplit" || type == "SymbolSplit")
    return spec.HasMember("child") ? sub(spec["child"], upstream, path + ".child")
                                   : ValueShape{};

  // A timer samples its child at the clock; the child emits its own value.
  if (type == "Interval" || type == "BucketTime")
    return spec.HasMember("child") ? sub(spec["child"], ValueShape{}, path + ".child")
                                   : ValueShape{};

  if (type == "Let") {
    ShapeScope s;
    auto it = spec.FindMember("bindings");
    s.bindings = (it != spec.MemberEnd() && it->value.IsObject()) ? &it->value : nullptr;
    s.upstream = upstream;
    s.path     = path;
    s.parent   = scope;
    // Bindings are walked only through the Refs that read them: a binding no
    // Ref reads is never built (see the Let builder), so it never emits.
    return spec.HasMember("body") ? sub(spec["body"], upstream, path + ".body", &s)
                                  : ValueShape{};
  }

  // A Ref emits what its binding's producer emits. Producers see the OUTER
  // scope only (see the Let builder), so resolve against `s->parent`.
  if (type == "Ref") {
    const std::string name = strOr(spec, "name", "");
    for (const ShapeScope* s = scope; s && !name.empty(); s = s->parent) {
      if (!s->bindings || !s->bindings->HasMember(name.c_str())) continue;
      const rapidjson::Value* producer = &(*s->bindings)[name.c_str()];
      auto hit = s->walked.find(producer);
      if (hit != s->walked.end()) return hit->second;
      ValueShape out = shapeInto(*producer, s->upstream, s->parent,
                                 s->path + ".bindings." + name, depth + 1);
      s->walked.emplace(producer, out);
      return out;
    }
    return {};
  }

  // A Listener forwards whatever reaches it AND emits its own ticks
  // (src/nodes/Listener.cpp `onValue`; `valueReachesAListener` relies on the
  // same). Heading a chain, what reaches it is the scalar the walk starts
  // from; placed after a node, that node's Record or array passes through it.
  if (type == "Listener") return upstream;

  // Everything else emits a scalar, or a value only the runtime knows
  // (AtomicAccessor, Worker, Expr, Field, VectorReducer, and every plugin
  // type). Not refused: the walk refuses only what it is certain of.
  return {};
}

} // namespace

//
// ---------- ENC-1336: a fan-in as a pipeline stage with something upstream ----------
//
// SPEC specs/2026-09-20-krn-join-correctness/SPEC.md §5 Q7 (ruled 2026-09-20 by
// ENC-1334), D5 as amended by that ruling.
//
// WHY IT EXISTS. Under D5 the chain is
//
//     Listener(streamKey, field) -> node subtree -> pipeline stages -> terminal
//
// and each arrow is a real edge. A FAN-IN breaks that arrow. Its data comes
// from its own DECLARED `inputs`; a value arriving from upstream is a CLOCK for
// those inputs and is never forwarded on — that is the §5 Q1 ruling, and
// `CompositeRoot::onValue` below is where it lives: it forwards to
// `clockTargets_` and TO NOTHING ELSE. So when a fan-in sits in the `pipeline`
// array with anything built upstream of it, that upstream's output is consumed
// and dropped. Where the fan-in's declared inputs are all `Listener`s —
// 45 of the corpus's 52 fan-in requests are that shape — `clockTargets_` is
// EMPTY and the upstream's output is discarded in total silence: no log, no
// metric, no error, and a chart that is missing a value nobody can explain.
//
// WHAT IT COSTS, MEASURED — AND IT IS NOT NOTHING. SPEC §5 Q7 says "Nothing to
// forum ... it cannot emit a fan-in pipeline stage at all". That is true of
// `Aggregate` (forum's translator always turns the edge-fanned join into the
// Request's Node) and FALSE of `Pack` and `Let`, which forum treats as
// config-driven LINEAR stages (`forum/internal/pipelinetranslate/
// config_mapping.go` `case "pack"` / `case "let"`) and `translateStage` will
// place at ANY index of the chain. Driving forum's real `Translate()` on three
// graphs produced, verbatim:
//
//   Listener->Pack->Filter->Field->Responder  (the ENC-672 demo headline)
//       -> pipeline:[Pack, Filter, Field]                      ACCEPTED here
//   Listener->Filter->Pack->Field->Responder
//       -> pipeline:[Filter, Pack, Field]                      REFUSED here
//   Listener->{2 accessors}->Aggregate->Pack->Field->Responder
//       -> node:Aggregate + pipeline:[Pack, Field]             REFUSED here
//
// So forum CAN author both refused shapes, and this refusal stops them
// building. Measured at the pre-change commit `b273278`, all three emit the
// IDENTICAL sequence — the Pack's own record, projected — because the upstream
// half really is thrown away: deleting the `Filter`/`Aggregate` changes
// nothing. That is the defect, not a cost of removing it. But the honest
// statement is "two shapes forum can emit stop building", not "nothing to
// forum", and the first ACCEPTED row above is why the accept half must not be
// widened by one condition: it is forum's flagship graph.
//
// WHY IT IS A BUILD-TIME REFUSAL AND NOT A DOCUMENTED BEHAVIOUR. **0 of the 272
// `tests/treebuilder/corpus_requests.json` entries have a fan-in in a pipeline
// stage** (all 52 `Aggregate`s are under `node`; the corpus contains no `Pack`
// and no `Let` — its only pipeline stage type at all is `Worker`, 104 uses). So
// no corpus count, no build smoke test and no value assertion goes red on the
// day someone first authors the shape. That is exactly D7/ENC-1293's argument,
// made by the same evidence, and it reaches the same verdict: convert a silent
// drop into a loud build error. A refusal can be lifted if a use appears; a
// silent discard that ships becomes behaviour someone depends on.
//
// THE ONE ACCEPTED PLACEMENT IS NOT AN EXCEPTION — IT IS §5 Q1. A fan-in as the
// FIRST element of `pipeline`/`stages` in a request with NO `node` key has the
// head `Listener` as its upstream and nothing else, because `midHead` starts at
// `terminal` either way: that is bit-for-bit the wiring the same fan-in gets
// under `node` with no pipeline, which §5 Q1 already ruled correct. Refusing it
// would refuse a shape semantically identical to the blessed one and would
// break requests that work today — `RecordTerminalTest`'s
// `Pack -> Field -> Responder` and `ClientSessionTest`'s
// `SubscribeAcceptsPackFieldResponder` are both written in exactly that form.
//
// RECURSIVE SINCE ENC-1344, AND KEYED ON A PROPERTY RATHER THAN A TYPE NAME
// (SPEC §5 Q7, Corrections C13.3 / C13.5).
//
// ENC-1336 scoped this check non-recursive and said so out loud; its refuter
// then measured that the premise behind the scoping was false. SPEC §5 Q7 said
// "today no builder reachable from a pipeline stage takes a sub-node that could
// hold a fan-in except a fan-in's own `inputs`, so the question is currently
// empty." **That was false.** `Chain`'s builder ends `return curDown;` — it
// hands back its inner builder's head verbatim — so
// `node:Worker{last}` + `pipeline:[Chain{stages:[Aggregate{ask, bid}]}]` made
// the STAGE HEAD literally a `CompositeRoot`, built without refusal, and
// discarded the `node`'s output exactly as the un-wrapped shape did.
// Reproduced identically through `Tee`.
//
// THE ENUMERATION, which is what ENC-1344 owes and what a longer
// `isFanInType` list can never substitute for. All 19 registered node names,
// classified by ONE question: when a value arrives at this builder's built
// head, which sub-JSON does that value reach?
//
//   builder          sub-JSON built     on the UPSTREAM VALUE's path?
//   ───────────────────────────────────────────────────────────────────────
//   Aggregate        inputs[]           it IS the fan-in — stop and judge
//   Pack             fields{}           it IS the fan-in — stop and judge
//   Let              bindings{}, body   it IS the fan-in — stop and judge
//   Chain            stages[]           YES. The head IS stages[0]'s head
//                                       (`return curDown;`) — the pass-through
//                                       property. AND every later stage has
//                                       stages[i-1] built directly upstream of
//                                       it, inside the Chain, unconditionally.
//   Tee              outputs[]          YES — `Tee::onValue` pushes the value
//                                       into EVERY output head. Note `Tee` is
//                                       NOT a fan-in and builds no
//                                       `CompositeRoot`; it reproduces the gap
//                                       by forwarding INTO one. That is why
//                                       "the head is a CompositeRoot" is not
//                                       the whole property.
//   Switch           cases[], default   YES — `Switch::onValue` routes the
//                                       value into one branch head.
//   GroupSplit       child              YES — routes the value per group key
//                                       (the child is built lazily, per key,
//                                       but from the same JSON).
//   SymbolSplit      child              YES — legacy alias, same builder.
//   Interval         child              NO. The upstream value only moves the
//   BucketTime       child              node's event-time clock (ENC-1761); the
//                                       child receives the PULSES, which are a
//                                       clock, so the child is entered in the
//                                       clock-only disposition, not the
//                                       has-upstream one.
//   Listener         —                  no sub-node
//   TumblingWindow   —                  no sub-node
//   VectorReducer    —                  no sub-node
//   AtomicAccessor   —                  no sub-node
//   Worker           —                  no sub-node
//   Field            —                  no sub-node
//   Expr             —                  no sub-node (`expr` is an expression)
//   Filter           —                  no sub-node (`when` is an expression)
//   Ref              —                  no sub-node. It returns a `RefStub`
//                                       whose `onValue` is a no-op, so a `Ref`
//                                       reached from upstream drops that value
//                                       too — a DIFFERENT defect (it discards
//                                       without any fan-in involved) and NOT
//                                       widened into here. Filed separately
//                                       rather than smuggled in.
//
// So the implemented property is not "this stage's built head is a
// `CompositeRoot`" — that catches `Chain` and misses `Tee`, `Switch` and
// `GroupSplit`, which return their own node and still hand the upstream value
// straight into one. It is:
//
//     A FAN-IN IS REFUSED WHEREVER A VALUE-PRODUCING NODE IS BUILT DIRECTLY
//     UPSTREAM OF IT ON THE COMPOSED CHAIN, HOWEVER MANY WRAPPERS DEEP.
//
// `hasUpstream` below carries exactly that, and it is FALSE at the three
// clock-only positions: the `node` subtree's own head, `pipeline[0]` of a
// request with no `node`, and a timer's `child`. There the only thing upstream
// is the head `Listener` (or the timer), which §5 Q1 already ruled is a CLOCK
// and not a data source. THE ONE ACCEPTED PLACEMENT IS THEREFORE UNCHANGED,
// which is why `Pack` at `pipeline[0]` with no `node` — forum's flagship
// ENC-672 graph — still builds and still emits.
//
// SCOPE OF THE WIDENING, MEASURED, BOTH HALVES.
//   * Corpus: 0 of 272 entries change verdict. The corpus contains no `Chain`,
//     `Tee`, `Switch`, `Pack` or `Let` at all — its node vocabulary is
//     `Worker` 161, `AtomicAccessor` 119, `Listener` 94, `Aggregate` 52,
//     `Interval` 24, `SymbolSplit` 10 — and its only pipeline stage type is
//     `Worker`. `NoCheckedInCorpusRequestIsRefusedForFanInPlacement` is the
//     standing gate on that, and it is the instrument for the accept half.
//   * forum: UNREACHABLE. forum's stage vocabulary is the 13 `case` labels in
//     `translateStage`, and there is no `chain` and no `tee` kind anywhere in
//     it (ENC-1343, Corrections C13.2). The un-wrapped shapes forum DOES emit
//     (C13.2 / ENC-1383) are unaffected — they were already refused.
//
// So this closes a LATENT gap before anything depends on it; it is not a live
// bug being fixed, and it must not be reported as one. Being corpus-invisible
// AND forum-invisible is also why `FanInWrappedInAChainIsRefused` is the only
// thing that will ever go red on it — which is precisely why it is a test and
// not a note.
//
namespace {

// The node types whose builders construct a `CompositeRoot` — the fan-ins.
// These are exactly the three `std::make_shared<CompositeRoot>(...)` sites in
// the registrations at the bottom of this file: "Aggregate", "Pack", "Let".
//
// ADDING A FAN-IN? Add its type name here in the SAME commit that registers it.
// `FanInAsAPipelineStageUnderANodeIsRefused_AllThreeTypes` in
// tests/treebuilder/ComposedChainTest.cpp gates all three names that exist
// today. It CANNOT gate the absence of a fourth, and neither can the corpus
// (see the 0-of-272 note above) — a fan-in registered without being listed here
// goes back to discarding its upstream in silence, and nothing goes red. That
// unclosable gap is why this paragraph is a warning rather than a cross-ref.
//
// ENC-1344 NOTE: this list is still hand-maintained, and that is unchanged and
// still the weak point. What ENC-1344 removed is the OTHER hand-maintained
// thing — the assumption that a stage's own `type` string is the fan-in's
// name. `findFanInWithUpstream` below resolves the stage's head through every
// builder that forwards the upstream value into a sub-node, so adding a
// `Chain`-like or `Tee`-like WRAPPER no longer needs a change here. Adding a
// FAN-IN still does.
bool isFanInType(const std::string& type) {
  return type == "Aggregate" || type == "Pack" || type == "Let";
}

// Where the recursion found a fan-in that has a value-producing node built
// directly upstream of it. `path` is the JSON path from the request root, so a
// nested culprit reports `pipeline[0].stages[0]` rather than `pipeline[0]` —
// naming the stage and not the wrapper is half the diagnosis.
struct FanInPlacement {
  // "Aggregate" | "Pack" | "Let" — or "Ref" (ENC-1398). The first three DISCARD
  // an upstream value by handing it to a `CompositeRoot`; a `Ref` discards it
  // because its head is a `RefStub` whose `onValue` is a no-op. Same condition,
  // same traversal, different mechanism — and deliberately NOT folded into
  // `isFanInType`, which would make the message say "fan-in" about a node that
  // joins nothing.
  std::string type;
  std::string path;     // "pipeline[1]", "node.stages[1]", "pipeline[0].outputs[0]"
  std::string reason;   // what is built upstream of it, in words
};

// See the long comment above for the enumeration this implements and for what
// `hasUpstream == false` means (a CLOCK, not a data source — §5 Q1).
//
// Returns true and fills `*out` on the FIRST culprit found; the traversal is
// pre-order and left-to-right, so the reported path is the outermost/earliest
// one, which is the one whose fix subsumes the others.
bool findFanInWithUpstream(const rapidjson::Value& spec,
                           bool                    hasUpstream,
                           const std::string&      path,
                           const std::string&      reason,
                           int                     depth,
                           FanInPlacement*         out) {
  // CONSERVATIVE DIRECTION, and it is the opposite of
  // `declaredInputIsSelfClocked`'s on purpose: there, "cannot tell" had to
  // reproduce the pre-change behaviour; here, "cannot tell" must not
  // manufacture a refusal for a request nothing has tried to build yet. A
  // 64-deep request is rejected by the builders themselves.
  if (depth > kMaxShapeDepth) return false;
  if (!spec.IsObject() || !spec.HasMember("type") || !spec["type"].IsString())
    return false;               // malformed — buildOne throws its own error
  const std::string type = spec["type"].GetString();

  const auto descend = [&](const rapidjson::Value& child, bool up,
                           const std::string& p, const std::string& r) {
    return findFanInWithUpstream(child, up, p, r, depth + 1, out);
  };

  // ENC-1398 — a `Ref` reached FROM upstream drops that value in silence.
  //
  // `Ref` has no local upstream by design: its binding's producer feeds the
  // Ref's DOWNSTREAM directly via a `Tee`, and the builder returns a `RefStub`
  // whose `onValue` is an empty no-op purely to satisfy "every buildOne returns
  // an INode". That is correct where a `Ref` is a join member or a chain HEAD.
  // Put one where it does receive an upstream value and the value is discarded
  // with no log, no metric and no error.
  //
  // MEASURED, not assumed (the ticket's "establish first"):
  //   * `Let{bindings:{p:Listener}, body:Chain{stages:[Expr{value*10}, Ref{p}]}}`
  //     builds today with no refusal, and on one price=4 event the terminal
  //     receives **4, not 40** — the Expr's output went into `RefStub::onValue`
  //     and the binding's own `Tee` delivered the raw value in its place. So the
  //     symptom is a PLAUSIBLE WRONG NUMBER, not a missing one, which is why it
  //     has to be a build-time refusal and not a warning.
  //   * Corpus: invisible. 0 of 272 entries contain `Chain`, `Tee`, `Switch`,
  //     `GroupSplit`, `Ref` or `Let` at all.
  //   * forum: REACHABLE, contrary to this ticket's premise that it is
  //     forum-invisible. `translateStage`
  //     (`forum/internal/pipelinetranslate/config_mapping.go`) does carry
  //     `case "let"`, `case "ref"` and `case "switch"`, and `Let.body` /
  //     `Switch.cases` are passed through by `requireRaw` **unvalidated**, so
  //     the whole node vocabulary reaches krn through them — `Chain` included,
  //     despite there being no `case "chain"`. The absence of a case label is
  //     not the absence of a path.
  //
  // WHY REFUSE RATHER THAN FORWARD. Forwarding `RefStub::onValue` to the Ref's
  // downstream would DOUBLE-DELIVER: the binding's `Tee` already delivers there,
  // so the terminal would see both 4 and 40 and nothing decides which is meant.
  // Refusal is the conservative move and matches the two rulings next door
  // (ENC-1336, ENC-1344).
  if (type == "Ref") {
    if (hasUpstream) {
      out->type   = "Ref";
      out->path   = path;
      out->reason = reason;
      return true;
    }
    return false;   // the accepted placement: a join member, or a chain head
  }

  if (isFanInType(type)) {
    if (hasUpstream) {
      out->type   = type;
      out->path   = path;
      out->reason = reason;
      return true;
    }
    // The ACCEPTED placement (§5 Q1): the only thing upstream is a clock.
    //
    // Its declared sub-JSON is NOT on that clock's value path in the sense
    // this rule polices — each entry is built terminating in its own
    // `InputPort` (or, for `Let`, in a `Ref` consumer) and is a join member,
    // which is legitimate. But each entry is itself a composed chain and can
    // hold this same defect INTERNALLY, entered from the same clock-only
    // disposition — so the recursion continues with `hasUpstream = false`.
    if (type == "Aggregate") {
      if (spec.HasMember("inputs") && spec["inputs"].IsArray()) {
        const auto arr = spec["inputs"].GetArray();
        for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
          if (descend(arr[i], false,
                      path + ".inputs[" + std::to_string(i) + "]", reason))
            return true;
      }
    } else if (type == "Pack") {
      if (spec.HasMember("fields") && spec["fields"].IsObject())
        for (auto m = spec["fields"].MemberBegin();
             m != spec["fields"].MemberEnd(); ++m)
          if (descend(m->value, false,
                      path + ".fields." + m->name.GetString(), reason))
            return true;
    } else {  // "Let"
      if (spec.HasMember("bindings") && spec["bindings"].IsObject())
        for (auto m = spec["bindings"].MemberBegin();
             m != spec["bindings"].MemberEnd(); ++m)
          if (descend(m->value, false,
                      path + ".bindings." + m->name.GetString(), reason))
            return true;
      if (spec.HasMember("body") &&
          descend(spec["body"], false, path + ".body", reason))
        return true;
    }
    return false;
  }

  // `Chain` — the pass-through builder. Its head is stages[0]'s head verbatim,
  // so stages[0] inherits the Chain's own disposition. Every LATER stage has
  // stages[i-1] built directly upstream of it inside the Chain, which is this
  // rule's defect regardless of where the Chain itself sits.
  if (type == "Chain") {
    if (!spec.HasMember("stages") || !spec["stages"].IsArray()) return false;
    const auto arr = spec["stages"].GetArray();
    for (rapidjson::SizeType i = 0; i < arr.Size(); ++i) {
      const std::string p = path + ".stages[" + std::to_string(i) + "]";
      if (i == 0) {
        if (descend(arr[i], hasUpstream, p, reason)) return true;
      } else {
        const std::string r =
          "it is stages[" + std::to_string(i) + "] of the 'Chain' at " + path +
          ", and that Chain's stages[" + std::to_string(i - 1) + "] precedes it"
          " and would be built directly upstream of it";
        if (descend(arr[i], true, p, r)) return true;
      }
    }
    return false;
  }

  // `Tee` and `Switch` fan the SAME incoming value into every branch head, so
  // each branch inherits the wrapper's own disposition. Neither builds a
  // `CompositeRoot`; both can hand the value into one.
  if (type == "Tee") {
    if (!spec.HasMember("outputs") || !spec["outputs"].IsArray()) return false;
    const auto arr = spec["outputs"].GetArray();
    for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
      if (descend(arr[i], hasUpstream,
                  path + ".outputs[" + std::to_string(i) + "]", reason))
        return true;
    return false;
  }
  if (type == "Switch") {
    if (spec.HasMember("cases") && spec["cases"].IsArray()) {
      const auto arr = spec["cases"].GetArray();
      for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
        if (descend(arr[i], hasUpstream,
                    path + ".cases[" + std::to_string(i) + "]", reason))
          return true;
    }
    if (spec.HasMember("default") &&
        descend(spec["default"], hasUpstream, path + ".default", reason))
      return true;
    return false;
  }

  // `GroupSplit` / `SymbolSplit` route the incoming value to a per-key child
  // built from this same JSON, so the child inherits the disposition too.
  if (type == "GroupSplit" || type == "SymbolSplit") {
    if (spec.HasMember("child") &&
        descend(spec["child"], hasUpstream, path + ".child", reason))
      return true;
    return false;
  }

  // `Interval` / `BucketTime` consume their upstream's value as a CLOCK (its
  // event time, ENC-1761) and never forward it: the child receives only the
  // pulses they make. A pulse is a clock, so enter the child with
  // `hasUpstream = false`, which is what makes `Interval{child:Aggregate}` the
  // blessed shape it is.
  if (type == "Interval" || type == "BucketTime") {
    if (spec.HasMember("child") &&
        descend(spec["child"], false, path + ".child", reason))
      return true;
    return false;
  }

  return false;   // every remaining registered type builds no sub-node
}

std::string fanInPipelineStageMessage(const FanInPlacement& f,
                                      const char*           key,
                                      const std::string&    stagePath) {
  const std::string& where   = f.path;
  const std::string& because = f.reason;
  const std::string  type    = f.type;

  // Reached through a wrapper rather than being the stage itself. Say so, or
  // the reader goes looking for an `Aggregate` at `pipeline[0]` and finds a
  // `Chain`.
  const std::string nested =
    (f.path == stagePath)
      ? std::string()
      : std::string(" NOTE: the ") + (type == "Ref" ? "'Ref'" : "fan-in") +
        " is NOT the stage itself — it sits inside it at the"
        " path above. 'Chain' returns its FIRST stage's head verbatim, and"
        " 'Tee', 'Switch' and 'GroupSplit' forward each incoming value into"
        " every branch, so wrapping it in one of them does not put"
        " anything between the upstream and it; it only hides it"
        " (ENC-1344).";

  // ENC-1398 — a `Ref` is not a fan-in and must not be described as one. It
  // joins nothing; it DISCARDS, because its head is a `RefStub` whose `onValue`
  // is a no-op. The failure is also worse than the fan-in's: the binding's own
  // `Tee` delivers the raw bound value to the Ref's downstream in place of the
  // upstream's, so the terminal receives a PLAUSIBLE WRONG NUMBER rather than
  // nothing at all.
  if (type == "Ref") {
    return "buildForRequest: node type 'Ref' appears as " + where + " of this"
           " request with something upstream of it in the composed chain: " +
           because + ". That is rejected at build time. A 'Ref' has no local"
           " upstream by design — the binding it names is produced elsewhere and"
           " fed to this Ref's DOWNSTREAM directly, so the Ref's own head is a"
           " no-op stub. A value arriving from upstream is therefore DISCARDED"
           " with no log, no metric and no error, and because the binding keeps"
           " delivering its own value to the same downstream, the terminal"
           " receives a PLAUSIBLE WRONG NUMBER rather than nothing: measured on"
           " Let{bindings:{p:Listener}, body:Chain{stages:[Expr{value*10},"
           " Ref{p}]}}, one price=4 event yields 4 at the terminal, not 40 —"
           " the Expr's output vanishes silently. THE FIX: a 'Ref' belongs where"
           " it has no upstream — as stages[0] of a 'Chain', as a branch head"
           " under 'Tee'/'Switch'/'GroupSplit', or as a declared input of a"
           " fan-in, which are the placements that make named reuse work. If you"
           " meant to transform the bound value, put the transform AFTER the Ref"
           " (Chain{stages:[Ref{p}, Expr{...}]}), not before it. Forwarding the"
           " upstream instead of refusing was considered and rejected: the"
           " binding's own fan-out already delivers to this downstream, so"
           " forwarding would DOUBLE-DELIVER and nothing decides which value is"
           " meant. See specs/2026-09-20-krn-join-correctness/SPEC.md section 5"
           " Q7; found by ENC-1344's builder enumeration, filed as ENC-1398." +
           nested;
  }

  return "buildForRequest: node type '" + type + "' is a FAN-IN and it appears"
         " as " + where + " of this request, with something upstream of it in"
         " the composed chain: " + because + ". That is rejected at build time."
         " A fan-in takes its data from its own declared inputs; a value"
         " arriving from upstream is delivered as a CLOCK for those inputs,"
         " never as a join member (SPEC section 5 Q1), so this stage is a break"
         " in the chain and not a link in it. For 'Aggregate' and 'Pack' the"
         " upstream's output never reaches this stage's downstream at all, and"
         " where the declared inputs each carry their own Listener the"
         " forwarding set is EMPTY and that output is discarded entirely, with"
         " no log, no metric and no error — a chart missing a value with no"
         " diagnostic in either repo. ('Let' is the one shape where a clock"
         " reaching a body that carries no Listener is forwarded on; it is"
         " refused here too because this rule is structural rather than a"
         " per-shape audit.) THE FIX: move the"
         " fan-in to 'node' position. The composed chain is"
         " Listener(streamKey, field) -> node subtree -> pipeline stages ->"
         " terminal, so a fan-in under 'node' is clocked by the head Listener"
         " and its output flows THROUGH every pipeline stage instead of being"
         " thrown away; anything you had upstream of it belongs either inside"
         " one of the fan-in's own inputs, where it is a real join member, or"
         " downstream of it as a later pipeline stage. The ONE accepted"
         " placement in the pipeline is as " + std::string(key) + "[0] of a"
         " request with NO 'node' key — there the fan-in's upstream is the head"
         " Listener itself, which is the same wiring it gets under 'node'. See"
         " specs/2026-09-20-krn-join-correctness/SPEC.md section 5 Q7 and D5"
         " (ENC-1336), and Corrections C13 (ENC-1344) for the nested form." +
         nested;
}

} // namespace

//
// ---------- CompositeRoot: fan-out root for many inputs ----------
//
// ENC-1290 / SPEC specs/2026-09-20-krn-join-correctness D5, section 5 Q1
// (ruled 2026-09-20 by ENC-1317, then corrected by that ticket's adversarial
// review — Corrections C4.0).
//
// THE OUTER `Listener(streamKey, field)` IS A CLOCK, NOT A DATA SOURCE.
// A request carrying `node` always builds a head Listener (`buildForRequest`
// throws without `streamKey`/`field`), and for a FAN-IN node that Listener is
// not one of the join's members — the members are the node's own declared
// `inputs`. So the head Listener's value must never enter the join's buffer;
// it exists to *clock* inputs that have no clock of their own.
//
// `clockTargets_` is that set, and `onValue` forwards to it AND TO NOTHING
// ELSE. It is filled by each fan-in builder from its DECLARED INPUT HEADS
// only, and only from those whose declared subtree contains no `Listener`
// (see `declaredInputIsSelfClocked`).
//
// `roots_` IS NOT THAT SET, AND MUST NEVER BE USED AS ONE. It is a lifecycle
// list: every fan-in builder appends the fan-in node ITSELF to it (`agg`,
// `pack`, the `Tee`s and the body head below), because Listeners hold only a
// weak_ptr to their downstream. Forwarding the clock to `roots_` — or to "the
// roots that are not Dispatcher-subscribed", which was the rule's first and
// retracted wording — pushes the clock's value straight into
// `Aggregate::onValue` -> `buf_[sv.symbol]` AS A JOIN MEMBER, manufacturing
// SPEC section 1.1 defect 2 inside the builder. `ClockIsNeverAJoinMember` in
// tests/treebuilder/ComposedChainTest.cpp is the gate on that.
//
// SCOPE. Only the three fan-in builders construct a CompositeRoot. A
// single-input transform node (Worker, AtomicAccessor, Interval, GroupSplit)
// is returned as its own head and is wired to the head Listener directly, so
// for it the outer Listener IS the data source — today and after D5. All 162
// `node`-only corpus requests are in that second category and none of them
// builds a CompositeRoot; nothing here touches them.
//
namespace {

class CompositeRoot final : public krn::INode {
public:
  CompositeRoot(std::vector<std::shared_ptr<krn::INode>> roots,
                std::vector<std::weak_ptr<krn::INode>>   clockTargets)
    : roots_(std::move(roots)), clockTargets_(std::move(clockTargets)) {
    // ENC-1335. Decided once, at construction, while every target is still
    // held alive by `roots_` — the hot path must not walk weak_ptrs to answer
    // a predicate. `clockTargets_` is immutable after construction, so the
    // answer cannot go stale.
    for (const auto& w : clockTargets_) {
      if (auto t = w.lock()) {
        // ENC-1850: only the clock targets are handed the clock value, so
        // only they can read behind it.
        if (t->readsBehindClock()) anyTargetReadsBehindClock_ = true;
        if (t->samplesAtClock()) {
          anyTargetSamplesAtClock_ = true;
          // ENC-1761: a bound target that is itself a timer makes this hop
          // advance a clock on bind — an enclosing timer must refuse it.
          if (t->bindAdvancesClock()) anyBoundTargetAdvancesClock_ = true;
        }
      }
    }
  }

  bool bindAdvancesClock() const noexcept override {
    return anyBoundTargetAdvancesClock_;
  }
  bool readsBehindClock() const noexcept override {
    return anyTargetReadsBehindClock_;
  }
  // ENC-1854: the clock goes only to inputs whose builder already marked what
  // it makes them hand on; nothing reaches the fan-in's downstream directly.
  bool withholdsValue() const noexcept override { return true; }

  // ENC-1764: a fan-in (`Aggregate`, `Pack`) is built behind this node, so it
  // is what the warm-up ledger records under the fan-in's type. Satisfied
  // only when every root that reports is; `nullopt` when none reports.
  std::optional<bool> warmupSatisfied() const noexcept override {
    if (stopping_.load(std::memory_order_acquire)) return std::nullopt;
    std::optional<bool> out;
    for (const auto& r : roots_) {
      if (!r) continue;
      const auto s = r->warmupSatisfied();
      if (!s) continue;
      if (!*s) return false;
      out = true;
    }
    return out;
  }

  void onValue(const krn::StreamValue& sv) override {
    // The clock tick. Empty for every fan-in whose inputs are all Listeners
    // (45 of the 52 `node`+`pipeline` corpus entries), which is exactly the
    // pre-ENC-1290 no-op.
    if (stopping_.load(std::memory_order_acquire)) return;
    // ENC-1939: this is a fan-out of one value to every input head (a Pack
    // whose fields each own a window), so it is one update to a join below.
    krn::DeliveryBatch batch;
    for (const auto& w : clockTargets_) {
      // `clockTargets_` is immutable after construction, so no lock is needed
      // here; the strong refs live in `roots_`, and locking the weak_ptr keeps
      // the target alive for the duration of the call even if shutdown() is
      // concurrently clearing `roots_`.
      if (auto t = w.lock()) t->onValue(sv);
    }
  }

  // ENC-1335 — FORWARD THE BIND, BECAUSE THIS NODE IS A CLOCK HOP AND NOTHING
  // ELSE.
  //
  // `onValue` above is a pure fan-out: it computes nothing, buffers nothing and
  // drops nothing, so "sample as of this clock tick" means the same thing on
  // either side of it. That is precisely the condition `INode::samplesAtClock`
  // requires before a bind may be forwarded, and it is why a `Worker` or a
  // `Filter` may NOT forward one.
  //
  // This is the 7 pull-only fan-ins (corpus ids 111-115, 192, 200), whose
  // declared inputs are `AtomicAccessor`s and whose join ENC-1290 clocked into
  // life for the first time. Without this they would read two ports' samples at
  // two unrelated moments and join them — a mismatched tuple built out of the
  // same race, in the one shape where the defect also corrupts the pairing.
  //
  // The 45 all-`Listener` fan-ins have an EMPTY `clockTargets_`, so
  // `anyTargetSamplesAtClock_` is false and this whole path is unreachable for
  // them; they keep `onValue` exactly as it is.
  bool samplesAtClock() const noexcept override {
    return anyTargetSamplesAtClock_;
  }

  // ENC-1841: a clock hop binds its targets at the clock's event time, so the
  // clock's lookback reaches each target it binds.
  void declareAsOfLookback(const krn::AsOfDemand& demand) override {
    for (const auto& w : clockTargets_)
      if (auto t = w.lock(); t && t->samplesAtClock()) t->declareAsOfLookback(demand);
  }
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override {
    std::int64_t until = sinceNs;
    for (const auto& w : clockTargets_)
      if (auto t = w.lock(); t && t->samplesAtClock())
        until = std::max(until, t->asOfChangedUntil(sinceNs));
    return until;
  }

  std::function<void()> bindAtClock(const krn::StreamValue& sv) override {
    if (stopping_.load(std::memory_order_acquire)) return {};
    std::vector<std::function<void()>> steps;
    steps.reserve(clockTargets_.size());
    for (const auto& w : clockTargets_) {
      auto t = w.lock();
      if (!t) continue;
      if (t->samplesAtClock()) {
        // Bound NOW, on the clock's thread.
        if (auto deliver = t->bindAtClock(sv)) steps.push_back(std::move(deliver));
      } else {
        // A push target keeps its deferred `onValue`: its value travels with
        // it, so moving its compute onto the clock's thread would buy nothing
        // and cost the ingress thread.
        steps.push_back([t = std::move(t), sv]() { t->onValue(sv); });
      }
    }
    if (steps.empty()) return {};
    return [steps = std::move(steps)]() {
      krn::DeliveryBatch batch;   // ENC-1939: one clock value is one update
      for (auto& s : steps) s();
    };
  }

  void shutdown() noexcept override {
    stopping_.store(true, std::memory_order_release);
    for (auto& r : roots_) {
      if (r) r->shutdown();
    }
    roots_.clear();
  }

private:
  std::vector<std::shared_ptr<krn::INode>>       roots_;         // lifecycle only
  const std::vector<std::weak_ptr<krn::INode>>   clockTargets_;  // the clock's fan-out
  bool                                           anyTargetSamplesAtClock_{false};
  bool                                           anyBoundTargetAdvancesClock_{false};
  bool                                           anyTargetReadsBehindClock_{false};
  std::atomic<bool>                              stopping_{false};
};

// Does this DECLARED input subtree carry its own clock?
//
// A `Listener` anywhere inside it means the Dispatcher drives it, so the outer
// Listener must not drive it a second time. Everything else — `AtomicAccessor`
// above all — is a pull node with no subscription: without the clock its
// branch of the join never fires at all, which is what makes the 7 pull-only
// corpus entries (ids 111-115, 192, 200) a DEAD join today rather than the
// "two live chains" SPEC section 1.1 defect 1 describes (corrected there by
// C2.1).
//
// The test is structural and build-time, over the request JSON, and is never a
// property of the authored `streamKey`/`field` — which is why all 52 affected
// corpus entries are RE-WIRED and none is re-authored.
//
// ONE THING SELF-CLOCKS, and the list is exhaustive by construction — a node
// is self-clocked iff something other than its upstream calls its `onValue`:
//   * `Listener`      — the Dispatcher pushes to it.
//
// `Interval` AND `BucketTime` USED TO BE ON THIS LIST AND ARE NOT ANY MORE
// (ENC-1761, chart-fill D-f). A wall-clock timer thread drove their child and
// their `onValue` was a no-op. Now there is no timer: their `onValue` IS their
// clock — the event time of each value their upstream delivers is what fires
// their pulses. So a timer-headed join input must be clocked like any other
// pull input, or it never fires at all — even when its child holds a
// `Listener`, which drives only itself (the timer answers `false` without
// descending).
//
// `Ref` IS NOT ONE OF THEM, and an earlier draft of this function wrongly said
// it was. A `Ref`'s own head is a `RefStub` no-op, so clocking it is harmless —
// but the test runs over the WHOLE declared subtree, so `Ref -> true` poisoned
// every enclosing node: a `Let` whose bindings are pull-only and whose body
// merely mentions a `Ref` (i.e. every non-degenerate `Let`) was declared
// self-clocked, and its join stayed dead — the exact failure this rule exists
// to end for the 7 pull-only corpus entries. Caught by adversarial review; the
// `Let` cases in tests/treebuilder/ComposedChainTest.cpp are the gate, and no
// test covered the clause before.
//
// CONSERVATIVE DIRECTION. Returning `true` (do not clock) reproduces the
// pre-ENC-1290 behaviour exactly, so it is the safe answer when we cannot
// tell — hence depth overflow -> `true`. Returning a wrong `false` is the
// harmful direction: it injects the clock where something else already drives
// the input. (Since ENC-1761 a timer is the exception in the other
// direction: `true` leaves it dead, so a timer node answers `false` outright.)
// Does `spec` hold an event-time timer reached THROUGH JOINS ONLY? Such a
// timer has no clock but the one its enclosing join hands down (ENC-1761), and
// clocking the input is safe: a join's clock reaches only its own clock
// targets. The walk stops at any other typed node — a push fan-out (`Tee`,
// `Switch`, …) would hand the clock's value to every branch, a Listener's too
// (second-round review: 40 px values delivered as `qty` through a `Tee`).
//
// KNOWN LIMIT: a timer beside a Listener under a push fan-out, inside a join
// input (`AGG(Tee[Listener, BucketTime], …)`), is left self-clocked by the rule
// below and never fires. Neither answer is right there — clocking it pollutes
// the Listener's branch — and a refusal walk cannot tell it from
// `Chain{stages:[Listener, BucketTime]}`, where the Listener does clock it. No
// corpus request has the shape; put the timer in its own join input.
bool declaresUnclockedTimer(const rapidjson::Value& spec, int depth = 0) {
  if (depth > kMaxShapeDepth) return false;   // cannot tell: the old answer
  if (spec.IsArray()) {
    for (const auto& v : spec.GetArray())
      if (declaresUnclockedTimer(v, depth + 1)) return true;
    return false;
  }
  if (!spec.IsObject()) return false;
  if (spec.HasMember("type") && spec["type"].IsString()) {
    const char* t = spec["type"].GetString();
    if (std::strcmp(t, "Listener")   == 0) return false;
    if (std::strcmp(t, "Interval")   == 0) return true;
    if (std::strcmp(t, "BucketTime") == 0) return true;
    if (!isFanInType(t)) return false;   // joins only: see above
  }
  for (auto m = spec.MemberBegin(); m != spec.MemberEnd(); ++m)
    if (declaresUnclockedTimer(m->value, depth + 1)) return true;
  return false;
}

bool declaredInputIsSelfClocked(const rapidjson::Value& spec, int depth = 0) {
  if (depth > kMaxShapeDepth) return true;
  // ENC-1761 review finding: an input that holds a timer — even inside a
  // nested join beside a Listener, `AGG(AGG(BucketTime, Listener), Listener)`
  // — must be clocked, or the timer never fires (measured: 0 outputs). Only a
  // timer reached through joins counts (`declaresUnclockedTimer`): a nested
  // join's clock reaches only ITS clock targets, so it never pushes the clock
  // into the Listener beside the timer.
  // Asked once, of the whole input: inside the walk below, a bare array (a
  // `Tee`'s `outputs`) would answer for a push node's branches.
  if (depth == 0 && declaresUnclockedTimer(spec)) return false;
  if (spec.IsArray()) {
    for (const auto& v : spec.GetArray())
      if (declaredInputIsSelfClocked(v, depth + 1)) return true;
    return false;
  }
  if (!spec.IsObject()) return false;
  if (spec.HasMember("type") && spec["type"].IsString()) {
    const char* t = spec["type"].GetString();
    if (std::strcmp(t, "Listener")   == 0) return true;
    // ENC-1761: a timer's only clock is its UPSTREAM's event time, so it must
    // be clocked whatever its child holds. Its child is driven by its pulses,
    // and a Listener inside the child is that Listener's own business — it
    // does not drive the timer. Do not descend: a nested Listener answering
    // `true` here would leave the timer with no clock at all, dead.
    if (std::strcmp(t, "Interval")   == 0) return false;
    if (std::strcmp(t, "BucketTime") == 0) return false;
    // ENC-1822: a GroupSplit builds its child LAZILY, for the key of the first
    // value its upstream hands it. A Listener in the child's JSON does not
    // exist until then, so it cannot be the split's clock: counting it left
    // `AGG(GroupSplit{child:Listener}, …)` with no clock and no Listener — a
    // join that never fired. The split is clocked like any pull input, and
    // does not hand that clock to a child with a clock of its own (the
    // builder's `deliverToChild`, decided by this same function).
    if (std::strcmp(t, "GroupSplit")  == 0) return false;
    if (std::strcmp(t, "SymbolSplit") == 0) return false;
  }
  for (auto m = spec.MemberBegin(); m != spec.MemberEnd(); ++m)
    if (declaredInputIsSelfClocked(m->value, depth + 1)) return true;
  return false;
}

// ENC-1822: would a value handed to this subtree's head reach a `Listener`'s
// `onValue`? A Listener forwards whatever it is handed as its own data, so a
// GroupSplit must not hand its upstream value to such a child — inside a join
// that value is the join's clock, and it would land on a member's port.
//
// Narrower than `declaredInputIsSelfClocked` on purpose. A FAN-IN head routes
// an arriving value only to its own clock targets, never to a Listener, so a
// split over `Aggregate(AtomicAccessor, Listener)` must keep delivering: that
// value is what clocks the accessor (adversarial review, ENC-1822). A timer
// consumes the value as its clock. Only `Chain` (the value flows through
// every stage) and the push fan-outs `Tee`/`Switch` pass the value on, and
// for those the walk continues. A Tee holding a Listener branch beside a branch that
// needs the value is the known ENC-1761 limit: neither answer is right, and
// this one keeps the clock out of the Listener's data.
bool valueReachesAListener(const rapidjson::Value& spec, int depth = 0) {
  if (depth > kMaxShapeDepth) return true;   // cannot tell: keep the clock out
  if (!spec.IsObject() || !spec.HasMember("type") || !spec["type"].IsString())
    return false;
  const char* t = spec["type"].GetString();
  if (std::strcmp(t, "Listener") == 0) return true;
  const auto any = [&](const rapidjson::Value& arr) {
    if (!arr.IsArray()) return false;
    for (const auto& e : arr.GetArray())
      if (valueReachesAListener(e, depth + 1)) return true;
    return false;
  };
  // A value entering a Chain flows through EVERY stage: a Worker or Filter at
  // stages[0] forwards it to stages[1], and a Listener there forwards it on as
  // its own data (review round 2: `Chain[Worker, Listener]` put the clock's px
  // on the qty port). So any stage that reaches a Listener counts.
  if (std::strcmp(t, "Chain") == 0)
    return spec.HasMember("stages") && any(spec["stages"]);
  if (std::strcmp(t, "Tee") == 0)
    return spec.HasMember("outputs") && any(spec["outputs"]);
  if (std::strcmp(t, "Switch") == 0)
    return (spec.HasMember("cases") && any(spec["cases"])) ||
           (spec.HasMember("default") &&
            valueReachesAListener(spec["default"], depth + 1));
  // A fan-in routes the value only to its own clock targets; a timer consumes
  // it as its clock; a nested split decides for itself. None hands it to a
  // Listener.
  for (const char* safe : {"Aggregate", "Pack", "Let", "Interval",
                           "BucketTime", "GroupSplit", "SymbolSplit"})
    if (std::strcmp(t, safe) == 0) return false;
  // Every other built-in type has no sub-node, so this is false for them. A
  // type registered later that wraps a sub-node is not known to stop the
  // value, so a Listener anywhere inside it keeps the clock out.
  for (auto m = spec.MemberBegin(); m != spec.MemberEnd(); ++m) {
    const auto& c = m->value;
    if (c.IsObject() && valueReachesAListener(c, depth + 1)) return true;
    if (c.IsArray() && any(c)) return true;
  }
  return false;
}

// ENC-1822 review: does this JSON hold a `Ref` that no `Let` INSIDE it binds?
// A GroupSplit builds its child lazily, after the enclosing `Let` builder has
// returned, so such a `Ref` would resolve through a dangling `BindingScope*`
// (ASan: stack-use-after-return in the Ref builder). A `Ref` bound by a `Let`
// within the child is safe: that scope is created during the lazy build.
bool containsFreeRef(const rapidjson::Value& v,
                     std::vector<std::string>& bound, int depth = 0) {
  if (depth > kMaxShapeDepth) return true;   // cannot tell: refuse
  if (v.IsArray()) {
    for (const auto& e : v.GetArray())
      if (containsFreeRef(e, bound, depth + 1)) return true;
    return false;
  }
  if (!v.IsObject()) return false;
  const char* t = (v.HasMember("type") && v["type"].IsString())
                      ? v["type"].GetString() : "";
  if (std::strcmp(t, "Ref") == 0) {
    if (!v.HasMember("name") || !v["name"].IsString()) return true;
    const std::string name = v["name"].GetString();
    for (const auto& b : bound) if (b == name) return false;
    return true;
  }
  if (std::strcmp(t, "Let") == 0) {
    // A Let's binding PRODUCERS see only the outer scope; its body sees the
    // bindings too. Walking the producers with the Let's own names in scope
    // would pass a Ref that then throws "unknown binding" on the first tick.
    if (v.HasMember("bindings") && v["bindings"].IsObject())
      for (auto m = v["bindings"].MemberBegin(); m != v["bindings"].MemberEnd(); ++m)
        if (containsFreeRef(m->value, bound, depth + 1)) return true;
    if (!v.HasMember("body")) return false;
    std::size_t pushed = 0;
    if (v.HasMember("bindings") && v["bindings"].IsObject())
      for (auto m = v["bindings"].MemberBegin(); m != v["bindings"].MemberEnd(); ++m) {
        bound.emplace_back(m->name.GetString());
        ++pushed;
      }
    const bool found = containsFreeRef(v["body"], bound, depth + 1);
    bound.resize(bound.size() - pushed);
    return found;
  }
  for (auto m = v.MemberBegin(); m != v.MemberEnd(); ++m)
    if (containsFreeRef(m->value, bound, depth + 1)) return true;
  return false;
}

// ─────────────────────────────────────────────────────────────────────────────
// SUB-BUILD UNWIND (ENC-1291)
//
// `buildForRequest`'s `Unwind` guard (section 1.5, ENC-1290) only ever receives
// the node `buildOne` RETURNS. Anything constructed INSIDE a sub-build that
// then throws is invisible to it — and a fan-in builder is exactly that: it
// loops over its declared `inputs`/`fields`/`bindings` calling `buildOne`, so a
// throw on input N strands every `Listener` inputs 0..N-1 already registered
// with the Dispatcher. Those are the unbounded, client-reachable, never-
// unregistered subscriptions section 1.5 is about: still walked on every
// `onTick`, delivering to a downstream port that died with the rejected fan-in,
// so nothing observes them and nothing can stop them.
//
// This was live before ENC-1291 (a bad node type inside `inputs` reaches it),
// and ENC-1291 ADDED a throw site in that loop — the arity check fires for a
// NESTED fan-in too — so it is fixed here rather than left. Found by an
// adversarial pass that measured 25 stranded subscriptions from 25 refused
// builds of a nested `Aggregate`, on the committed tree.
//
// Used by all three fan-in builders, because the shape and the hole are the
// same in each. Gated by `NestedFanInThrowLeavesNothingSubscribed`. Chain
// (ENC-1829) and the Tee and Switch branch builders (ENC-1832, gated by
// tests/treebuilder/BranchBuildUnwindTest.cpp) use it for the same reason.
struct SubBuildUnwind {
  std::vector<std::shared_ptr<krn::INode>> built;
  bool                                     armed{true};

  void keep(const std::shared_ptr<krn::INode>& n) { if (n) built.push_back(n); }
  void disarm() noexcept { armed = false; }

  ~SubBuildUnwind() {
    if (!armed) return;
    // Reverse order: tear down upstream before the downstream it feeds.
    for (auto it = built.rbegin(); it != built.rend(); ++it)
      if (*it) (*it)->shutdown();
  }
};

// ChainRoot: what a `Chain` of two or more stages returns (ENC-1829).
//
// A Chain's head is stages[0]'s head, and every caller keeps only the head it
// is handed. That is not enough to own the Chain:
//   * a `Listener` holds its downstream as a weak_ptr, so with a Listener at
//     stages[0] nothing kept stages[1..] alive — `GroupSplit{child:
//     Chain[Listener, Worker]}` freed its Worker and emitted nothing;
//   * `shutdown()` does not travel downstream through a Worker, so a
//     GroupSplit (or anything else holding Listeners) at stages[1..] was never
//     shut down and its Listeners stayed subscribed after teardown.
//
// So this node owns every stage and shuts each down, upstream first. On the
// data plane it is invisible: every INode query is answered by stages[0]'s
// head, which is what the Chain returned before. `head_` is never cleared, so
// a value racing teardown reaches a head that is already inert rather than a
// container being emptied.
class ChainRoot final : public krn::INode {
public:
  explicit ChainRoot(std::vector<std::shared_ptr<krn::INode>> stagesUpstreamFirst)
    : head_(stagesUpstreamFirst.front()),
      stages_(std::move(stagesUpstreamFirst)) {
    for (std::size_t i = 0; i < stages_.size(); ++i) {
      const auto& s = stages_[i];
      if (!s) continue;
      if (s->readsBehindClock() || (i > 0 && s->samplesAtClock()))
        readsBehindClock_ = true;
      if (s->withholdsValue()) withholdsValue_ = true;
    }
  }

  void onValue(const krn::StreamValue& sv) override { head_->onValue(sv); }

  bool deliversOnOwnExecutor() const noexcept override {
    return head_->deliversOnOwnExecutor();
  }
  bool samplesAtClock() const noexcept override { return head_->samplesAtClock(); }
  std::function<void()> bindAtClock(const krn::StreamValue& sv) override {
    return head_->bindAtClock(sv);
  }
  bool bindAdvancesClock() const noexcept override {
    return head_->bindAdvancesClock();
  }
  void declareAsOfLookback(const krn::AsOfDemand& demand) override {   // ENC-1841
    head_->declareAsOfLookback(demand);
  }
  std::int64_t asOfChangedUntil(std::int64_t sinceNs) override {
    return head_->asOfChangedUntil(sinceNs);
  }
  // ENC-1850: a value handed to the head reaches every later stage through
  // the stage before it, never through a clock. So a later stage that reads
  // the store reads when its predecessor delivers, not at the clock — and so
  // does anything a later stage hands it on to. Decided at construction.
  bool readsBehindClock() const noexcept override { return readsBehindClock_; }
  // ENC-1854: a value handed to the Chain reaches its downstream only through
  // every stage in turn, so it is withheld when any stage withholds it
  // (`Chain[Expr, BucketTime{...}]`). A Listener in a later stage marks its
  // own values; a stage after a window is handed only the window's output.
  bool withholdsValue() const noexcept override { return withholdsValue_; }

  void shutdown() noexcept override {
    std::vector<std::shared_ptr<krn::INode>> stages;
    {
      std::lock_guard<std::mutex> lk(mx_);
      stages.swap(stages_);
    }
    for (auto& s : stages)
      if (s) s->shutdown();
  }

private:
  const std::shared_ptr<krn::INode>        head_;
  bool                                     readsBehindClock_{false};
  bool                                     withholdsValue_{false};
  std::mutex                               mx_;
  std::vector<std::shared_ptr<krn::INode>> stages_;   // upstream first
};

// RefStub: the no-op head a `Ref` returns (ENC-647). A Ref has no local
// upstream — its binding's producer feeds the Ref's downstream directly (via a
// Tee) — so this stub never receives values. It exists only to satisfy the
// builder contract (every buildOne returns an INode) and is kept alive by
// whatever consumes the Ref position (e.g. an Aggregate's roots).
class RefStub final : public krn::INode {
public:
  void onValue(const krn::StreamValue&) override {}
  void shutdown() noexcept override {}
  // ENC-1854: a value handed to the stub is dropped; the producer marks what
  // the binding hands on.
  bool withholdsValue() const noexcept override { return true; }
};

} // namespace

//
// ---------- Worker function library (math over ArgType) ----------
//
namespace {

using Span_t = krn::Span<const krn::ArgType>;

// Convert ArgType to double for numeric ops
double toDouble(const krn::ArgType& v) {
  return std::visit(
    [](auto&& x) -> double {
      using T = std::decay_t<decltype(x)>;
      if constexpr (std::is_same_v<T, bool>)      return x ? 1.0 : 0.0;
      else if constexpr (std::is_same_v<T, int>)  return static_cast<double>(x);
      else if constexpr (std::is_same_v<T, double>) return x;
      else                                        return 0.0; // non-numeric -> 0
    },
    v
  );
}

krn::Worker::Fn fnFromName(const rapidjson::Value& spec) {
  if (!spec.HasMember("fn") || !spec["fn"].IsString())
    throw std::runtime_error("Worker: missing 'fn'");

  const std::string fn = spec["fn"].GetString();
  auto& fmap = krn::FunctionMap::instance();

  // Parametric reducer? Extract every numeric spec member as a named
  // parameter (filtering out structural/well-known keys), bind into the
  // ParamFunc, and return.
  if (fmap.isParametric(fn)) {
    std::map<std::string, double> params;
    for (auto it = spec.MemberBegin(); it != spec.MemberEnd(); ++it) {
      const std::string key = it->name.GetString();
      if (key == "fn" || key == "type" || key == "child" ||
          key == "node" || key == "inputs" || key == "stages" ||
          key == "pipeline") continue;
      if (it->value.IsNumber()) params[key] = it->value.GetDouble();
    }
    auto pfn = fmap.getParamFunction(fn);
    return [pfn, params = std::move(params)](Span_t xs) -> krn::ArgType {
      std::vector<double> dv;
      dv.reserve(xs.size());
      for (const auto& v : xs) dv.push_back(toDouble(v));
      return krn::ArgType{pfn(dv, params)};
    };
  }

  // Plain reducer: resolve through FunctionMap. Adapts FunctionMap's
  // double(vector<double>) to Worker's ArgType(Span<const ArgType>).
  try {
    auto mapFn = fmap.getFunction(fn);
    return [mapFn](Span_t xs) -> krn::ArgType {
      std::vector<double> dv;
      dv.reserve(xs.size());
      for (const auto& v : xs) dv.push_back(toDouble(v));
      return krn::ArgType{mapFn(dv)};
    };
  } catch (...) {
    throw std::runtime_error("Worker: unknown fn '" + fn + "'");
  }
}

} // namespace

//
// ---------- Builder implementation ----------
//
namespace krn::tree {

std::shared_ptr<krn::INode> buildOne(const rapidjson::Value& spec,
                                     const std::string&      defaultStreamKey,
                                     const Deps&             deps,
                                     std::shared_ptr<krn::INode> downstream);

std::shared_ptr<krn::INode> buildOne(const rapidjson::Value&      spec,
                                     const std::string&           defaultStreamKey,
                                     const Deps&                 deps,
                                     std::shared_ptr<krn::INode> downstream) {
  const auto& v    = expectObj(spec, "node");
  const std::string type = expectType(v);

  // ENC-1292 / SPEC section 5 Q3 — `by` IS MEANINGFUL ONLY ON A FAN-IN, AND
  // ANYWHERE ELSE IT IS A BUILD ERROR.
  //
  // `joinByFor` is called from exactly the two fan-in builders, so until this
  // check existed `{"type":"Listener","streamKey":"AAPL","field":"lastPrice",
  // "by":"typo"}` built and ran: `JsonValidator` is an open-vocabulary walk and
  // the `Listener` builder simply never looks at `by`. That is Q3's own failure
  // shape — a plausible wrong answer with no diagnostic in either repo — one
  // node over from where the ruling was applied, and it is the likelier
  // mistake of the two: an author who means "join these across symbols" puts
  // `by:"none"` on the request or on a pipeline stage rather than on the
  // `Aggregate`. Found by adversarial review; nothing in the corpus carries a
  // `by` at all, so this refuses 0 of 272.
  //
  // The check lives HERE rather than in each builder so it cannot be forgotten
  // by a node type added later, and it runs before the builder is reached, so
  // a refused `by` constructs nothing.
  if (v.HasMember("by") && type != "Aggregate" && type != "Pack")
    throw std::runtime_error(
      "TreeBuilder: node type '" + type + "' does not take a 'by' — the "
      "declared join key belongs on a FAN-IN ('Aggregate' or 'Pack'), which is "
      "the only thing that correlates values. It is refused here rather than "
      "ignored, because ignoring it returns a per-symbol answer to a request "
      "asking for a cross-symbol one, with no diagnostic (SPEC "
      "specs/2026-09-20-krn-join-correctness section 5 Q3).");

  if (const auto* builder = krn::engine::NodeTypeRegistry::find(type)) {
    auto node = (*builder)(v, defaultStreamKey, deps, downstream);
    // ENC-1764: the one place every JSON-built node passes, so recording here
    // covers plugin types with no change to their builders.
    if (deps.warmup) deps.warmup->record(type, v, node);
    return node;
  }
  throw std::runtime_error("TreeBuilder: unknown node type '" + type + "'");
}

//
// -------- Public API: buildNode / buildSimple / buildForRequest --------
//

HistoryBound historyBoundFor(const Deps& deps, const rapidjson::Value& spec) {
  if (deps.historyBounds) {
    auto it = deps.historyBounds->find(&spec);
    if (it != deps.historyBounds->end()) return it->second;
  }
  return {};
}

// ENC-1857 — see TreeBuilder.hpp. Whether a window stamps a bucket key is
// read from its type's output-key declaration (an event-time key); no
// declaration, one naming no event-time key (`Interval`), or one that throws
// is unkeyed, which only refuses more.
bool windowStampsBucket(const std::string& type, const rapidjson::Value& spec) {
  auto decl = krn::engine::NodeTypeRegistry::outputKeysDeclaration(type);
  if (!decl) return false;
  try {
    for (const auto& k : decl(spec)) if (k.eventTime) return true;
  } catch (...) {}
  return false;
}

void markWindowHandsOut(const Deps& deps, const std::string& type,
                        const rapidjson::Value& spec) {
  if (deps.handOut) deps.handOut->markLate({&spec, !windowStampsBucket(type, spec)});
}

Deps pulseChildDeps(const Deps& deps, const std::string& type,
                    const rapidjson::Value& spec) {
  Deps child = deps;
  child.underPulse   = true;
  child.pulseOrigin  = &spec;
  child.pulseUnkeyed = !windowStampsBucket(type, spec);
  return child;
}

// ENC-1851: `copy` is a deep copy of `orig` (rapidjson keeps member order), so
// the two are walked in step and each bound in `from` on a node of `orig` is
// recorded in `to` for the matching node of `copy`.
void readdressHistoryBounds(const HistoryBounds& from, const rapidjson::Value& orig,
                            const rapidjson::Value& copy, HistoryBounds& to) {
  auto it = from.find(&orig);
  if (it != from.end()) to[&copy] = it->second;
  if (orig.IsObject() && copy.IsObject() && orig.MemberCount() == copy.MemberCount()) {
    auto c = copy.MemberBegin();
    for (auto o = orig.MemberBegin(); o != orig.MemberEnd(); ++o, ++c)
      readdressHistoryBounds(from, o->value, c->value, to);
  } else if (orig.IsArray() && copy.IsArray() && orig.Size() == copy.Size()) {
    for (rapidjson::SizeType i = 0; i < orig.Size(); ++i)
      readdressHistoryBounds(from, orig[i], copy[i], to);
  }
}

std::shared_ptr<krn::INode> buildTree(const rapidjson::Value& rootSpec,
                                      const Deps&             deps) {
  return buildOne(rootSpec, /*defaultStreamKey=*/"", deps, /*downstream=*/nullptr);
}

std::shared_ptr<krn::INode> buildNode(const rapidjson::Value&      spec,
                                      const std::string&           defaultStreamKey,
                                      const Deps&                  deps,
                                      std::shared_ptr<krn::INode>  terminal) {
  return buildOne(spec, defaultStreamKey, deps, std::move(terminal));
}

std::shared_ptr<krn::INode> buildSimple(const std::string&      streamKey,
                                        const std::string&      field,
                                        int                     pollMs,
                                        const Deps&             deps,
                                        std::shared_ptr<krn::INode> terminal) {
  if (field.empty())
    throw std::runtime_error("buildSimple: field is empty");
  if (!deps.store)
    throw std::runtime_error("buildSimple: missing store");

  auto accessor =
    std::make_shared<krn::AtomicAccessor>(streamKey, field, deps.store, terminal,
                                          warmGate(deps));

  // ENC-1761 (chart-fill D-f): the poll is every `pollMs` of EVENT time. The
  // returned head is the Interval, and the values the caller feeds it are what
  // move its clock — there is no timer and no pool.
  // ENC-1883: the Interval owns the accessor, so its shutdown withdraws the
  // accessor's as-of declaration (otherwise it would outlive the head).
  if (pollMs > 0) {
    return std::make_shared<krn::Interval>(
        std::chrono::milliseconds(pollMs), accessor, /*ownsChild=*/true);
  }
  return accessor;

}

// ENC-1720 (D13): does the request JSON declare a `Pack` anywhere — under
// `node`, `pipeline`/`stages`, a `Let` binding, a fan-in input, a `GroupSplit`
// child? A plain walk over every object member and array element, so no node
// shape can hide one. Bounded: a request nested deeper than kMaxPackScanDepth
// is reported as "no Pack" below that depth, which can only make
// `emit:"onBucketClose"` refuse, never silently degrade.
namespace {
constexpr int kMaxPackScanDepth = 128;
bool requestDeclaresPack(const rapidjson::Value& v, int depth) {
  if (depth > kMaxPackScanDepth) return false;
  if (v.IsObject()) {
    auto t = v.FindMember("type");
    if (t != v.MemberEnd() && t->value.IsString() &&
        std::strcmp(t->value.GetString(), "Pack") == 0)
      return true;
    for (auto it = v.MemberBegin(); it != v.MemberEnd(); ++it)
      if (requestDeclaresPack(it->value, depth + 1)) return true;
  } else if (v.IsArray()) {
    for (const auto& e : v.GetArray())
      if (requestDeclaresPack(e, depth + 1)) return true;
  }
  return false;
}
} // namespace

// ENC-1852 (chart-fill D-f) — the builder's view of what reads the store
// AFTER a node. See `Deps::downstreamReads`.

} // namespace krn::tree
namespace {
// ENC-1854: defined with the other look-ahead refusals below.
void checkJoins(const krn::tree::JoinCensus& c);
} // namespace
namespace krn::tree {

// A node that, handed a value, reads the store when it gets it: a reader
// (`samplesAtClock`, which also covers a hop or a timer that binds one) or a
// node holding a reader behind a stage (`readsBehindClock`).
bool readsWhenHanded(const std::shared_ptr<krn::INode>& n) {
  return n && (n->samplesAtClock() || n->readsBehindClock());
}

// The `Deps` to build the stage BEFORE `next` with, where `d` is what `next`
// was built with: `next`'s downstream is now strictly after the new
// downstream, and `next` itself is the new downstream.
Deps feeding(const Deps& d, const std::shared_ptr<krn::INode>& next) {
  Deps out = d;
  out.afterDownstreamReads = d.downstreamReads;
  out.downstreamReads      = d.downstreamReads || readsWhenHanded(next);
  // ENC-1854: what the earlier stage hands `next` reaches the downstream only
  // through `next`; when `next` withholds it (a window), not as itself.
  if (next && next->withholdsValue()) out.handOut = std::make_shared<HandOut>();
  return out;
}

// High-level entry: request JSON -> Listener head wired into optional pipeline -> terminal
BuiltChain buildForRequest(const rapidjson::Value&      requestJson,
                           const Deps&                  depsIn,
                           std::shared_ptr<krn::INode>  terminal) {
  const auto& rq = expectObj(requestJson, "request");

  if (!rq.HasMember("streamKey") || !rq["streamKey"].IsString())
    throw std::runtime_error("buildForRequest: missing 'streamKey'");
  if (!rq.HasMember("field") || !rq["field"].IsString())
    throw std::runtime_error("buildForRequest: missing 'field'");

  const std::string streamKey = rq["streamKey"].GetString();
  const std::string field     = rq["field"].GetString();

  if (streamKey.empty())
    throw std::runtime_error("buildForRequest: 'streamKey' must not be empty");
  if (field.empty())
    throw std::runtime_error("buildForRequest: 'field' must not be empty");

  if (!terminal)
    throw std::runtime_error("buildForRequest: terminal node cannot be null");

  // ENC-1005 / SPEC specs/2026-09-20-krn-join-correctness D3, D4 — ONE STRAND
  // PER REQUEST DAG, MINTED HERE WHEN THE CALLER DID NOT MINT ONE.
  //
  // `ClientSession::handleSubscribe` mints one per subscription, which is what
  // D3 names. This is the backstop, and it is deliberate rather than defensive:
  // `buildForRequest` IS the request DAG's constructor — the one place that
  // sees the whole request and nothing but the request — so minting here makes
  // ordered delivery a property of the DAG that no caller can forget. Every
  // Listener built below, head and join inputs alike, shares this one strand;
  // sub-builders copy `Deps` and carry it through, so a `Let` body or a fan-in
  // input never gets an ordering of its own.
  //
  // Not minted when there is no pool: with no executor there is nothing to
  // serialise, delivery is already inline and already in order.
  //
  // ENC-1625: with `inlineDagDrive` on, the strand minted here is the INLINE
  // executor instead, so the DAG runs on the ingress thread with no pool hop
  // between nodes. A caller-supplied strand is still honoured as-is; the one
  // production caller, `ClientSession::handleSubscribe`, leaves the mint to
  // this line when the setting is on.
  Deps depsWithStrand = depsIn;
  if (!depsWithStrand.strand) {
    if (depsWithStrand.dispatcher && depsWithStrand.dispatcher->inlineDagDrive())
      depsWithStrand.strand = krn::rt::Strand::makeInline();
    else if (depsWithStrand.pool)
      depsWithStrand.strand = std::make_shared<krn::rt::Strand>(depsWithStrand.pool);
  }

  // ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the request's
  // declared emit policy for its Record (Pack) producers. Read from the request
  // itself, which is its only source; an invalid value throws naming 'emit'.
  // Like the ENC-1336 check below, it is STRUCTURAL and runs before a single
  // node (or timer thread) is constructed.
  depsWithStrand.emit = krn::JsonValidator::parseEmitPolicy(rq);
  if (depsWithStrand.emit == krn::EmitPolicy::OnBucketClose &&
      !requestDeclaresPack(rq, 0))
    throw std::runtime_error(
      "buildForRequest: field 'emit' is \"onBucketClose\", which governs a "
      "Record (Pack) producer, but this request declares no 'Pack' node "
      "(SPEC specs/2026-11-30-manifest-view-plan D13)");

  // ENC-1763 / chart-fill SPEC D-k — the output keys the tree's bucketing
  // nodes declare, resolved and validated. STRUCTURAL like the checks around
  // it: a tree with two event-time keys is refused before any node is built.
  // ENC-1851: the same walk bounds each history-keeping node by the declared
  // lateness upstream of it, and refuses a tree that needs more than the cap.
  auto bounds = std::make_shared<HistoryBounds>();
  std::vector<krn::OutputKey> outputKeys = resolveOutputKeys(rq, bounds.get());
  depsWithStrand.historyBounds = std::move(bounds);
  // ENC-1834: the terminal puts each declared key's value on every output, in
  // this order. Told now, before a node exists that could deliver to it.
  if (auto responder = std::dynamic_pointer_cast<krn::nodes::Responder>(terminal))
    responder->setOutputKeys(outputKeys);

  // ENC-1854: the request's own hand-out mark and its join census, checked
  // once the whole tree (every Let producer included) is built.
  if (!depsWithStrand.handOut)
    depsWithStrand.handOut = std::make_shared<HandOut>();
  depsWithStrand.joins = std::make_shared<JoinCensus>();

  const Deps& deps = depsWithStrand;   // everything below builds against this

  // ENC-1336 / SPEC §5 Q7, D5 as amended — A FAN-IN IS NOT A PIPELINE STAGE
  // when anything is built upstream of it. See the long comment on
  // `isFanInType` above for why this is a refusal rather than a documented
  // behaviour, and for the one placement that stays legal.
  //
  // It is STRUCTURAL and reads only the request JSON, and it runs BEFORE a
  // single node is constructed — the Listener / Interval / BucketTime builders
  // spawn threads and call start(), so a late reject leaks live work for a
  // request that is never served (SPEC §1.5).
  //
  // (It runs before the ENC-1470 shape check below: a misplaced `Pack` is
  // refused here for WHERE it sits, whatever its fields are.)
  {
    const bool hasNode = rq.HasMember("node") && rq["node"].IsObject();
    FanInPlacement found;

    // Which key the pipeline is spelled with — `stages` is the legacy spelling
    // and the build loop takes the first key present, so this must too or the
    // rule is bypassable by renaming one key.
    const char* pkey = nullptr;
    for (const char* k : {"pipeline", "stages"})
      if (rq.HasMember(k) && rq[k].IsArray()) { pkey = k; break; }

    // The `node` subtree. Its own head's only upstream is the head Listener —
    // a CLOCK — so it is entered with `hasUpstream = false`, which keeps
    // `node:Aggregate` and `node:Pack` accepted exactly as before. What this
    // DOES reach is a defect nested inside it, e.g.
    // `node:Chain{stages:[Worker, Aggregate]}`, where the Worker's output is
    // discarded inside the Chain no matter where the Chain sits (ENC-1344).
    if (hasNode &&
        findFanInWithUpstream(rq["node"], /*hasUpstream=*/false, "node",
                              "it has a node built directly upstream of it",
                              0, &found))
      throw std::runtime_error(
        fanInPipelineStageMessage(found, pkey ? pkey : "pipeline", "node"));

    if (pkey) {
      const auto arr = rq[pkey].GetArray();
      for (rapidjson::SizeType i = 0; i < arr.Size(); ++i) {
        const std::string stagePath =
          std::string(pkey) + "[" + std::to_string(i) + "]";
        // THE ACCEPTED CASE, and it is §5 Q1 rather than an exception: with no
        // `node`, `midHead` starts at `terminal`, so the head Listener is this
        // stage's only upstream — the same wiring the fan-in gets under `node`.
        // Note this is a property of the STAGE POSITION and is carried into the
        // stage's sub-JSON by `hasUpstream`, not a `continue`: a fan-in nested
        // behind a `Chain`'s second stage is refused even here, because there
        // the thing upstream of it is that Chain's first stage.
        const bool hasUpstream = hasNode || i != 0;
        // `i - 1` is only reached with i >= 1, and the third branch is not
        // reached at all: this text is only ever printed for a culprit found
        // with `hasUpstream == true`, and at `!hasNode && i == 0` that can only
        // come from inside a `Chain`, which writes its own reason. Spelled out
        // rather than relying on either fact at a distance — the old two-way
        // form would have printed "this request also carries a 'node'" for a
        // request with no `node`, and a SizeType underflow would have printed
        // `pipeline[18446744073709551615]`.
        const std::string reason =
          hasNode
            ? "this request also carries a 'node', whose subtree is built "
              "directly upstream of the first pipeline stage"
          : (i != 0)
            ? "it is not the first stage — " + std::string(pkey) + "[" +
              std::to_string(i - 1) + "] precedes it and would be built"
              " directly upstream of it"
            : "it is nested inside " + stagePath + ", behind something that is"
              " built directly upstream of it";
        if (findFanInWithUpstream(arr[i], hasUpstream, stagePath, reason, 0,
                                  &found)) {
          throw std::runtime_error(
            fanInPipelineStageMessage(found, pkey, stagePath));
        }
      }
    }
  }

  // ENC-1470 — NO NESTING ON THE WIRE: a nested Record, an array-valued Record
  // field and an array-valued terminal are refused; a flat Record terminal
  // builds. See "A FLAT Record terminal is legal" above. STRUCTURAL, before
  // any node exists. The chain is one: head Listener -> `node` -> pipeline
  // stages -> terminal, so the terminal receives the last stage's shape.
  {
    ValueShape intoTerminal;            // the head Listener's: a scalar
    if (rq.HasMember("node") && rq["node"].IsObject())
      intoTerminal = shapeInto(rq["node"], intoTerminal, nullptr, "node", 0);
    for (const char* k : {"pipeline", "stages"}) {
      if (!rq.HasMember(k) || !rq[k].IsArray()) continue;
      const auto arr = rq[k].GetArray();
      for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
        intoTerminal = shapeInto(arr[i], intoTerminal, nullptr,
                                 std::string(k) + "[" + std::to_string(i) + "]", 0);
      break;                            // mirrors the build loop: first key wins
    }
    if (!intoTerminal.arrayAt.empty())
      throw std::runtime_error(arrayTerminalMessage(intoTerminal.arrayAt));
  }

  // Collect every node so callers can keep them alive (all use weak_ptr downstream).
  std::vector<std::shared_ptr<krn::INode>> keepAlive;
  keepAlive.push_back(terminal);

  // ENC-1290 / SPEC D5 — `node` and `pipeline` COMPOSE INTO ONE CHAIN:
  //
  //     Listener(streamKey, field) -> node subtree -> pipeline stages -> terminal
  //
  // and nothing reaches the terminal except through the pipeline.
  //
  // This used to build the `node` subtree wired straight to `terminal` and then
  // restart from `terminal` for the pipeline, overwriting `midHead` — leaving
  // BOTH chains live on one Responder, so the client received two unrelated
  // streams interleaved on one request key and the pipeline never saw the
  // values it exists to reduce (SPEC §1.1 defect 1; 52 of the 272 checked-in
  // corpus requests carry both keys).
  //
  // ORDER MATTERS AND IS NOW REVERSED: the pipeline is built first, from the
  // terminal backwards, so that the `node` subtree can be built INTO its head.
  //
  // A PARTIAL BUILD MUST NOT SURVIVE A THROW. `Dispatcher::_listeners` holds a
  // `shared_ptr<INode>` per subscription and the ONLY thing that unregisters is
  // `Listener::shutdown()` (`src/nodes/Listener.cpp`), so every Listener built
  // before a later builder throws would stay subscribed for the life of the
  // process, with nothing left holding a handle to shut it down. (`Interval`
  // and `BucketTime` used to have a live timer thread by then too; since
  // ENC-1761 they own none.)
  //
  // That leak is older than ENC-1290 — the previous order leaked on the mirror
  // input (a good `node` followed by a bad pipeline stage) — but reversing the
  // order moved the trigger onto the `node` subtree, which is the deeper and
  // far more failure-prone one (`unknown node type`, `Aggregate: empty
  // 'inputs'`, `Worker: unknown fn`, `Ref: unknown binding`, `Interval:
  // positive 'ms' required`). It is reachable from untrusted client JSON:
  // `ClientSession::handleSubscribe` catches the throw and replies
  // `{"type":"error","where":"build"}`, so a client can drive it in a loop.
  // Measured before this guard: 1000 rejected builds left 1000 subscriptions
  // live and took `onTick` from 0.02 ms to 932 ms for 50 ticks, growing
  // without bound.
  //
  // So everything constructed below is torn down on the way out unless the
  // build reaches the end. This fixes BOTH orders, not just the new one.
  struct Unwind {
    std::vector<std::shared_ptr<krn::INode>>* built;
    bool                                      armed{true};
    ~Unwind() {
      if (!armed || !built) return;
      // Reverse order: tear down upstream before the downstream it feeds.
      for (auto it = built->rbegin(); it != built->rend(); ++it)
        if (*it) (*it)->shutdown();
    }
  };
  // Deliberately NOT `keepAlive`, whose first element is the CALLER's terminal
  // — that is never ours to shut down. `Listener::Create` is the last thing
  // that can fail, and it reports failure instead of throwing, so the head
  // never needs unwinding: on its error path it was never constructed.
  std::vector<std::shared_ptr<krn::INode>> ours;
  Unwind unwind{&ours};

  std::shared_ptr<krn::INode> midHead = terminal;

  // ENC-1852: what reads after `midHead`, moved up one stage per build. The
  // terminal is the last node; nothing is after it.
  Deps midDeps = deps;
  midDeps.downstreamReads      = readsWhenHanded(terminal);
  midDeps.afterDownstreamReads = false;

  // The pipeline, built tail-first. `midHead` stays `terminal` when absent.
  const char* pipeKeys[] = {"pipeline", "stages"};
  for (const char* k : pipeKeys) {
    if (rq.HasMember(k) && rq[k].IsArray()) {
      auto curDown = terminal;
      const auto& arr = rq[k];
      for (size_t i = arr.Size(); i > 0; --i) {
        curDown = buildOne(arr[static_cast<rapidjson::SizeType>(i - 1)],
                           streamKey,
                           midDeps,
                           curDown);
        keepAlive.push_back(curDown);
        ours.push_back(curDown);
        midDeps = feeding(midDeps, curDown);
      }
      midHead = curDown;
      break;
    }
  }

  // The `node` subtree, upstream of whatever the pipeline left in `midHead`.
  if (rq.HasMember("node") && rq["node"].IsObject()) {
    midHead = buildOne(rq["node"], streamKey, midDeps, midHead);
    keepAlive.push_back(midHead);
    ours.push_back(midHead);
  }

  // ENC-1761 (chart-fill §2.4): a tree builds on a POOL-LESS Dispatcher — the
  // fill evaluator's replay runs every node inline on the ingress thread, and
  // since the window nodes own no timer, nothing here needs an executor. The
  // live WebSocket session still refuses a pool-less build, because there it
  // would put the whole DAG on the socket's read thread; that is a policy of
  // the session (`ClientSession::handleSubscribe`), not of the tree.
  if (!deps.dispatcher)
    throw std::runtime_error("buildForRequest: missing dispatcher");

  // ENC-1854: a join pairing a window's output with a current value reads
  // ahead. Checked before the head Listener exists; `unwind` tears down every
  // Listener the inputs subscribed.
  checkJoins(*deps.joins);

  using krn::nodes::Listener;
  auto headRes = Listener::Create(streamKey,
                                  field,
                                  midHead,
                                  deps.pool,
                                  deps.dispatcher,
                                  deps.strand);   // ENC-1005 / D3
  if (!headRes) {
    // Propagate the ENC-101 reject (and any future Listener::Create
    // pre-flight errors) up through ClientSession's
    // try { buildForRequest(...) } catch (std::exception&) {
    //   sendError("build", ex.what());
    // } chain (the catch wrapping the buildForRequest call in
    // ClientSession::handleSubscribe) — which produces a
    // {"type":"error","where":"build","message":...} WS response.
    // (The separate "validate" catch only wraps JsonValidator::validateTree
    // on the pipeline/stages/node sub-trees, not this build step.)
    throw std::runtime_error(headRes.error().message);
  }
  auto head = std::move(headRes.value());

  unwind.armed = false;      // the build succeeded; the caller owns it all
  BuiltChain out;
  out.head      = head;
  out.keepAlive = std::move(keepAlive);
  out.keys      = std::move(outputKeys);
  return out;
}

} // namespace krn::tree

// ENC-1850 (chart-fill D-f) — the builder side of `INode::readsBehindClock`.
namespace {

// A timer samples a store reader at the clock only when the reader is on its
// bind path — directly, or through clock hops (Tee, Switch, GroupSplit, a
// Chain's head, a fan-in's clocked inputs). A reader reached any other way is
// handed a value when the bucket is handed out, which is when the NEXT
// bucket's first value is already in the store. Two such placements:
//   * inside the child, behind a stage (`Chain[Expr, AtomicAccessor]`) — the
//     child answers `readsBehindClock()`;
//   * after the timer: everything the child emits is delivered at hand-out,
//     so a reader anywhere after it — `downstream` itself
//     (`Chain[BucketTime{...}, AtomicAccessor]`, ENC-1850) or any number of
//     stages further on, through any wrapper, a fan-in or a `Ref`
//     (`Chain[BucketTime{...}, Expr, AtomicAccessor]`, ENC-1852) — reads late.
//     The builder carries that answer in `Deps::downstreamReads`. A childless
//     timer binds `downstream` itself, so for it only what is after a bound
//     `downstream` counts (`Deps::afterDownstreamReads`).
// Binding through the stage before the reader would evaluate it on the
// ingress thread — the inline-the-DAG design `INode::samplesAtClock`'s
// adjacency rule exists to refuse — so the tree is refused instead.
//
// The refusal has its own type so it reads as one at the throw sites. (The
// GroupSplit probe used to re-throw only this type; since ENC-1863 it
// re-throws every build error — see `probeChildClock`.)
class LookAheadRefused final : public std::invalid_argument {
public:
  using std::invalid_argument::invalid_argument;
};

constexpr const char* kLookAheadTail =
  ", so that node would read the store when the bucket is handed out — after "
  "the next bucket's first value was written (look-ahead, chart-fill D-f). Put "
  "the reader where the timer binds it: directly as the child, at the head of "
  "a 'Chain', or as a branch of a 'Tee', 'Switch' or 'GroupSplit'; nothing "
  "after the timer may read the store (ENC-1850, ENC-1852).";

// Whether a value handed to `downstream` reaches a reader: what the builder
// carried, or `downstream`'s own answer when a caller built it outside a
// sequential builder.
bool downstreamReads(const krn::tree::Deps&             deps,
                     const std::shared_ptr<krn::INode>& downstream) {
  return downstream &&
         (deps.downstreamReads || krn::tree::readsWhenHanded(downstream));
}

void refuseReadBehindClock(const char*                        timer,
                           const std::shared_ptr<krn::INode>& child,
                           const std::shared_ptr<krn::INode>& downstream,
                           const krn::tree::Deps&             deps) {
  const bool childless = !child || child == downstream;
  const bool inChild   = child && child->readsBehindClock();
  // A childless timer binds a `downstream` that samples at the clock, and
  // hands on only what that emits — so only a reader strictly after it
  // counts. Otherwise `downstream` is handed the value at hand-out, so a
  // reader there or anywhere after counts. (That is also the right answer
  // when `downstream` is a fan-in port: it reads nothing and hands on to the
  // fan-in's downstream, whose answer `downstreamReads` already is.)
  const bool after =
    (childless && downstream && downstream->samplesAtClock())
      ? deps.afterDownstreamReads
      : downstreamReads(deps, downstream);
  if (!inChild && !after) return;
  throw LookAheadRefused(std::string(timer) +
    (inChild ? ": its child hands a value to a node that reads the store (an "
               "'AtomicAccessor') through a stage before it, not by the "
               "timer's clock"
             : ": a node after it reads the store (an 'AtomicAccessor' — the "
               "next stage or any later one) and is fed by the timer's "
               "hand-out, not by the timer's clock") +
    kLookAheadTail);
}

// A TumblingWindow hands bucket N on when the first value of a later bucket
// moves its clock past N — after the Dispatcher wrote that value to the
// store. A reader anywhere after it reads that later value (ENC-1852).
void refuseReadAfterWindow(const std::shared_ptr<krn::INode>& downstream,
                           const krn::tree::Deps&             deps) {
  if (!downstreamReads(deps, downstream)) return;
  throw LookAheadRefused(std::string(
    "TumblingWindow: a node after it reads the store (an 'AtomicAccessor' — "
    "the next stage or any later one). The window hands each bucket on when a "
    "later bucket's first value arrives, already written to the store") +
    kLookAheadTail);
}

// ENC-1854 (chart-fill D-f) — a window's output BESIDE a current value in a
// join. See `tree::HandOut` for the rule; this is where it is enforced.
//
// HOW A STORE READ RELATES TO THE SAMPLING TIME. A reader samples the store
// at the moment it is bound or handed a value, and the store then holds every
// value up to that moment's tick. A window samples bucket N at N's last value
// and hands N on at the clock of a LATER value (the next bucket's first), so
// its output is older than the clock that delivers it. Three placements can
// therefore meet a bar with something newer than it:
//   * a reader INSIDE the window's child, behind a stage — refused (ENC-1850);
//   * a reader AFTER the window, any number of stages on — refused (ENC-1852);
//   * a value BESIDE the window in a join — this rule. The join's other input
//     is read at a clock no earlier than the one that closed N: a store read
//     clocked by the join (the same clock, which in a pool-less replay runs
//     the inputs in declared order — the ticket's order dependence), the
//     clock value itself, a `Listener`'s own value (its field may tick inside
//     N+1 before the window's clock field does), or a `Let` binding reached
//     through a `Ref`. Each of them pairs bar N with a value from after N in
//     at least one ordering, and the join keeps no history to read one as of
//     N's last value, so the join is refused.
//
// THE CENSUS — every node type the registry holds (`registerBuiltinNodeTypes`
// below; the reference plugin registers none). For each: does it make a
// value LATE, does it ORIGINATE current values, and does it withhold a value
// handed to it (`INode::withholdsValue`)?
//
//   BucketTime, Interval  LATE: marks its handOut. Withholds (the value only
//                         moves its clock). Its child is driven by its pulse:
//                         built `underPulse`. Each late mark names the
//                         window it came from, and whether that window
//                         stamps no bucket (Interval; read from the type's
//                         output-key declaration) — ENC-1857.
//   TumblingWindow       LATE: marks its handOut. Withholds (bucket N waits
//                         for N+1's first value).
//   Listener              ORIGINATES current values (its own clock's ticks):
//                         marks its handOut current, even inside a window's
//                         child, where its values bypass the pulse.
//   AtomicAccessor        current at the clock that binds or hands it; marked
//                         by whichever fan-in/Let clocks it (or by being after
//                         a Listener stage, which marks that stage's handOut).
//   Worker, Expr, Filter, push: hand on, at once, what they are handed (a
//   Field, VectorReducer  re-sent bucket keeps its own key); no mark, no
//                         withholding — the conservative default.
//   Chain                 pass-through; withholds iff any stage does (each
//                         feeds the next); a stage feeding a withholding stage
//                         gets a dead handOut.
//   Tee, Switch           pass-through; withhold iff every branch does.
//   GroupSplit,           pass-through; withholds iff the probed child does
//   SymbolSplit           (or the value is never delivered to it).
//   Ref                   its stub drops the value (withholds); its consumer
//                         is fed by the producer, whose handOut feeds the
//                         consumer's.
//   Aggregate, Pack       JOIN — this rule's subject. Each input gets a mark
//                         feeding the join's (a join over a late input hands on
//                         late); each input its clock drives is marked current
//                         (late under a pulse) unless its head withholds.
//                         Their clock fan-out withholds.
//   Let                   joins nothing itself; marks each producer and the
//                         body the way a fan-in marks a clocked input.
//
// A join over late inputs only is untouched (the canonical form
// `Pack{b: BucketTime{child AA qty}, a: BucketTime{child AA px}}`), as is one
// over current inputs only, and a join inside a window's child whose inputs are
// all read at the pulse. Not this rule: two windows of different grids in one
// tree (`resolveOutputKeys`), and a window re-firing a closed bucket for a
// straggler, which samples the store as it is at the straggler.
void markHandsOutCurrent(const krn::tree::Deps& deps) {
  if (deps.handOut) deps.handOut->markCurrent();
}

// `head` was built with `deps` and is driven by a fan-in's (or a Let's)
// clock: unless it withholds the clock value, it hands something on at that
// clock — current, or late under a window's pulse.
void markClockDriven(const krn::tree::Deps& deps,
                     const std::shared_ptr<krn::INode>& head) {
  if (!head || head->withholdsValue()) return;
  if (!deps.underPulse) markHandsOutCurrent(deps);
  // ENC-1857: a pulse of unknown origin (a type that set `underPulse` without
  // `pulseChildDeps`) is unkeyed: that can only refuse more.
  else if (deps.handOut)
    deps.handOut->markLate({deps.pulseOrigin, deps.pulseUnkeyed || !deps.pulseOrigin});
}

// The `Deps` for one input of a fan-in: a fresh mark that feeds the fan-in's.
krn::tree::Deps joinInputDeps(const krn::tree::Deps& deps) {
  krn::tree::Deps in = deps;
  in.handOut = std::make_shared<krn::tree::HandOut>();
  if (deps.handOut) in.handOut->feeds.push_back(deps.handOut);
  return in;
}

void checkJoin(const krn::tree::JoinCensus::Join& j) {
  if (j.inputs.size() < 2) return;   // one input: nothing to pair
  const std::string* late = nullptr;
  const std::string* now  = nullptr;
  for (const auto& [name, mark] : j.inputs) {
    if (!mark) continue;
    if (mark->late && !late)    late = &name;
    if (mark->current && !now)  now  = &name;
  }
  if (!late || !now) return;
  const std::string where = (late == now)
    ? "input '" + *late + "' receives both"
    : "input '" + *late + "' is handed on by a window and input '" + *now +
      "' is not";
  throw LookAheadRefused(j.type + ": " + where + ". A window ('BucketTime', "
    "'Interval' or 'TumblingWindow') hands bucket N on when a later value — "
    "the next bucket's first — moves its clock; a value that reaches the join "
    "without passing through a window (a store read, the clock value, a "
    "Listener's own value, a Let binding, including one inside a window's "
    "child) belongs to the clock that delivers it. The join would pair bar N "
    "with a value from after N, in at least one order of its inputs "
    "(look-ahead, chart-fill D-f). Put every input of the join under its own "
    "window of the same period — e.g. Pack{a: BucketTime{child: "
    "AtomicAccessor px}, b: BucketTime{child: AtomicAccessor qty}} — or put "
    "the whole join inside one window's child with store reads only "
    "(ENC-1854).");
}

// ENC-1857 / chart-fill D-f, D-k, D-g — a join over late inputs pairs them by
// bucket key: Pack keeps each field's values per `bucketStartMs` and assembles
// bucket N's record from every field's value for N. A window that stamps no
// bucket (`Interval`) gives the join nothing to pair by, so the join takes its
// LATEST value, and which bucket that is depends on when its clock last moved:
//   * on another clock (an Interval behind its own Listener) it may already
//     have closed bucket N+1 when the other window hands N on — look-ahead.
//     The ticket's repro read bar 0 as 1035004 where it is 1035003;
//   * on the same clock it is N or N-1 by the join's input order (a 1 s
//     Interval beside a 60 s BucketTime read bar 0 as 1035002), and bar N's
//     keyed record can carry bar N-1's value under N's key, corrected only by
//     an unkeyed record no keyed consumer files under N.
// Refused, whatever the clocks: put every window input of a join on a window
// that stamps its bucket (BucketTime instead of Interval). The keyed form on
// another grid is already refused by the output-key flow (two event-time keys
// in one output).
//
// What is NOT refused: values from ONE unkeyed window only — a join inside an
// Interval's child whose inputs all read at its pulse, or two Refs to one
// Interval binding. They are that window's bucket, together. (Pack's
// combineLatest can still emit one record pairing a field's bucket N with
// another's N-1 before the second field lands; that is Pack's unkeyed
// behaviour, not a clock skew, and not this rule.)
//
// ACCEPTED OVER-REFUSAL: two Intervals of one period on ONE clock emit what the
// single-Interval forms above emit, but the check is structural and cannot
// see that two windows share a clock — on different clocks the same shape
// reads ahead. Refused all the same; one Interval around the join, or
// BucketTime for each input, builds.
[[noreturn]] void throwUnkeyedWindowInJoin(const std::string& type,
                                           const std::string& unkeyed,
                                           const std::string& other) {
  const std::string where = (unkeyed == other)
    ? "input '" + unkeyed + "' receives values from a window that stamps no "
      "bucket key ('Interval') and from another window"
    : "input '" + unkeyed + "' is handed on by a window that stamps no bucket "
      "key ('Interval'), beside input '" + other + "', handed on by another window";
  throw LookAheadRefused(type + ": " + where + ". A join pairs window outputs "
    "by bucket key; with no key it can only take the unkeyed window's latest "
    "value, whose bucket depends on when that window's clock last moved and on "
    "the join's input order: on another clock, a bucket after bar N "
    "(look-ahead, chart-fill D-f); on the same clock, N or N-1, filed under the "
    "wrong key (D-k, D-g). Refused rather than approximated (ENC-1857): use "
    "'BucketTime' (the same event-time timer, stamped with its bucket) for "
    "every window input of the join, on one period, or put the whole join "
    "inside one Interval's child with store reads only.");
}

void checkUnkeyedWindowInJoin(const krn::tree::JoinCensus::Join& j) {
  if (j.inputs.size() < 2) return;   // one input: nothing to pair
  std::size_t lateInputs = 0;
  for (const auto& [name, mark] : j.inputs)
    if (mark && mark->late) ++lateInputs;
  if (lateInputs < 2) return;   // beside a current value: checkJoin's (ENC-1854)
  for (const auto& [uName, uMark] : j.inputs) {
    if (!uMark) continue;
    for (const auto& u : uMark->lateFrom) {
      if (!u.unkeyed) continue;
      for (const auto& [oName, oMark] : j.inputs) {
        if (!oMark) continue;
        for (const auto& o : oMark->lateFrom) {
          if (o.origin == u.origin) continue;
          throwUnkeyedWindowInJoin(j.type, uName, oName);
        }
      }
    }
  }
}

void checkJoins(const krn::tree::JoinCensus& c) {
  for (const auto& j : c.joins) {
    checkJoin(j);
    checkUnkeyedWindowInJoin(j);   // ENC-1857
  }
}

// A fan-in's inputs are built: check it now, or once every `Let` producer is
// built when a build-wide census is collecting.
void recordJoin(const krn::tree::Deps& deps, krn::tree::JoinCensus::Join j) {
  if (deps.joins) {
    deps.joins->joins.push_back(std::move(j));
  } else {
    checkJoin(j);
    checkUnkeyedWindowInJoin(j);   // ENC-1857
  }
}

// What a GroupSplit's probe child is built into. It answers the clock
// predicates exactly as the real downstream does — so the probe's own answers
// (a childless timer binds its downstream) are the real child's — and does
// nothing else: the probe's shutdown must never reach the request's real
// downstream (a Let's consumer Tee shuts its consumers down).
class ProbeDownstream final : public krn::INode {
public:
  explicit ProbeDownstream(const std::shared_ptr<krn::INode>& real)
    : samples_(real && real->samplesAtClock()),
      advances_(real && real->bindAdvancesClock()),
      behind_(real && real->readsBehindClock()) {}
  void onValue(const krn::StreamValue&) override {}
  void shutdown() noexcept override {}
  bool samplesAtClock() const noexcept override { return samples_; }
  std::function<void()> bindAtClock(const krn::StreamValue&) override { return {}; }
  bool bindAdvancesClock() const noexcept override { return advances_; }
  bool readsBehindClock() const noexcept override { return behind_; }
private:
  const bool samples_, advances_, behind_;
};

// A GroupSplit builds its child per key, lazily, so it cannot ask a child
// whether it samples at the clock when it is constructed. Every key's child is
// built from the same JSON and has the same shape, so build ONE in a sandbox —
// its own store, a pool-less Dispatcher of its own, no strand — ask it, and
// shut it down. Nothing it builds touches the request's store, Dispatcher or
// downstream (`ProbeDownstream`).
//
// ENC-1863 (chart-fill SPEC §2.7 B, D-o): A CHILD THAT DOES NOT BUILD REFUSES
// THE SPLIT, WITH THE CHILD'S OWN MESSAGE. The per-key build runs later, when
// the key's first value arrives: at the clock a throw is logged and binds
// nothing, and on delivery it unwinds into whatever delivered the value
// (`src/nodes/GroupSplit.cpp`). Either way the client gets no error and the
// key emits nothing. The probe used to re-throw only the look-ahead refusals and
// swallow the rest, so a bad `latenessMs` (B1, B2), a timer on a timer's bind
// path (B3), a bad `by`, a wrong arity or an unknown node type in a child all
// built silently. Every key's child is built from the same JSON, so a child
// that cannot build here cannot build for any key — the only input the probe
// does not share with a per-key build is the key itself, and the probe stands
// a placeholder in for a blank one (below) so a child that reads its key from
// the split is not refused for having none. The sandbox (its own store, a
// pool-less Dispatcher, no strand) is not an input any builder refuses on.
//
// ENC-1867 (chart-fill SPEC §2.7, D-o): ONE CHILD BUILDS IN THE PROBE AND
// NEVER PER KEY — a pull read under store-write elision. The eliding
// Dispatcher seals the store's read set on its first tick, and a per-key child
// is built when its key's first value arrives, which is after that tick: its
// `AtomicAccessor` asks to declare a read on a sealed set and throws, every
// key, while the probe declares on its own sandbox store, which nothing seals.
// So a child that declared ANY pull read in the probe refuses the split when
// the request's Dispatcher elides (or the store is already sealed). The test is
// the probe store's read set, not a list of node types: whatever declares a
// read — `AtomicAccessor`, a plugin node — declares it there. A split nested
// in the child is caught by its own probe, because the sandbox Dispatcher
// carries the request's elision setting (it never ticks, so the setting
// changes nothing else). Refused even when the read would happen to work: a
// reader with a fixed `streamKey` that another branch already declared builds
// per key and emits. That is a deliberate over-refusal: whether the child
// works would depend on the rest of the tree, and for a reader keyed by the
// split on which keys the data brings, so the split's own build could not
// promise it (D-o: refuse, never approximate). Workaround: a `Listener`.
// Not covered: a build with no Dispatcher in `deps` on a store an eliding
// Dispatcher shares and has not yet sealed; no shipped builder does that.
krn::GroupSplit::ChildClock probeChildClock(const rapidjson::Value&     childSpec,
                                            const std::string&          defaultStreamKey,
                                            const krn::tree::Deps&      deps,
                                            std::shared_ptr<krn::INode> downstream) {
  // A per-key build uses the arriving value's symbol, falling back to the
  // default only for an empty one. With no default in scope (a `buildOne` with
  // an empty key) the probe still needs a key, or a child `Listener` with no
  // `streamKey` would refuse here and build fine for every real key.
  const std::string probeKey =
    blank(defaultStreamKey) ? std::string("<GroupSplit probe>") : defaultStreamKey;
  // ENC-1867: the request's split children are built after its store's read
  // set can be sealed. Mirrored into the sandbox so a split nested in this
  // child sees the same answer.
  const bool elides =
    (deps.dispatcher && deps.dispatcher->storeWriteElision()) ||
    (deps.store && deps.store->readsSealed());
  krn::util::Config probeCfg;
  probeCfg.storeWriteElision = elides;
  krn::AtomicStore probeStore;
  krn::Dispatcher  probeDisp(/*threadPool=*/nullptr, &probeStore, probeCfg);
  krn::tree::Deps probeDeps = deps;
  probeDeps.store        = &probeStore;
  probeDeps.dispatcher   = &probeDisp;
  probeDeps.pool         = nullptr;
  probeDeps.strand       = nullptr;
  probeDeps.bindingScope = nullptr;
  probeDeps.warmup       = nullptr;   // ENC-1902: a probe is not the replay's
  // ENC-1854: the probe stands in for every key's child in the request's join
  // census and hand-out marks, but only once it has built: a probe that fails
  // part-way must leave nothing behind (the real per-key build throws there).
  auto probeMark   = std::make_shared<krn::tree::HandOut>();
  auto probeCensus = std::make_shared<krn::tree::JoinCensus>();
  probeDeps.handOut = probeMark;
  probeDeps.joins   = deps.joins ? probeCensus : nullptr;

  krn::GroupSplit::ChildClock out;
  std::shared_ptr<krn::INode> probe;
  // ENC-1852, ENC-1863: every key's child would be refused the same way, at
  // run time, where nothing reports it. Refuse the split at build instead —
  // any error, not only a look-ahead one. A failed probe leaves nothing in the
  // request's census or hand-out marks (they are merged only below), and what
  // it subscribed is on its own Dispatcher, gone with this frame.
  probe = krn::tree::buildOne(childSpec, probeKey, probeDeps,
                              std::make_shared<ProbeDownstream>(downstream));
  if (probe) {
    out.samplesAtClock    = probe->samplesAtClock();
    out.bindAdvancesClock = probe->bindAdvancesClock();
    out.readsBehindClock  = probe->readsBehindClock();
    out.withholdsValue    = probe->withholdsValue();
    probe->shutdown();
    if (elides) {
      const auto reads = probeStore.readKeys();
      if (!reads.empty()) {
        std::set<std::string> names;
        for (const auto& r : reads) names.insert(r.second);
        std::string fields;
        for (const auto& n : names) {
          if (!fields.empty()) fields += ", ";
          fields += "'" + n + "'";
        }
        throw std::runtime_error(
          "GroupSplit: 'child' pull-reads the store (field " + fields + ") and "
          "storeWriteElision is on. The child is built per key when that key's "
          "first value arrives, after the first tick has sealed the store's read "
          "set, so the read is not declared at build and a key whose read was "
          "never declared emits nothing. Read the field with a 'Listener' inside "
          "the child, or outside the split, or turn storeWriteElision off "
          "(ENC-1867).");
      }
    }
    if (deps.handOut) {
      for (const auto& f : probeMark->lateFrom) deps.handOut->markLate(f);   // ENC-1857
      if (probeMark->current) deps.handOut->markCurrent();
    }
    if (deps.joins)
      for (auto& j : probeCensus->joins) deps.joins->joins.push_back(std::move(j));
  }
  return out;
}

} // namespace

// ---------- Builtin node-type registrations ----------
//
// Each entry below wraps the equivalent of the old buildOne if-branch in a
// lambda and publishes it to NodeTypeRegistry. Registration is idempotent on
// duplicates (registerNodeType returns false) so this function is safe to
// call repeatedly.
namespace krn {

void registerBuiltinNodeTypes() {
  using krn::engine::NodeTypeRegistry;
  using krn::engine::NodeBuilderFn;

  // ENC-1764: each builtin's replayable / history-depth declaration for chart
  // fill, kept beside these registrations (src/engine/Fillability.cpp).
  krn::engine::registerBuiltinFillDeclarations();

  NodeTypeRegistry::registerNodeType("Listener",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      // A pool-less Listener delivers inline (ENC-1761: pool-less builds).
      if (!deps.dispatcher)
        throw std::runtime_error("Listener: missing dispatcher");

      const std::string streamKey = strOr(v, "streamKey", defaultStreamKey);
      const std::string field     = strOr(v, "field",  "");
      if (streamKey.empty())
        throw std::runtime_error("Listener: missing 'streamKey'");
      if (field.empty())
        throw std::runtime_error("Listener: missing 'field'");

      using krn::nodes::Listener;
      // ENC-1005 / SPEC D3: the same strand as every other Listener in this
      // request. This is the site that matters for a join — corpus 86's `ask`
      // and `bid` inputs are both built here, and sharing one strand is what
      // makes them arrive in the order the Dispatcher produced them.
      auto sp = std::make_shared<Listener>(streamKey, field, downstream,
                                           deps.pool, deps.dispatcher,
                                           deps.strand);
      sp->start();
      // ENC-1854: its values are its own clock's, current wherever it sits —
      // inside a window's child too, where they bypass the pulse.
      markHandsOutCurrent(deps);
      return sp;
    });

  NodeTypeRegistry::registerNodeType("Interval",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const std::int64_t ms = periodMsOf(v);
      if (ms <= 0)
        throw std::runtime_error("Interval: positive 'ms' required");
      // ENC-1823: an Interval stamps no bucket, so it has no key to re-emit a
      // late bucket under. A declared bound would do nothing — refuse it.
      if (v.HasMember("latenessMs"))
        throw std::runtime_error("Interval: 'latenessMs' is not supported (an Interval "
          "stamps no bucket to re-emit under; use BucketTime)");
      refusePeriodTooLarge(ms, "Interval", "ms");   // ENC-1898
      refuseOffsetUnsupported(v, "Interval");   // ENC-1911

      auto child = downstream;
      if (v.HasMember("child")) {
        // ENC-1854: driven by this timer's pulse; ENC-1857: from this timer.
        const tree::Deps childDeps = tree::pulseChildDeps(deps, "Interval", v);
        child = tree::buildOne(v["child"], defaultStreamKey, childDeps, downstream);
      }

      // ENC-1761 (chart-fill D-f): no timer thread and no pool. The upstream's
      // values carry the event time that moves this Interval's clock.
      // The constructor refuses a timer on its bind path (ENC-1761), and a
      // reader behind its clock is refused here (ENC-1850). The child is
      // already built — and may hold Listeners subscribed to the Dispatcher —
      // so tear it down before the refusal unwinds (ENC-1291).
      try {
        refuseReadBehindClock("Interval", child, downstream, deps);
        auto node = std::make_shared<Interval>(std::chrono::milliseconds(ms), child,
            /*ownsChild=*/child != downstream);
        tree::markWindowHandsOut(deps, "Interval", v);   // ENC-1854, ENC-1857
        return node;
      } catch (...) {
        if (child && child != downstream) child->shutdown();
        throw;
      }
    });

  // BucketTime pulses once per period bucket of EVENT time that had data
  // (e.g. ms=60000: one pulse per minute of data, sampled as of its last
  // value), stamping each pulse with its bucket. Same JSON shape as Interval.
  NodeTypeRegistry::registerNodeType("BucketTime",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const std::int64_t ms = periodMsOf(v);
      if (ms <= 0)
        throw std::runtime_error("BucketTime: positive 'ms' required");
      refusePeriodTooLarge(ms, "BucketTime", "ms");   // ENC-1898

      // Read before the child is built, so a bad bound leaks no Listener.
      const std::int64_t latenessMs = latenessMsOf(v, "BucketTime");
      const std::int64_t offsetMs = offsetMsOf(v, ms, "BucketTime");   // ENC-1911

      auto child = downstream;
      if (v.HasMember("child")) {
        // ENC-1854: driven by this timer's pulse; ENC-1857: from this timer.
        const tree::Deps childDeps = tree::pulseChildDeps(deps, "BucketTime", v);
        child = tree::buildOne(v["child"], defaultStreamKey, childDeps, downstream);
      }

      // The constructor refuses a timer on its bind path (ENC-1761), and a
      // reader behind its clock is refused here (ENC-1850). The child is
      // already built — and may hold Listeners subscribed to the Dispatcher —
      // so tear it down before the refusal unwinds (ENC-1291).
      try {
        refuseReadBehindClock("BucketTime", child, downstream, deps);
        auto node = std::make_shared<BucketTime>(std::chrono::milliseconds(ms), child,
            /*ownsChild=*/child != downstream,
            std::chrono::milliseconds(latenessMs),
            std::chrono::milliseconds(offsetMs));
        tree::markWindowHandsOut(deps, "BucketTime", v);   // ENC-1854, ENC-1857
        return node;
      } catch (...) {
        if (child && child != downstream) child->shutdown();
        throw;
      }
    });

  // TumblingWindow taps an upstream scalar stream, buffers per (streamKey)
  // until the data's event time crosses into the next period bucket, then
  // emits one StreamValue{symbol, vector<double>} per symbol downstream and
  // clears. Pipeline-stage shape (no "child" / no "input" key) — wired via the
  // standard pipeline-array reverse-iteration in buildForRequest; the OUTER
  // caller passes `downstream`. No timer thread and no pool (ENC-1761).
  NodeTypeRegistry::registerNodeType("TumblingWindow",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const std::int64_t ms = periodMsOf(v);
      if (ms <= 0)
        throw std::runtime_error("TumblingWindow: positive 'periodMs' required");
      refusePeriodTooLarge(ms, "TumblingWindow", "periodMs");   // ENC-1898
      refuseOffsetUnsupported(v, "TumblingWindow");   // ENC-1911
      refuseReadAfterWindow(downstream, deps);   // ENC-1852
      tree::markWindowHandsOut(deps, "TumblingWindow", v);   // ENC-1854, ENC-1857

      return std::make_shared<TumblingWindow>(std::chrono::milliseconds(ms),
          downstream,
          std::chrono::milliseconds(latenessMsOf(v, "TumblingWindow")));
    });

  // ENC-1763 / chart-fill SPEC D-k — the nodes that BUCKET declare their key.
  // `BucketTime` and `TumblingWindow` stamp every output with the start of its
  // event-time bucket (`bucketStartMs`), so each declares the one event-time key
  // `time` with its period as the grid. `Interval` stamps no bucket and declares
  // none. The period is read exactly as the builders read it; a missing or
  // out-of-range one declares nothing here and the builder refuses it.
  {
    // ENC-1911: a BucketTime's key carries its declared grid offset; a
    // mistyped one declares nothing here and the builder refuses it.
    const krn::engine::NodeOutputKeysFn bucketTimeKey =
      [](const rapidjson::Value& v) -> std::vector<OutputKey> {
        const std::int64_t ms = periodMsOf(v);
        if (ms <= 0 || ms > krn::eventtime::kMaxPeriodMs) return {};
        auto o = v.FindMember("offsetMs");
        if (o != v.MemberEnd() && !o->value.IsInt64()) return {};
        return {OutputKey::eventTimeBucket(ms, offsetMsOf(v, ms, "BucketTime"))};
      };
    const krn::engine::NodeOutputKeysFn eventTimeBucketKey =
      [](const rapidjson::Value& v) -> std::vector<OutputKey> {
        const std::int64_t ms = periodMsOf(v);
        if (ms <= 0 || ms > krn::eventtime::kMaxPeriodMs) return {};
        return {OutputKey::eventTimeBucket(ms)};
      };
    NodeTypeRegistry::declareOutputKeys("BucketTime", bucketTimeKey);
    NodeTypeRegistry::declareOutputKeys("TumblingWindow", eventTimeBucketKey);
  }

  // ENC-1763 — how keys flow through the engine's COMBINATORS (the rule is in
  // krn/KeyFlow.hpp). Each mirrors where its builder sends values; the leaf
  // types (`Worker`, `Expr`, `Field`, `Filter`, `VectorReducer`,
  // `AtomicAccessor`) need nothing, because a node that neither buckets nor
  // combines passes its input's keys on, and `TumblingWindow` needs only its
  // declaration above.
  {
    using krn::KeyFlowContext;
    using krn::KeyFlowState;
    using Branches = std::vector<std::pair<std::string, KeyFlowState>>;

    // A Listener is a SOURCE: it emits the Dispatcher's raw, unstamped values.
    // Mid-chain it also forwards what reaches it, so its output mixes keyed
    // and keyless values — which, as at any merge, carries no keys.
    // ENC-1840: a mid-chain Listener forwards what reaches it, so member-wise
    // and keyed values (KeyFlowState::memberwiseAt, mayKeys) still pass
    // through it, though its output reliably carries no key.
    NodeTypeRegistry::declareKeyFlow("Listener",
      [](const rapidjson::Value&, const KeyFlowState& in, KeyFlowContext&,
         const std::string&) {
        KeyFlowState out;
        out.memberwiseAt = in.memberwiseAt;
        out.mayKeys      = in.mayKeys;
        out.reach        = in.reach;          // ENC-1851, with mayKeys
        out.reachUnknown = in.reachUnknown;
        out.reachFrom    = in.reachFrom;
        out.skewed       = in.skewed;
        out.perSymbolClocks = in.perSymbolClocks;
        out.refTags      = in.refTags;
        return out;
      });

    // The timers' upstream only moves their clock; the child receives the
    // PULSES. A BucketTime pulse carries its bucket, an Interval pulse none.
    NodeTypeRegistry::declareKeyFlow("BucketTime",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        // ENC-1853: its clock drops what is older than its own lateness, so a
        // re-send from a window upstream must reach no further back than that.
        const std::int64_t ms = periodMsOf(v);
        // ENC-1898: key flow runs before the builder, so refuse an over-limit
        // period here, by name, before `ms * 1e6` can overflow.
        refusePeriodTooLarge(ms, "BucketTime", "ms");
        KeyFlowContext::refuseShortLateness(in, v, ms * 1'000'000, "BucketTime", path);
        KeyFlowState pulse = ctx.declared(v, path);
        auto c = v.FindMember("child");
        return c == v.MemberEnd() ? pulse : ctx.flow(c->value, pulse, path + ".child");
      });
    NodeTypeRegistry::declareKeyFlow("Interval",
      [](const rapidjson::Value& v, const KeyFlowState&, KeyFlowContext& ctx,
         const std::string& path) {
        auto c = v.FindMember("child");
        return c == v.MemberEnd() ? KeyFlowState{}
                                  : ctx.flow(c->value, KeyFlowState{}, path + ".child");
      });

    // Chain: stages[0] receives the input, each later stage the one before.
    NodeTypeRegistry::declareKeyFlow("Chain",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        KeyFlowState st = in;
        auto s = v.FindMember("stages");
        if (s == v.MemberEnd() || !s->value.IsArray()) return st;
        const auto arr = s->value.GetArray();
        for (rapidjson::SizeType i = 0; i < arr.Size(); ++i)
          st = ctx.flow(arr[i], st, path + ".stages[" + std::to_string(i) + "]");
        return st;
      });

    // Branches that all receive the input and all feed one output.
    //
    // ENC-1840: `memberwiseType` names a node whose branches each deliver their
    // OWN value for one input — an Aggregate's members, forwarded one by one
    // under the bucket of the value that released the tuple (join-correctness
    // SPEC Q5), or a Tee's outputs. With two or more branches and any of them
    // keyed, that is several different values under one bucket key, so the
    // output is marked member-wise (KeyFlowState::memberwiseAt) and a node
    // keeping one value per key refuses it. A keyed branch beside a keyless
    // one is SOMETIMES keyed, which is enough. A Switch routes each value to
    // one case, so it passes null.
    // ENC-1851 (review F1): a `by:"none"` join keeps ONE state for every
    // symbol. An input whose buckets come from per-symbol clocks (a GroupSplit
    // of windows) has no frontier that bounds a slower symbol's buckets: its
    // reach is unknown there (only the safety cap evicts), and the join's
    // output carries that skew on.
    static const auto joinsSymbols = [](const rapidjson::Value& v,
                                        std::vector<KeyFlowState>& inputs,
                                        KeyFlowState& out) {
      auto by = v.FindMember("by");
      const bool none = by != v.MemberEnd() && by->value.IsString() &&
                        std::strcmp(by->value.GetString(), "none") == 0;
      if (!none) return;
      for (auto& i : inputs)
        if (i.perSymbolClocks) { i.skewed = true; out.skewed = true; }
      out.perSymbolClocks = false;
    };
    // ENC-1851: `boundType` names a join that keeps per-bucket history over
    // these branches (its inputs), bounded by their reach.
    auto arrayBranches = [](const char* member, const char* memberwiseType,
                            const char* boundType = nullptr) {
      return [member, memberwiseType, boundType](
                 const rapidjson::Value& v, const KeyFlowState& in,
                 KeyFlowContext& ctx, const std::string& path) {
        Branches b;
        auto m = v.FindMember(member);
        if (m != v.MemberEnd() && m->value.IsArray()) {
          const auto arr = m->value.GetArray();
          for (rapidjson::SizeType i = 0; i < arr.Size(); ++i) {
            const std::string p = path + "." + member + "[" + std::to_string(i) + "]";
            b.emplace_back(p, ctx.flow(arr[i], in, p));
          }
        }
        if (std::strcmp(member, "cases") == 0) {   // Switch's fallback branch
          auto d = v.FindMember("default");
          if (d != v.MemberEnd())
            b.emplace_back(path + ".default", ctx.flow(d->value, in, path + ".default"));
        }
        KeyFlowState out = ctx.merge(b);
        if (boundType) {
          std::vector<KeyFlowState> inputs;
          for (const auto& br : b) inputs.push_back(br.second);
          joinsSymbols(v, inputs, out);
          ctx.boundHistory(v, out, inputs, boundType, path);
        }
        if (memberwiseType && b.size() >= 2) {
          bool keyed = false;
          for (const auto& br : b) keyed = keyed || !br.second.mayKeys.empty();
          if (keyed) out.memberwiseAt = std::string(memberwiseType) + " at " + path;
        } else if (!memberwiseType && out.memberwiseAt.empty()) {
          // Switch (ENC-1840 review): it routes each input value to ONE case,
          // so cases that only pass the routed value's keys on are fine. But a
          // case that buckets for itself — its own source (a Listener head, a
          // Ref) or its own window over the values routed to it — emits per
          // bucket on its own, and beside any other keyed case two different
          // values reach the output under one key.
          int keyedCases = 0;
          bool ownBuckets = false;
          for (const auto& br : b) {
            if (br.second.mayKeys.empty()) continue;
            ++keyedCases;
            const bool passThrough = br.second.declaredAt == in.declaredAt &&
                                     br.second.mayKeys == in.mayKeys;
            ownBuckets = ownBuckets || !passThrough;
          }
          if (keyedCases >= 2 && ownBuckets)
            out.memberwiseAt = "Switch at " + path +
                               " (two or more cases emit keyed values of their own)";
        }
        return out;
      };
    };
    NodeTypeRegistry::declareKeyFlow("Tee", arrayBranches("outputs", "Tee"));
    NodeTypeRegistry::declareKeyFlow("Switch", arrayBranches("cases", nullptr));
    // ENC-1851: an Aggregate keeps one tuple per bucket key for re-sends,
    // bounded by the lateness its inputs reach it with.
    NodeTypeRegistry::declareKeyFlow("Aggregate",
      [agg = arrayBranches("inputs", "Aggregate", "Aggregate")](
          const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
          const std::string& path) {
        KeyFlowState out = agg(v, in, ctx, path);
        KeyFlowContext::refuseNonTimeKeys(out, "Aggregate", path);   // ENC-1834
        return out;
      });

    // ENC-1840 — the nodes that keep ONE contribution per bucket key (chart-
    // fill D-g: a re-sent bucket replaces its earlier view) refuse member-wise
    // input. TumblingWindow then buckets (its declaration replaces the keys);
    // Worker passes its input's keys on.
    NodeTypeRegistry::declareKeyFlow("TumblingWindow",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        KeyFlowContext::refuseMemberwise(in, "TumblingWindow", path);
        const std::int64_t ms = periodMsOf(v);
        refusePeriodTooLarge(ms, "TumblingWindow", "periodMs");   // ENC-1898, as BucketTime
        KeyFlowContext::refuseMisalignedRollup(in, ms * 1'000'000, "TumblingWindow", path);
        KeyFlowContext::refuseShortLateness(in, v, ms * 1'000'000,
                                            "TumblingWindow", path);   // ENC-1853
        return ctx.declared(v, path);
      });
    NodeTypeRegistry::declareKeyFlow("Worker",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        KeyFlowContext::refuseMemberwise(in, "Worker", path);
        KeyFlowContext::refuseNonTimeKeys(in, "Worker", path);   // ENC-1834
        ctx.boundHistory(v, in, {}, "Worker", path);   // ENC-1851
        return in;
      });

    NodeTypeRegistry::declareKeyFlow("Pack",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        Branches b;
        auto f = v.FindMember("fields");
        if (f != v.MemberEnd() && f->value.IsObject())
          for (auto it = f->value.MemberBegin(); it != f->value.MemberEnd(); ++it) {
            const std::string p = path + ".fields." + it->name.GetString();
            b.emplace_back(p, ctx.flow(it->value, in, p));
          }
        // ENC-1840: a Pack joins its fields into one record, so two fields
        // reading one Let binding do not meet as separate values (refsMeet =
        // false). A field that is ITSELF member-wise still is: the Pack emits
        // one record per member, all under one key, so the mark is kept.
        KeyFlowState out = ctx.merge(b, /*refsMeet=*/false);
        KeyFlowContext::refuseNonTimeKeys(out, "Pack", path);         // ENC-1834
        std::vector<KeyFlowState> inputs;                              // ENC-1851
        for (const auto& br : b) inputs.push_back(br.second);
        joinsSymbols(v, inputs, out);
        ctx.boundHistory(v, out, inputs, "Pack", path);
        return out;
      });

    // GroupSplit routes each value into a per-group child built from one
    // JSON, so the child's flow is every group's flow (and is reported at
    // subscribe, though the child is built lazily).
    const krn::engine::NodeKeyFlowFn splitFlow =
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        auto c = v.FindMember("child");
        if (c == v.MemberEnd()) return in;
        KeyFlowState out = ctx.flow(c->value, in, path + ".child");
        // ENC-1851: a bucketing node inside the child runs once per symbol,
        // each instance on its own event-time clock.
        if (out.reachFrom != in.reachFrom || out.reach != in.reach)
          out.perSymbolClocks = true;
        return out;
      };
    NodeTypeRegistry::declareKeyFlow("GroupSplit", splitFlow);
    NodeTypeRegistry::declareKeyFlow("SymbolSplit", splitFlow);

    // Let: the body receives the input; each binding, built only when a Ref
    // names it, is fed the same input in the Let's enclosing scope.
    NodeTypeRegistry::declareKeyFlow("Let",
      [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext& ctx,
         const std::string& path) {
        auto bnd  = v.FindMember("bindings");
        auto body = v.FindMember("body");
        if (bnd == v.MemberEnd() || body == v.MemberEnd()) return in;
        ctx.enterScope(bnd->value, in, path, &body->value);
        KeyFlowState out;
        try {
          out = ctx.flow(body->value, in, path + ".body");
        } catch (...) {
          ctx.leaveScope();
          throw;
        }
        ctx.leaveScope();
        return out;
      });
    NodeTypeRegistry::declareKeyFlow("Ref",
      [](const rapidjson::Value& v, const KeyFlowState&, KeyFlowContext& ctx,
         const std::string& path) {
        auto n = v.FindMember("name");
        return (n == v.MemberEnd() || !n->value.IsString())
                 ? KeyFlowState{}
                 : ctx.ref(n->value.GetString(), path);
      });
  }

  // VectorReducer consumes one StreamValue{vector<double>} per upstream
  // emit (typically from TumblingWindow), applies `fn` from the shared
  // FunctionMap registry, and forwards a scalar downstream. Pipeline-
  // stage shape; reuses the same registry Worker resolves through, but
  // consumes FunctionMap's native double(vector<double>) signature
  // directly — no variant-typed adapter needed.
  NodeTypeRegistry::registerNodeType("VectorReducer",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& /*deps*/, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("fn") || !v["fn"].IsString())
        throw std::runtime_error("VectorReducer: missing 'fn'");
      const std::string fn = v["fn"].GetString();
      krn::Func reducer;
      try {
        reducer = krn::FunctionMap::instance().getFunction(fn);
      } catch (...) {
        throw std::runtime_error("VectorReducer: unknown fn '" + fn + "'");
      }
      return std::make_shared<VectorReducer>(std::move(reducer), downstream);
    });

  NodeTypeRegistry::registerNodeType("AtomicAccessor",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!deps.store)
        throw std::runtime_error("AtomicAccessor: missing store");

      const std::string streamKey = strOr(v, "streamKey", defaultStreamKey);
      const std::string field     = strOr(v, "field",  "");
      if (field.empty())
        throw std::runtime_error("AtomicAccessor: missing 'field'");

      return std::make_shared<AtomicAccessor>(streamKey, field, deps.store, downstream,
                                              warmGate(deps));
    });

  NodeTypeRegistry::registerNodeType("Worker",
    [](const rapidjson::Value& v, const std::string&,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      auto fn = fnFromName(v);
      return std::make_shared<Worker>(std::move(fn), downstream,
                                      tree::historyBoundFor(deps, v).maxKeys);   // ENC-1851
    });

  NodeTypeRegistry::registerNodeType("Aggregate",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      // ENC-1291 / SPEC D2. EVERYTHING IS VALIDATED BEFORE ANYTHING IS BUILT.
      // `Listener`/`Interval`/`BucketTime` builders subscribe and spawn threads
      // as they are constructed, so a late throw costs real work (SPEC section
      // 1.5 measured what a partially-built, rejected subscription used to
      // leave behind). The RAII `Unwind` guard in buildForRequest now cleans
      // that up, but not building it in the first place is cheaper — the
      // validate-before-build order the request-level checks in
      // buildForRequest also follow.
      // `sizeOr` gates on `IsUint()`, so a present-but-wrongly-typed `arity`
      // (`2.0`, `"2"`, `-1`) silently takes the default and used to be reported
      // as "positive 'arity' required" — true, but it sends the author looking
      // for a missing field they did supply. Separate the two complaints
      // (ENC-1291; nothing covered this before
      // `NonIntegerArityIsRefusedForTheRightReason`).
      if (v.HasMember("arity") && !v["arity"].IsUint())
        throw std::runtime_error(
          "Aggregate: 'arity' must be a non-negative whole number");

      const std::size_t arity = sizeOr(v, "arity", 0);
      if (arity == 0)
        throw std::runtime_error("Aggregate: positive 'arity' required");

      if (!v.HasMember("inputs") || !v["inputs"].IsArray())
        throw std::runtime_error("Aggregate: 'inputs' must be an array");

      const auto& inputArr = v["inputs"];
      const std::size_t inputCount = inputArr.Size();
      if (inputCount == 0)
        throw std::runtime_error("Aggregate: empty 'inputs' array");

      // ENC-1291 / SPEC D2: `arity` used to be read by `sizeOr` and NEVER
      // compared to `inputs.size()`, so `{"arity":2,"inputs":[a,b,c,d,e]}`
      // built happily and then joined by value count. Now that an input's
      // identity IS its port index, the two numbers are the same number said
      // twice and a disagreement is unresolvable: there is no defensible
      // reading of "2 of these 5 inputs". Refuse it, naming BOTH counts so the
      // author can see which one they meant.
      //
      // Measured against the checked-in corpus at the commit that introduced
      // this: 0 of 272 `tests/treebuilder/corpus_requests.json` entries are
      // refused — all 52 `Aggregate` requests already agree (49 are 2/2, two
      // are 3/3, one is 4/4). So this costs the corpus nothing and forum
      // nothing (`internal/pipelinetranslate/translator.go:160` already
      // documents the contract as "arity must match"); it closes the door on a
      // hand-written request that silently means something the engine cannot
      // express.
      if (arity != inputCount)
        throw std::runtime_error(
          "Aggregate: 'arity' is " + std::to_string(arity) +
          " but 'inputs' declares " + std::to_string(inputCount) +
          " input(s) — they must be equal. A fan-in's inputs are addressed by "
          "position (SPEC specs/2026-09-20-krn-join-correctness D2), so "
          "'arity' is just the length of 'inputs' and cannot disagree with it.");

      // ENC-1292 / SPEC D1 — the declared correlation key. Validated with
      // everything else, BEFORE anything is constructed (see the note at the
      // top of this builder): a refused `by` must not leave a subscribed
      // Listener behind.
      const krn::JoinBy by = joinByFor(v, "Aggregate", defaultStreamKey);

      // `defaultStreamKey` is the request's own top-level `streamKey` (or the
      // group's symbol inside a GroupSplit, which is the same question asked
      // one level down). It is the join's output identity under `by:"none"`
      // and is ignored under the default — SPEC section 5 Q6 and
      // include/krn/nodes/JoinBy.hpp.
      auto agg = std::make_shared<Aggregate>(arity, downstream, by,
                                             defaultStreamKey,
                                             tree::historyBoundFor(deps, v).inputReachMs);   // ENC-1851

      // ENC-1291: a throw on input N must not strand inputs 0..N-1. See
      // SubBuildUnwind above.
      SubBuildUnwind unwind;
      unwind.keep(agg);

      std::vector<std::shared_ptr<INode>> roots;
      std::vector<std::weak_ptr<INode>>   clockTargets;   // ENC-1290 (D5/Q1)
      roots.reserve(inputCount + 1);
      std::size_t idx = 0;
      tree::JoinCensus::Join join{"Aggregate", {}};   // ENC-1854
      for (auto& it : inputArr.GetArray()) {
        // ENC-1291 / SPEC D2: each declared input terminates in its OWN
        // indexed port, so the join knows which input a value came from
        // without anything being added to StreamValue. `agg` owns the port;
        // the port holds only a weak_ptr back (include/krn/nodes/InputPort.hpp
        // documents why that direction is forced).
        auto port = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), idx);
        agg->addPort(port);
        // ENC-1854: each input gets its own hand-out mark, feeding this one's.
        const tree::Deps inDeps = joinInputDeps(deps);
        join.inputs.emplace_back("inputs[" + std::to_string(idx++) + "]",
                                 inDeps.handOut);
        auto inHead = tree::buildOne(it, defaultStreamKey, inDeps, port);
        // A declared input with no Listener anywhere in it (AtomicAccessor and
        // friends) has no clock of its own; the request's head Listener is it.
        // An input that carries a Listener is already Dispatcher-driven and
        // must NOT be driven a second time.
        if (!declaredInputIsSelfClocked(it)) {
          clockTargets.emplace_back(inHead);
          markClockDriven(inDeps, inHead);   // ENC-1854
        }
        unwind.keep(inHead);
        roots.push_back(std::move(inHead));
      }

      // Keep Aggregate alive alongside input heads — Listeners hold only a
      // weak_ptr to their downstream, so without this the Aggregate would be
      // destroyed when the local shared_ptr goes out of scope.
      // NOTE (ENC-1290): this makes `roots` a LIFECYCLE list, not a list of
      // input heads. It is deliberately not the clock's fan-out set — see the
      // CompositeRoot comment.
      roots.push_back(agg);

      recordJoin(deps, std::move(join));   // ENC-1854; may refuse (unwinds)
      unwind.disarm();
      return std::make_shared<CompositeRoot>(std::move(roots),
                                             std::move(clockTargets));
    });

  // Canonical name "GroupSplit"; "SymbolSplit" registered as a legacy alias
  // for back-compat with pre-rename request payloads (Q5 of the engine /
  // connector split decision matrix). Drop the alias when the deprecation
  // window closes.
  auto groupSplitBuilder =
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("child"))
        throw std::runtime_error("GroupSplit: missing 'child'");

      // ENC-1822 review: the child is built LAZILY, after every enclosing
      // builder has returned — including a `Let`'s, whose binding scope lives
      // on that builder's stack. A `Ref` in the child would resolve through a
      // dangling pointer. Refuse it at build time rather than crash later. A
      // `Ref` bound by a `Let` inside the child itself is fine.
      std::vector<std::string> boundInChild;
      if (containsFreeRef(v["child"], boundInChild))
        throw std::runtime_error(
          "GroupSplit: 'child' may not contain a 'Ref' to a binding made "
          "outside it. The child is built per key, when the first value for "
          "that key arrives, which is after the enclosing 'Let' has finished "
          "building, so its bindings cannot be resolved there. Put the 'Let' "
          "inside the split's child instead (ENC-1822).");

      // Deep-copy so the factory lambda owns the JSON independently of the
      // caller's stack-local Document.
      auto childDoc = std::make_shared<rapidjson::Document>();
      childDoc->CopyFrom(v["child"], childDoc->GetAllocator());

      // No binding scope outlives this builder (see the refusal above).
      tree::Deps lazyDeps = deps;
      lazyDeps.bindingScope = nullptr;
      // ENC-1854: a per-key build happens after this build's census was
      // checked; the probe below stands in for every key's child there.
      lazyDeps.handOut = nullptr;
      lazyDeps.joins   = nullptr;
      // ENC-1851: the history bounds are keyed by JSON address, so carry the
      // child's over to the copy it will be built from — and ONLY the child's:
      // the request's own JSON may be freed before a lazy build, and a later
      // allocation at one of its addresses must not find a stale bound.
      if (deps.historyBounds) {
        auto moved = std::make_shared<tree::HistoryBounds>();
        tree::readdressHistoryBounds(*deps.historyBounds, v["child"], *childDoc, *moved);
        lazyDeps.historyBounds = std::move(moved);
      }

      // ENC-1902 (chart-fill SPEC D-p, M4): in a replay (a warm-up ledger is
      // kept), each key's child is recorded into a ledger of its own, which
      // the split asks (`GroupSplit::warmupSatisfied`) and reports through
      // its own entry in the request's ledger.
      GroupSplit::ProbedFactory f =
        [childDoc, defaultStreamKey, lazyDeps, downstream](const std::string& sym) {
          tree::Deps childDeps = lazyDeps;
          GroupSplit::WarmthProbe probe;
          if (lazyDeps.warmup) {
            auto ledger = std::make_shared<engine::WarmupLedger>(lazyDeps.warmup->config());
            childDeps.warmup = ledger;
            probe = [ledger] { return ledger->status().satisfied(); };
          }
          auto child = tree::buildOne(*childDoc,
                                      sym.empty() ? defaultStreamKey : sym,
                                      childDeps, downstream);
          return std::pair<std::shared_ptr<INode>, GroupSplit::WarmthProbe>{
              std::move(child), std::move(probe)};
        };
      // ENC-1822: a child whose head would forward an arriving value as a
      // Listener's own data is only materialized per key; the incoming value
      // is not handed to it. Inside a join that value is the join's clock.
      const bool deliverToChild = !valueReachesAListener(v["child"]);
      // ENC-1850: whether the split is a clock hop depends on its child,
      // which is not built yet — probe one (see `probeChildClock`).
      const GroupSplit::ChildClock childClock =
        probeChildClock(v["child"], defaultStreamKey, deps, downstream);
      return std::make_shared<GroupSplit>(std::move(f), deliverToChild, childClock);
    };
  NodeTypeRegistry::registerNodeType("GroupSplit", groupSplitBuilder);
  NodeTypeRegistry::registerNodeType("SymbolSplit", groupSplitBuilder);

  NodeTypeRegistry::registerNodeType("Chain",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("stages") || !v["stages"].IsArray())
        throw std::runtime_error("Chain: 'stages' must be an array");

      const auto& stages = v["stages"];
      if (stages.Size() == 0)
        throw std::runtime_error("Chain: 'stages' must not be empty");

      // Built tail-first. A throw on stage i must not strand the stages
      // already built after it (ENC-1291's hole, one level down).
      SubBuildUnwind unwind;
      std::vector<std::shared_ptr<INode>> built;   // downstream first
      built.reserve(stages.Size());
      auto curDown = downstream;
      tree::Deps stageDeps = deps;   // ENC-1852: moved up one stage per build
      for (size_t i = stages.Size(); i > 0; --i) {
        curDown = tree::buildOne(stages[static_cast<rapidjson::SizeType>(i - 1)],
                                 defaultStreamKey, stageDeps, curDown);
        unwind.keep(curDown);
        built.push_back(curDown);
        stageDeps = tree::feeding(stageDeps, curDown);
      }
      unwind.disarm();
      if (built.size() == 1) return curDown;   // a one-stage Chain is its stage

      // ENC-1829: the caller keeps only the head; the Chain must own the rest.
      std::reverse(built.begin(), built.end());
      return std::make_shared<ChainRoot>(std::move(built));
    });

  // Tee fans each incoming value out to every output subtree, unchanged. Each
  // entry of "outputs" is built as an independent subtree terminating in the
  // shared `downstream`, so a Tee taps one upstream value into N parallel
  // branches. It owns (and shuts down) every branch it built; a Let's Ref
  // fan-out is a Tee over BORROWED outputs, which it never shuts (ENC-1837).
  NodeTypeRegistry::registerNodeType("Tee",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("outputs") || !v["outputs"].IsArray())
        throw std::runtime_error("Tee: 'outputs' must be an array");

      const auto& arr = v["outputs"];
      if (arr.Size() == 0)
        throw std::runtime_error("Tee: 'outputs' must not be empty");

      // ENC-1832: a throw on output N must not strand outputs 0..N-1 (the
      // hole ENC-1291 closed for the fan-ins and ENC-1829 for Chain).
      SubBuildUnwind unwind;
      std::vector<std::shared_ptr<INode>> outs;
      outs.reserve(arr.Size());
      for (auto& it : arr.GetArray()) {
        outs.push_back(tree::buildOne(it, defaultStreamKey, deps, downstream));
        unwind.keep(outs.back());
      }

      auto tee = std::make_shared<Tee>(std::move(outs));
      unwind.disarm();
      return tee;
    });

  // Pack assembles N named input subtrees into a keyed Record per symbol
  // (combineLatest). Shape: {"type":"Pack","fields":{"o":<sub>,"h":<sub>,...}}.
  // Each field's input is built terminating in a per-field InputPort; the Pack
  // owns the ports and emits the Record into the shared `downstream`. Mirrors
  // Aggregate's fan-in ownership (CompositeRoot holds the input heads + Pack).
  NodeTypeRegistry::registerNodeType("Pack",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("fields") || !v["fields"].IsObject())
        throw std::runtime_error("Pack: 'fields' must be an object");

      const auto& fobj = v["fields"];
      if (fobj.MemberCount() == 0)
        throw std::runtime_error("Pack: 'fields' must not be empty");

      std::vector<std::string> names;
      names.reserve(fobj.MemberCount());
      for (auto it = fobj.MemberBegin(); it != fobj.MemberEnd(); ++it)
        names.push_back(it->name.GetString());

      // ENC-1292 / SPEC D1 — same declared join key as Aggregate's, same
      // closed vocabulary, same output identity rule under `by:"none"`.
      const krn::JoinBy by = joinByFor(v, "Pack", defaultStreamKey);

      // ENC-1720 (D13): the request's declared emit policy, carried in Deps.
      auto pack = std::make_shared<Pack>(names, downstream, by,
                                         defaultStreamKey, deps.emit,
                                         tree::historyBoundFor(deps, v).inputReachMs);   // ENC-1851

      SubBuildUnwind unwind;          // ENC-1291, same hole as Aggregate's
      unwind.keep(pack);

      std::vector<std::shared_ptr<INode>> roots;
      std::vector<std::weak_ptr<INode>>   clockTargets;   // ENC-1290 (D5/Q1)
      roots.reserve(fobj.MemberCount() + 1);
      std::size_t idx = 0;
      tree::JoinCensus::Join join{"Pack", {}};   // ENC-1854
      for (auto it = fobj.MemberBegin(); it != fobj.MemberEnd(); ++it, ++idx) {
        auto port = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), idx);
        pack->addPort(port);
        // ENC-1854: each field gets its own hand-out mark, feeding this one's.
        const tree::Deps inDeps = joinInputDeps(deps);
        join.inputs.emplace_back(std::string("fields.") + it->name.GetString(),
                                 inDeps.handOut);
        auto inHead = tree::buildOne(it->value, defaultStreamKey, inDeps, port);
        if (!declaredInputIsSelfClocked(it->value)) {
          clockTargets.emplace_back(inHead);
          markClockDriven(inDeps, inHead);   // ENC-1854
        }
        unwind.keep(inHead);
        roots.push_back(std::move(inHead));
      }
      roots.push_back(pack);   // lifecycle, NOT a clock target (ENC-1290)

      recordJoin(deps, std::move(join));   // ENC-1854; may refuse (unwinds)
      unwind.disarm();
      return std::make_shared<CompositeRoot>(std::move(roots),
                                             std::move(clockTargets));
    });

  // Field extracts one named field from a Record flowing through. Pipeline
  // stage: {"type":"Field","name":"o"}. The inverse of Pack.
  NodeTypeRegistry::registerNodeType("Field",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& /*deps*/, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const std::string name = strOr(v, "name", "");
      if (name.empty())
        throw std::runtime_error("Field: missing 'name'");
      return std::make_shared<Field>(name, downstream);
    });

  // Expr evaluates a compiled expression over each incoming value. Shape:
  // {"type":"Expr","expr":<expression-tree>}. A Record input exposes its fields
  // as named refs; a scalar is exposed as ref "value". The expression is
  // compiled once here (compile() throws on malformed input -> surfaces as a
  // build error). Compose Pack -> Expr to read several named inputs.
  NodeTypeRegistry::registerNodeType("Expr",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& /*deps*/, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("expr"))
        throw std::runtime_error("Expr: missing 'expr'");
      auto fn = krn::expr::compile(v["expr"]);
      return std::make_shared<ExprNode>(std::move(fn), downstream);
    });

  // Filter forwards each value unchanged iff a predicate expression over it is
  // truthy. Shape: {"type":"Filter","when":<expression-tree>}. The predicate
  // is compiled once (compile() throws on malformed -> build error).
  NodeTypeRegistry::registerNodeType("Filter",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& /*deps*/, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("when"))
        throw std::runtime_error("Filter: missing 'when'");
      auto pred = krn::expr::compile(v["when"]);
      return std::make_shared<Filter>(std::move(pred), downstream);
    });

  // Switch routes each value to one of N case branches by a selector expression
  // (rounded to an index); out-of-range routes to the optional default branch
  // or drops. Shape: {"type":"Switch","select":<expr>,"cases":[<sub>,...],
  // "default":<sub>?}. Each branch is built terminating in the shared
  // `downstream`. The selector is compiled once (throws on malformed).
  NodeTypeRegistry::registerNodeType("Switch",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("select"))
        throw std::runtime_error("Switch: missing 'select'");
      if (!v.HasMember("cases") || !v["cases"].IsArray())
        throw std::runtime_error("Switch: 'cases' must be an array");
      const auto& arr = v["cases"];
      if (arr.Size() == 0)
        throw std::runtime_error("Switch: 'cases' must not be empty");

      auto sel = krn::expr::compile(v["select"]);

      // ENC-1832: a throw on a later case, or on the default, must not strand
      // the cases already built (same hole as Tee's, above).
      SubBuildUnwind unwind;
      std::vector<std::shared_ptr<INode>> cases;
      cases.reserve(arr.Size());
      for (auto& it : arr.GetArray()) {
        cases.push_back(tree::buildOne(it, defaultStreamKey, deps, downstream));
        unwind.keep(cases.back());
      }

      std::shared_ptr<INode> def;
      if (v.HasMember("default")) {
        def = tree::buildOne(v["default"], defaultStreamKey, deps, downstream);
        unwind.keep(def);
      }

      auto sw = std::make_shared<Switch>(std::move(sel), std::move(cases), std::move(def));
      unwind.disarm();
      return sw;
    });

  // Ref taps a named let-binding (ENC-647). It registers its downstream as a
  // consumer of the binding in the active scope and returns a no-op stub — the
  // binding's producer (built by the enclosing Let) fans its values into this
  // downstream via a borrowing Tee (ENC-1837). Errors if used outside a Let or naming an unknown
  // binding.
  NodeTypeRegistry::registerNodeType("Ref",
    [](const rapidjson::Value& v, const std::string& /*defaultStreamKey*/,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const std::string name = strOr(v, "name", "");
      if (name.empty())
        throw std::runtime_error("Ref: missing 'name'");
      if (!downstream)
        throw std::runtime_error("Ref: '" + name + "' has no downstream consumer");

      tree::BindingScope* s = deps.bindingScope;
      while (s && !(s->bindings && s->bindings->HasMember(name.c_str())))
        s = s->parent;
      if (!s)
        throw std::runtime_error("Ref: unknown binding '" + name + "'");

      s->consumers[name].push_back(downstream);
      // ENC-1852: the binding's value travels to `downstream`, so its
      // producer is built with what reads after it.
      s->consumerReads[name].push_back(
        {tree::readsWhenHanded(downstream) || deps.downstreamReads,
         deps.afterDownstreamReads});
      // ENC-1854: and is joined where this Ref's downstream is.
      s->consumerHandOut[name].push_back(deps.handOut);
      return std::make_shared<RefStub>();
    });

  // Let defines named bindings reusable by Ref across its body, turning the
  // tree into a reuse DAG. Shape: {"type":"Let","bindings":{name:<producer>},
  // "body":<subtree-with-Refs>}. Two passes: (1) build the body under a fresh
  // scope so Refs register their consumers; (2) for each referenced binding,
  // build its producer ONCE feeding a Tee over its consumers (or the
  // lone consumer directly). The consumers are borrowed, so the fan-out never
  // shuts them down (ENC-1837). Unreferenced bindings are not built. Producers see the
  // OUTER scope only, so sibling bindings can't reference each other — no
  // cycles, preserving the bounded/total invariant.
  NodeTypeRegistry::registerNodeType("Let",
    [](const rapidjson::Value& v, const std::string& defaultStreamKey,
       const tree::Deps& deps, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      if (!v.HasMember("bindings") || !v["bindings"].IsObject())
        throw std::runtime_error("Let: 'bindings' must be an object");
      if (!v.HasMember("body") || !v["body"].IsObject())
        throw std::runtime_error("Let: 'body' must be an object");

      const auto& bindings = v["bindings"];

      // Pass 1: build the body under a fresh scope; Refs register consumers.
      // ENC-1854: an input that is a `Ref` is known late only once its
      // producer is built, after the body. With no build-wide census, this Let
      // collects its own and checks it at its end.
      std::shared_ptr<tree::JoinCensus> ownCensus;
      tree::Deps letDeps = deps;
      if (!letDeps.joins) {
        ownCensus = std::make_shared<tree::JoinCensus>();
        letDeps.joins = ownCensus;
      }

      tree::BindingScope scope;
      scope.bindings = &bindings;
      scope.parent   = deps.bindingScope;
      tree::Deps bodyDeps = letDeps;
      bodyDeps.bindingScope = &scope;
      SubBuildUnwind unwind;          // ENC-1291, same hole as Aggregate's
      auto bodyHead = tree::buildOne(v["body"], defaultStreamKey, bodyDeps, downstream);
      unwind.keep(bodyHead);

      // Pass 2: build each referenced binding's producer once -> Tee/consumer.
      std::vector<std::shared_ptr<INode>> roots;
      std::vector<std::weak_ptr<INode>>   clockTargets;   // ENC-1290 (D5/Q1)
      for (auto& [name, consumers] : scope.consumers) {
        if (consumers.empty()) continue;

        std::shared_ptr<INode> sink;
        if (consumers.size() == 1) {
          sink = consumers.front();
        } else {
          // Borrowed consumers: a Tee over Outputs::Borrowed, so tearing the Let
          // down never shuts a node the Let did not build (ENC-1837).
          auto fan = std::make_shared<Tee>(consumers, Tee::Outputs::Borrowed);
          roots.push_back(fan);  // own the fan-out (a Listener producer holds it weakly)
          sink = fan;            // lifecycle, NOT a clock target (ENC-1290)
        }

        // ENC-1852: what reads after the producer is what reads at or after
        // its consumers. Through the Tee, a consumer that samples is bound
        // at the clock, so for it only what follows it counts; any other is
        // handed the value, so it and what follows it count.
        tree::Deps prodDeps = letDeps;
        // ENC-1854: the producer's values are joined wherever its Refs are.
        prodDeps.handOut = std::make_shared<tree::HandOut>();
        for (const auto& h : scope.consumerHandOut[name])
          if (h) prodDeps.handOut->feeds.push_back(h);
        prodDeps.downstreamReads      = false;
        prodDeps.afterDownstreamReads = false;
        const auto& reads = scope.consumerReads[name];
        for (std::size_t c = 0; c < consumers.size() && c < reads.size(); ++c) {
          prodDeps.downstreamReads = prodDeps.downstreamReads || reads[c].reads;
          const bool bound = consumers[c] && consumers[c]->samplesAtClock();
          prodDeps.afterDownstreamReads = prodDeps.afterDownstreamReads ||
            (bound ? reads[c].afterReads : reads[c].reads);
        }

        auto prodHead =
          tree::buildOne(bindings[name.c_str()], defaultStreamKey, prodDeps, sink);
        if (!declaredInputIsSelfClocked(bindings[name.c_str()])) {
          clockTargets.emplace_back(prodHead);
          markClockDriven(prodDeps, prodHead);   // ENC-1854
        }
        unwind.keep(prodHead);
        roots.push_back(prodHead);
      }

      // The body is a declared input head too — it is the branch that reaches
      // `downstream`, so a body with no Listener of its own is exactly what the
      // head Listener is there to drive.
      if (!declaredInputIsSelfClocked(v["body"])) {
        clockTargets.emplace_back(bodyHead);
        markClockDriven(bodyDeps, bodyHead);   // ENC-1854
      }
      roots.push_back(bodyHead);

      if (ownCensus) checkJoins(*ownCensus);   // ENC-1854; may refuse (unwinds)
      unwind.disarm();
      return std::make_shared<CompositeRoot>(std::move(roots),
                                             std::move(clockTargets));
    });
}

} // namespace krn

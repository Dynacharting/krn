// ENC-1851 / chart-fill SPEC (history = live; refuse, never approximate;
// lateness per ENC-1823) — the per-bucket history a join (`Pack`, `Aggregate`)
// or a `Worker` keeps for re-sent buckets is bounded by the lateness its
// upstream windows DECLARE, in buckets: ceil(latenessMs / period) + 1 per grid.
// A tree whose lateness needs more than `kMaxHistoryKeys` (1,000) is refused at
// build. Before ENC-1851 the bound was a fixed 1,000 keys (2,000 entries for a
// Worker), so on a 1-second grid any lateness past ~16 minutes made live drop a
// straggler that its own window accepted and a fill (no stragglers) keeps.
//
// Each end-to-end case runs one tree twice through a real, pool-less
// Dispatcher into a Responder: LIVE (a straggler arrives late) and FILL (the
// same ticks in event-time order). The consumer is the per-key merge (higher
// watermark wins). Either the tree is refused at build, or live merges to
// exactly what the fill merges to.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/KeyFlow.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Aggregate.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/InputPort.hpp"
#include "krn/nodes/Pack.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/nodes/Worker.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kSecMs = 1'000;

struct Tick {
  std::int64_t          ms;
  std::optional<double> px;
  std::optional<double> qty;
};

std::string show(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
  if (auto i = std::get_if<int>(&v))    { os << *i; return os.str(); }
  if (auto r = std::get_if<Record>(&v)) {
    for (std::size_t k = 0; k < r->fields.size(); ++k) {
      if (k) os << ",";
      os << r->fields[k].name << "=" << show(r->fields[k].value.value);
    }
    return os.str();
  }
  return "?";
}

struct WireLog {
  std::map<std::int64_t, std::vector<std::string>> sent;
  std::map<std::int64_t, std::string> merged() const {
    std::map<std::int64_t, std::string> m;
    for (const auto& [k, v] : sent) m[k] = v.back();
    return m;
  }
  // An Aggregate forwards its tuple member by member: the last `arity` values.
  std::map<std::int64_t, std::string> lastTuples(std::size_t arity) const {
    std::map<std::int64_t, std::string> m;
    for (const auto& [k, v] : sent) {
      std::string s;
      const std::size_t from = v.size() >= arity ? v.size() - arity : 0;
      for (std::size_t i = from; i < v.size(); ++i) s += (i > from ? "," : "") + v[i];
      m[k] = s;
    }
    return m;
  }
};

// nullopt: the tree was refused at build for its lateness (ENC-1851).
std::optional<WireLog> run(const std::string& json, const std::vector<Tick>& ticks,
                           std::string* refusal = nullptr) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  WireLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log.sent[sv.bucketStartMs].push_back(show(sv.value));
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, responder);
  } catch (const std::exception& ex) {
    const std::string what = ex.what();
    if (what.find("ENC-1851") == std::string::npos) throw;
    if (refusal) *refusal = what;
    return std::nullopt;
  }
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    if (t.px)  payload->AddMember("px", *t.px, payload->GetAllocator());
    if (t.qty) payload->AddMember("qty", *t.qty, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

// One tick per second, mid-second, buckets 0..lastSec, carrying both fields;
// then a straggler px for second `lateSec` (late in that second, so it is that
// bucket's newest value), then one more tick to close the open bucket.
std::vector<Tick> liveTicks(std::int64_t lastSec, std::int64_t lateSec) {
  std::vector<Tick> t;
  for (std::int64_t s = 0; s <= lastSec; ++s)
    t.push_back({s * kSecMs + 500, static_cast<double>(s), static_cast<double>(s) * 10});
  t.push_back({lateSec * kSecMs + 900, -1.0, std::nullopt});         // straggler
  t.push_back({(lastSec + 1) * kSecMs + 500, 0.5, 0.5});
  return t;
}

std::string windowed(const char* field, std::int64_t latenessMs) {
  return std::string(R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":")") +
         field + R"("},{"type":"TumblingWindow","periodMs":1000,"latenessMs":)" +
         std::to_string(latenessMs) + R"(},{"type":"VectorReducer","fn":"last"}]})";
}

std::string packJson(std::int64_t latenessMs) {
  return R"({"key":1,"streamKey":"BTC","field":"px","emit":"onBucketClose","node":{"type":"Pack","fields":{"p":)" +
         windowed("px", latenessMs) + R"(,"q":)" + windowed("qty", latenessMs) + "}}}";
}

std::string aggregateJson(std::int64_t latenessMs) {
  return R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":2,"inputs":[)" +
         windowed("px", latenessMs) + "," + windowed("qty", latenessMs) + "]}}";
}

std::string workerJson(std::int64_t latenessMs) {
  return R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[{"type":"TumblingWindow","periodMs":1000,"latenessMs":)" +
         std::to_string(latenessMs) +
         R"(},{"type":"VectorReducer","fn":"last"},{"type":"Worker","fn":"sum"}]})";
}

} // namespace

// ---------------------------------------------------------------------------
// A lateness longer than 1,000 buckets. Before ENC-1851 each of these built,
// and live dropped the straggler (`pack.late_dropped`, `aggregate.late_dropped`,
// `worker.late_dropped`) while its window accepted it and the fill kept it, so
// live != fill. Now the tree is refused at build, never approximated.

TEST(HistoryBoundByLateness, PackLatenessPastTheCapIsRefusedNotDroppedLive) {
  // 1,500 s of lateness on a 1 s grid: 1,501 buckets. The straggler is 1,050
  // buckets back — inside the window's lateness, outside the old 1,000 keys.
  const auto json  = packJson(1'500'000);
  const auto ticks = liveTicks(1100, 50);
  const auto live  = run(json, ticks);
  const auto fill  = run(json, inEventTimeOrder(ticks));
  ASSERT_EQ(live.has_value(), fill.has_value());
  if (live) EXPECT_EQ(live->merged(), fill->merged()) << "live dropped what the fill keeps";
}

TEST(HistoryBoundByLateness, AggregateLatenessPastTheCapIsRefusedNotDroppedLive) {
  const auto json  = aggregateJson(1'500'000);
  const auto ticks = liveTicks(1100, 50);
  const auto live  = run(json, ticks);
  const auto fill  = run(json, inEventTimeOrder(ticks));
  ASSERT_EQ(live.has_value(), fill.has_value());
  if (live) EXPECT_EQ(live->lastTuples(2), fill->lastTuples(2)) << "live dropped what the fill keeps";
}

TEST(HistoryBoundByLateness, WorkerLatenessPastTheCapIsRefusedNotDroppedLive) {
  // The Worker held 2,000 entries (1,000 of re-send reach). 2,200 buckets and a
  // straggler 1,200 back, inside its window's 1,500 s lateness.
  const auto json  = workerJson(1'500'000);
  const auto ticks = liveTicks(2200, 1000);
  const auto live  = run(json, ticks);
  const auto fill  = run(json, inEventTimeOrder(ticks));
  ASSERT_EQ(live.has_value(), fill.has_value());
  if (live) EXPECT_EQ(live->merged(), fill->merged()) << "live dropped what the fill keeps";
}

TEST(HistoryBoundByLateness, TheRefusalNamesTheNodeTheLatenessAndTheCap) {
  for (const auto& [json, type] : std::vector<std::pair<std::string, std::string>>{
         {packJson(1'500'000), "Pack"}, {aggregateJson(1'500'000), "Aggregate"},
         {workerJson(1'500'000), "Worker"}}) {
    std::string why;
    EXPECT_FALSE(run(json, {}, &why).has_value()) << type;
    EXPECT_NE(why.find(type + " at "), std::string::npos) << why;
    EXPECT_NE(why.find("1500000 ms on a 1000 ms grid"), std::string::npos) << why;
    EXPECT_NE(why.find("more than 1000 buckets"), std::string::npos) << why;
    EXPECT_NE(why.find("latenessMs"), std::string::npos) << why;
  }
}

// The edge: 999 s of lateness on a 1 s grid is exactly 1,000 buckets — the
// cap — so it builds, and a straggler at the far end of that lateness still
// merges to the fill.
TEST(HistoryBoundByLateness, LatenessAtTheCapBuildsAndLiveMatchesTheFill) {
  {
    const auto json  = packJson(999'000);
    const auto ticks = liveTicks(1100, 102);   // cutoff 1100.5 - 999 = 101.5 s
    const auto live  = run(json, ticks);
    const auto fill  = run(json, inEventTimeOrder(ticks));
    ASSERT_TRUE(live && fill);
    ASSERT_GE(live->sent.at(kT0Ms + 102 * kSecMs).size(), 2u) << "the straggler was re-sent";
    EXPECT_EQ(live->merged(), fill->merged());
  }
  {
    const auto json  = aggregateJson(999'000);
    const auto ticks = liveTicks(1100, 102);
    const auto live  = run(json, ticks);
    const auto fill  = run(json, inEventTimeOrder(ticks));
    ASSERT_TRUE(live && fill);
    EXPECT_EQ(live->lastTuples(2), fill->lastTuples(2));
  }
  {
    const auto json  = workerJson(999'000);
    const auto ticks = liveTicks(2200, 1202);   // cutoff 2200.5 - 999 = 1201.5 s
    const auto live  = run(json, ticks);
    const auto fill  = run(json, inEventTimeOrder(ticks));
    ASSERT_TRUE(live && fill);
    ASSERT_GE(live->sent.at(kT0Ms + 1202 * kSecMs).size(), 2u) << "the straggler was re-sent";
    EXPECT_EQ(live->merged(), fill->merged());
  }
}

// ---------------------------------------------------------------------------
// The bound itself: what the key flow computes, and that a node keeps exactly
// that much — so a short lateness keeps a short history.

namespace {

std::map<std::string, std::size_t> boundsByType(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  tree::HistoryBounds b;
  (void)tree::resolveOutputKeys(d, &b);
  // Pointers into `d`: read the types now, while it is alive.
  std::map<std::string, std::size_t> out;
  for (const auto& [spec, keys] : b) out[(*spec)["type"].GetString()] = keys;
  return out;
}

} // namespace

TEST(HistoryBoundByLateness, TheBoundIsCeilLatenessOverPeriodPlusOne) {
  // Default lateness is one period: 2 buckets.
  EXPECT_EQ(boundsByType(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"},
      {"type":"Worker","fn":"sum"}]})").at("Worker"), 2u);
  EXPECT_EQ(boundsByType(workerJson(0)).at("Worker"), 1u);
  EXPECT_EQ(boundsByType(workerJson(1'500)).at("Worker"), 3u);       // ceil(1.5)+1
  EXPECT_EQ(boundsByType(workerJson(999'000)).at("Worker"), 1000u);
  EXPECT_EQ(boundsByType(packJson(180'000)).at("Pack"), 181u);
  EXPECT_EQ(boundsByType(aggregateJson(4'000)).at("Aggregate"), 5u);
  // A BucketTime declares its lateness the same way.
  EXPECT_EQ(boundsByType(R"({"streamKey":"BTC","field":"px","node":{"type":"BucketTime",
      "ms":60000,"latenessMs":300000,"child":{"type":"Worker","fn":"sum"}}})").at("Worker"), 6u);
  // No window upstream: nothing keyed reaches the Worker, and its bound never binds.
  EXPECT_EQ(boundsByType(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"Worker","fn":"sum"}]})").at("Worker"), 1u);
  // Keyed beside keyless (a Tee of the window and the raw Listener): the
  // Worker's unkeyed entries sit between its keyed ones, so no bound in keys
  // exists; such an output reports no keys and is unfillable. It keeps the cap.
  EXPECT_EQ(boundsByType(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"Tee","outputs":[{"type":"TumblingWindow","periodMs":1000},
                                {"type":"Expr","expr":"x"}]},
      {"type":"Worker","fn":"sum"}]})").at("Worker"), kMaxHistoryKeys);
}

// A downstream window re-buckets: the reach past it is ITS lateness, not the
// upstream one's (it drops anything older than its own lateness).
TEST(HistoryBoundByLateness, ADownstreamWindowSetsTheReachBelowIt) {
  EXPECT_EQ(boundsByType(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000,"latenessMs":5000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"TumblingWindow","periodMs":60000,"latenessMs":120000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"Worker","fn":"sum"}]})").at("Worker"), 3u);
  // ...so a 1 s window with a long lateness is fine below a coarse rollup.
  EXPECT_NO_THROW(boundsByType(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000,"latenessMs":3600000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"TumblingWindow","periodMs":60000,"latenessMs":3600000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"Worker","fn":"sum"}]})"));
}

// Through a Let binding read by a Ref, and through a GroupSplit's lazily-built
// child (built from a copy of the JSON), the node still gets its own bound.
TEST(HistoryBoundByLateness, BoundsReachLetBodiesAndGroupSplitChildren) {
  EXPECT_THROW(boundsByType(R"({"streamKey":"BTC","field":"px","node":{"type":"Let",
      "bindings":{"w":{"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"TumblingWindow","periodMs":1000,"latenessMs":1500000},
        {"type":"VectorReducer","fn":"last"}]}},
      "body":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"Worker","fn":"sum"}]}}})"),
               std::runtime_error);

  rapidjson::Document d;
  d.Parse(R"({"type":"GroupSplit","child":{"type":"Chain","stages":[
      {"type":"Worker","fn":"sum"},{"type":"Pack","fields":{"a":{"type":"Worker","fn":"sum"}}}]}})");
  const auto& w = d["child"]["stages"][0];
  const auto& p = d["child"]["stages"][1];
  tree::HistoryBounds from{{&w, 7}, {&p, 9}, {&d, 11}};
  rapidjson::Document copy;
  copy.CopyFrom(d["child"], copy.GetAllocator());
  tree::HistoryBounds to;
  tree::readdressHistoryBounds(from, d["child"], copy, to);
  EXPECT_EQ(to.size(), 2u) << "only the child's nodes are carried";
  EXPECT_EQ(to.at(&copy["stages"][0]), 7u);
  EXPECT_EQ(to.at(&copy["stages"][1]), 9u);
}

TEST(HistoryBoundByLateness, AShortLatenessKeepsAShortHistory) {
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  auto at = [](double v, std::int64_t sec) {
    return StreamValue{"S", ArgType{v}, sec * kSecMs, (kT0Ms + sec * kSecMs + 1) * kMsNs};
  };

  // Pack and Aggregate with the default lateness (one period): 2 keys.
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose, 2);
  auto pp0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto pp1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  auto agg = std::make_shared<Aggregate>(2, sink, JoinBy::StreamKey, "", 2);
  auto ap0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 0);
  auto ap1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 1);
  for (std::int64_t s = 1; s <= 50; ++s) {
    pp0->onValue(at(1, s)); pp1->onValue(at(2, s));
    ap0->onValue(at(1, s)); ap1->onValue(at(2, s));
  }
  EXPECT_EQ(pack->keptKeys("S"), 2u);
  EXPECT_EQ(agg->keptKeys("S"), 2u);

  // The same under the old fixed bound: 50 keys.
  auto packOld = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                        JoinBy::StreamKey, "", EmitPolicy::OnBucketClose);
  auto op0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(packOld), 0);
  for (std::int64_t s = 1; s <= 50; ++s) op0->onValue(at(1, s));
  EXPECT_EQ(packOld->keptKeys("S"), 50u);

  // Worker: its function's window (MAX_ACC = 1000) plus 2 entries of re-send
  // reach, not 2,000.
  auto w = std::make_shared<Worker>(
      [](Span<const ArgType> s) { return ArgType{static_cast<double>(s.size())}; }, sink, 2);
  EXPECT_EQ(w->hold(), 1002u);
  for (std::int64_t s = 1; s <= 3000; ++s) w->onValue(at(1, s));
  EXPECT_EQ(w->held("S"), 1002u);
  EXPECT_EQ(std::make_shared<Worker>(
      [](Span<const ArgType>) { return ArgType{0.0}; }, sink)->hold(), 2000u)
      << "a directly-built Worker keeps the cap";
}

// End to end through the builder: a short lateness reaches the nodes. A
// straggler 2 buckets back on a default-lateness (one period) window is
// dropped by the WINDOW already, and the join agrees with the fill.
TEST(HistoryBoundByLateness, AShortLatenessLiveStillMatchesTheFill) {
  for (std::int64_t late : {0, 1'000, 2'500}) {
    const auto ticks = liveTicks(30, 28);
    for (const auto& json : {packJson(late), workerJson(late)}) {
      const auto live = run(json, ticks);
      const auto fill = run(json, inEventTimeOrder(ticks));
      ASSERT_TRUE(live && fill);
      // The fill has no straggler to drop; live's window drops one only when
      // it is past ITS lateness, which no join or Worker can change.
      if (late >= 2'500) EXPECT_EQ(live->merged(), fill->merged()) << json;
    }
  }
}

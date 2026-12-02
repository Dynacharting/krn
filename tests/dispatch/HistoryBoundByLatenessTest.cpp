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
// The bound itself: what the key flow computes, and what a node keeps.

namespace {

std::map<std::string, HistoryBound> boundsByType(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  tree::HistoryBounds b;
  (void)tree::resolveOutputKeys(d, &b);
  // Pointers into `d`: read the types now, while it is alive.
  std::map<std::string, HistoryBound> out;
  for (const auto& [spec, bound] : b) out[(*spec)["type"].GetString()] = bound;
  return out;
}

std::size_t workerKeys(const std::string& json) { return boundsByType(json).at("Worker").maxKeys; }

} // namespace

TEST(HistoryBoundByLateness, TheBoundIsCeilLatenessOverPeriodPlusOne) {
  // Default lateness is one period: 2 buckets.
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"},
      {"type":"Worker","fn":"sum"}]})"), 2u);
  EXPECT_EQ(workerKeys(workerJson(0)), 1u);
  EXPECT_EQ(workerKeys(workerJson(1'500)), 3u);       // ceil(1.5)+1
  EXPECT_EQ(workerKeys(workerJson(999'000)), 1000u);
  EXPECT_EQ(boundsByType(packJson(180'000)).at("Pack").maxKeys, 181u);
  EXPECT_EQ(boundsByType(aggregateJson(4'000)).at("Aggregate").maxKeys, 5u);
  // A BucketTime declares its lateness the same way.
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","node":{"type":"BucketTime",
      "ms":60000,"latenessMs":300000,"child":{"type":"Worker","fn":"sum"}}})"), 6u);
  // No window upstream: nothing keyed reaches the Worker; the bound never binds.
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"Worker","fn":"sum"}]})"), 1u);
  // Keyed beside keyless (a mid-chain Listener forwards the window's values
  // and its own raw ticks): the Worker's unkeyed entries sit between its keyed
  // ones, so there is no bound in keys; such an output reports no keys and is
  // unfillable. It keeps the cap, as before.
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"},
      {"type":"Listener","streamKey":"BTC","field":"px"},
      {"type":"Worker","fn":"sum"}]})"), kMaxHistoryKeys);
}

// A join's inputs: each its own reach (lateness + period, ms), in declared
// order; an input with no window is never keyed.
TEST(HistoryBoundByLateness, AJoinGetsEachInputsOwnReach) {
  EXPECT_EQ(boundsByType(packJson(180'000)).at("Pack").inputReachMs,
            (std::vector<std::int64_t>{181'000, 181'000}));
  const auto mixed = boundsByType(
      R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":2,"inputs":[)" +
      windowed("px", 4'000) + R"(,{"type":"Listener","streamKey":"BTC","field":"qty"}]}})");
  EXPECT_EQ(mixed.at("Aggregate").inputReachMs,
            (std::vector<std::int64_t>{5'000, kNeverKeyed}));
}

// Below a join of two separately-advancing inputs, a re-send reaches back by
// the lateness PLUS the gap between them, which nothing declares: a Worker
// there keeps the cap (today's reach), and so does an outer join's input.
// A window below the join is refused (ENC-1855).
TEST(HistoryBoundByLateness, BelowAJoinOfTwoWindowsTheGapIsNotBoundedByLateness) {
  const std::string pack = R"({"type":"Pack","fields":{"p":)" + windowed("px", 1'000) +
                           R"(,"q":)" + windowed("qty", 1'000) + "}}";
  EXPECT_EQ(workerKeys(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)" +
                       pack + R"(,{"type":"Field","name":"p"},{"type":"Worker","fn":"sum"}]}})"),
            kMaxHistoryKeys);
  // A window below the join is refused (ENC-1855: the gap can drop a re-send
  // live that a fill keeps), so it no longer bounds the reach again.
  EXPECT_THROW(workerKeys(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)" +
                          pack + R"(,{"type":"Field","name":"p"},
                          {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
                          {"type":"Worker","fn":"sum"}]}})"),
               std::runtime_error);
  {
    rapidjson::Document d;
    d.Parse((R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Pack","fields":{"a":{"type":"Chain","stages":[)" +
             pack + R"(,{"type":"Field","name":"p"}]},"b":)" + windowed("px", 1'000) + "}}}").c_str());
    tree::HistoryBounds b;
    (void)tree::resolveOutputKeys(d, &b);
    EXPECT_EQ(b.at(&d["node"]).inputReachMs,
              (std::vector<std::int64_t>{kReachUnknown, 2'000}))
        << "the outer join's input 'a' is itself a join of two windows";
  }
  // Two windows reading ONE binding are one origin: not skewed.
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","node":{"type":"Let",
      "bindings":{"w":)" + windowed("px", 3'000) + R"(},
      "body":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"Worker","fn":"sum"}]}}})"),
            4u);
}

// A downstream window re-buckets: the reach past it is ITS lateness, not the
// upstream one's (it drops anything older than its own lateness).
TEST(HistoryBoundByLateness, ADownstreamWindowSetsTheReachBelowIt) {
  EXPECT_EQ(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000,"latenessMs":5000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"TumblingWindow","periodMs":60000,"latenessMs":120000},
      {"type":"VectorReducer","fn":"last"},
      {"type":"Worker","fn":"sum"}]})"), 3u);
  // ...but every history-keeping node on the way is still checked: a 1 s
  // window with an hour of lateness refuses the Worker right below it.
  EXPECT_THROW(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":1000,"latenessMs":3600000},
      {"type":"VectorReducer","fn":"last"},{"type":"Worker","fn":"sum"},
      {"type":"TumblingWindow","periodMs":60000,"latenessMs":3600000},
      {"type":"VectorReducer","fn":"last"}]})"), std::runtime_error);
  EXPECT_NO_THROW(workerKeys(R"({"streamKey":"BTC","field":"px","pipeline":[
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
      "bindings":{"w":)" + windowed("px", 1'500'000) + R"(},
      "body":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"Worker","fn":"sum"}]}}})"),
               std::runtime_error);

  rapidjson::Document d;
  d.Parse(R"({"type":"GroupSplit","child":{"type":"Chain","stages":[
      {"type":"Worker","fn":"sum"},{"type":"Pack","fields":{"a":{"type":"Worker","fn":"sum"}}}]}})");
  const auto& w = d["child"]["stages"][0];
  const auto& p = d["child"]["stages"][1];
  tree::HistoryBounds from;
  from[&w] = HistoryBound{7, {}};
  from[&p] = HistoryBound{9, {42}};
  from[&d] = HistoryBound{11, {}};
  rapidjson::Document copy;
  copy.CopyFrom(d["child"], copy.GetAllocator());
  tree::HistoryBounds to;
  tree::readdressHistoryBounds(from, d["child"], copy, to);
  EXPECT_EQ(to.size(), 2u) << "only the child's nodes are carried";
  EXPECT_EQ(to.at(&copy["stages"][0]).maxKeys, 7u);
  EXPECT_EQ(to.at(&copy["stages"][1]).inputReachMs, (std::vector<std::int64_t>{42}));
}

namespace {
struct NullSink final : INode {
  std::size_t n = 0;
  void onValue(const StreamValue&) override { ++n; }
  void shutdown() noexcept override {}
};
StreamValue atSec(double v, std::int64_t sec) {
  return StreamValue{"S", ArgType{v}, sec * kSecMs, (kT0Ms + sec * kSecMs + 1) * kMsNs};
}
} // namespace

TEST(HistoryBoundByLateness, AShortLatenessKeepsAShortHistory) {
  auto sink = std::make_shared<NullSink>();
  // Inputs on a 1 s grid with the default lateness (one period): reach 2 s.
  const std::vector<std::int64_t> reach{2'000, 2'000};
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose, reach);
  auto pp0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto pp1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  auto agg = std::make_shared<Aggregate>(2, sink, JoinBy::StreamKey, "", reach);
  auto ap0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 0);
  auto ap1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 1);
  for (std::int64_t s = 1; s <= 50; ++s) {
    pp0->onValue(atSec(1, s)); pp1->onValue(atSec(2, s));
    ap0->onValue(atSec(1, s)); ap1->onValue(atSec(2, s));
  }
  EXPECT_EQ(pack->keptKeys("S"), 2u);
  EXPECT_EQ(agg->keptKeys("S"), 2u);

  // Under the old fixed bound (a node built with no reach): all 50.
  auto packOld = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                        JoinBy::StreamKey, "", EmitPolicy::OnBucketClose);
  auto op0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(packOld), 0);
  auto op1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(packOld), 1);
  for (std::int64_t s = 1; s <= 50; ++s) { op0->onValue(atSec(1, s)); op1->onValue(atSec(2, s)); }
  EXPECT_EQ(packOld->keptKeys("S"), 50u);

  // Worker: its function's window (MAX_ACC = 1000) plus 2 entries of re-send
  // reach, not 2,000.
  auto w = std::make_shared<Worker>(
      [](Span<const ArgType> s) { return ArgType{static_cast<double>(s.size())}; }, sink, 2);
  EXPECT_EQ(w->hold(), 1002u);
  for (std::int64_t s = 1; s <= 3000; ++s) w->onValue(atSec(1, s));
  EXPECT_EQ(w->held("S"), 1002u);
  EXPECT_EQ(std::make_shared<Worker>(
      [](Span<const ArgType>) { return ArgType{0.0}; }, sink)->hold(), 2000u)
      << "a directly-built Worker keeps the cap";
}

// A QUIET input sends a bucket for the first time only when its own next data
// passes it — after the other input moved on. Its key is kept until it has
// moved past it, however far the other input got.
TEST(HistoryBoundByLateness, AQuietInputsFirstSendIsJoinedNotDropped) {
  auto sink = std::make_shared<NullSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose,
                                     std::vector<std::int64_t>{2'000, 2'000});
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  for (std::int64_t s = 1; s <= 300; ++s) p1->onValue(atSec(2, s));
  EXPECT_EQ(pack->keptKeys("S"), 300u) << "p has sent nothing: every key may still pair";
  p0->onValue(atSec(1, 4));
  EXPECT_EQ(sink->n, 1u) << "second 4 paired with q's second 4";
  p0->onValue(atSec(1, 299));
  EXPECT_EQ(sink->n, 2u);
  EXPECT_EQ(pack->keptKeys("S"), 3u) << "both inputs are past every key but the last reach";
}

// A SILENT input: the safety cap of kMaxHistoryKeys still holds, and a value
// for a key evicted under it is dropped and counted — as before ENC-1851.
TEST(HistoryBoundByLateness, ASilentInputHitsTheSafetyCapAndTheDropIsCounted) {
  auto sink = std::make_shared<NullSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose,
                                     std::vector<std::int64_t>{2'000, 2'000});
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  for (std::int64_t s = 1; s <= 1500; ++s) p1->onValue(atSec(2, s));
  EXPECT_EQ(pack->keptKeys("S"), kMaxHistoryKeys);
  p0->onValue(atSec(1, 4));                           // evicted under the cap
  EXPECT_EQ(sink->n, 0u);
  p0->onValue(atSec(1, 1400));                        // kept
  EXPECT_EQ(sink->n, 1u);
}

// End to end, live against fill, a quiet input and a straggler on it, at the
// default lateness: the quiet input's minutes pair with the other input's.
TEST(HistoryBoundByLateness, AQuietInputWithAStragglerLiveMatchesTheFill) {
  // px only every 10 s; qty every second; a px straggler late in second 20,
  // after second 30's px (inside px's 15 s lateness).
  std::vector<Tick> ticks;
  for (std::int64_t s = 0; s <= 60; ++s)
    ticks.push_back({s * kSecMs + 500, s % 10 == 0 ? std::optional<double>(s) : std::nullopt,
                     static_cast<double>(s) * 10});
  ticks.insert(ticks.begin() + 32, Tick{20 * kSecMs + 900, -1.0, std::nullopt});
  for (const auto& json : {packJson(15'000), aggregateJson(15'000)}) {
    const auto live = run(json, ticks);
    const auto fill = run(json, inEventTimeOrder(ticks));
    ASSERT_TRUE(live && fill);
    ASSERT_FALSE(fill->sent.empty());
    EXPECT_EQ(live->lastTuples(json.find("Pack") != std::string::npos ? 1 : 2),
              fill->lastTuples(json.find("Pack") != std::string::npos ? 1 : 2)) << json;
  }
}

// ---------------------------------------------------------------------------
// Review finding F1 (ENC-1851): a `by:"none"` join over a GroupSplit of
// windows. The GroupSplit builds one window PER SYMBOL, each on its own event-
// time clock, and the join keeps one state for every symbol: one input's
// frontier is the newest key across all symbols, so a slower symbol's buckets
// fell below it and were dropped — live, and in a plain fill. That input's
// reach is unknown there: only the safety cap evicts, as before ENC-1851.
namespace {

struct SymTick { std::string sym; std::int64_t ms; double px; };

std::optional<std::map<std::int64_t, std::vector<std::string>>>
runSyms(const std::string& json, const std::vector<SymTick>& ticks) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::map<std::int64_t, std::vector<std::string>> log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log[sv.bucketStartMs].push_back(show(sv.value));
      }, server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    p->AddMember("px", t.px, p->GetAllocator());
    Event ev;
    ev.symbol = t.sym;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}

std::map<std::int64_t, std::string> lastOf(const std::map<std::int64_t, std::vector<std::string>>& l) {
  std::map<std::int64_t, std::string> m;
  for (const auto& [k, v] : l) m[k] = v.back();
  return m;
}

const char* kSplitInput = R"({"type":"Chain","stages":[
    {"type":"Listener","streamKey":"AAPL","field":"px"},
    {"type":"Listener","streamKey":"MSFT","field":"px"},
    {"type":"GroupSplit","child":{"type":"Chain","stages":[
       {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"}]}}]})";

std::string byNonePack() {
  return std::string(R"({"key":1,"streamKey":"AAPL","field":"px","emit":"onBucketClose",
    "node":{"type":"Pack","by":"none","fields":{"p":)") + kSplitInput + "}}}";
}
std::string byNoneAggregate() {
  return std::string(R"({"key":1,"streamKey":"AAPL","field":"px",
    "node":{"type":"Aggregate","arity":1,"by":"none","inputs":[)") + kSplitInput + "]}}";
}

} // namespace

TEST(HistoryBoundByLateness, AByNoneJoinOverPerSymbolWindowsKeepsTheSlowerSymbol) {
  // AAPL's feed runs ahead of MSFT's; each symbol is in order, so no window
  // sees anything late.
  std::vector<SymTick> live;
  for (int s = 0; s <= 100; s += 2) live.push_back({"AAPL", s * 1000LL + 500, double(s)});
  for (int s = 1; s <= 101; s += 2) live.push_back({"MSFT", s * 1000LL + 500, double(s)});
  auto fill = live;
  std::stable_sort(fill.begin(), fill.end(),
                   [](const SymTick& a, const SymTick& b) { return a.ms < b.ms; });
  for (const auto& json : {byNonePack(), byNoneAggregate()}) {
    const auto l = runSyms(json, live);
    const auto f = runSyms(json, fill);
    ASSERT_TRUE(l && f);
    EXPECT_EQ(lastOf(*f).size(), 100u) << json;
    EXPECT_EQ(lastOf(*l), lastOf(*f)) << json;
  }
}

TEST(HistoryBoundByLateness, AByNoneJoinOverPerSymbolWindowsFillKeepsEveryBucket) {
  // Fill alone, no stragglers: AAPL every second, MSFT every 10 s.
  std::vector<SymTick> ticks;
  for (int s = 0; s <= 200; ++s) {
    ticks.push_back({"AAPL", s * 1000LL + 200, 0.0});
    if (s % 10 == 5) ticks.push_back({"MSFT", s * 1000LL + 500, 1000.0 + s});
  }
  const auto f = runSyms(byNonePack(), ticks);
  ASSERT_TRUE(f);
  int msft = 0;
  for (const auto& [k, v] : *f)
    for (const auto& x : v) if (x.rfind("p=1", 0) == 0) ++msft;
  EXPECT_EQ(msft, 19);
}

// The key flow behind it: that input's reach is unknown under by:"none", and
// stays the lateness under the default by:"streamKey" (state per symbol).
TEST(HistoryBoundByLateness, PerSymbolClocksAreUnknownReachOnlyUnderByNone) {
  for (const auto& [by, want] : std::vector<std::pair<std::string, std::int64_t>>{
         {R"("by":"none",)", kReachUnknown}, {"", 2'000}}) {
    rapidjson::Document d;
    d.Parse((std::string(R"({"key":1,"streamKey":"AAPL","field":"px","node":{"type":"Pack",)") +
             by + R"("fields":{"p":)" + kSplitInput + "}}}").c_str());
    tree::HistoryBounds b;
    (void)tree::resolveOutputKeys(d, &b);
    EXPECT_EQ(b.at(&d["node"]).inputReachMs, (std::vector<std::int64_t>{want})) << by;
  }
}

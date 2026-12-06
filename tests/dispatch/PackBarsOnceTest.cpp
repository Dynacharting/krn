// ENC-1939 — the bars kit (ENC-1792): one TumblingWindow shared by a Let, read
// by four VectorReducers joined in a Pack, `emit: onBucketClose`. Live must
// send each closed bar ONCE, with every field as of that bar; no emission may
// carry another bucket's value or a part-updated bar no fill would produce.
//
// Every run goes through a real (pool-less) Dispatcher and the real
// `buildForRequest`, ending in a Responder, exactly as a subscription does.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/rt/ThreadPool.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

struct Tick {
  std::int64_t ms;
  double       px;
};

std::string show(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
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
  // Per bucket key, every record sent under it, in send (= watermark) order.
  std::map<std::int64_t, std::vector<std::string>> sent;
  std::int64_t lastWatermark = 0;
  bool         watermarkMonotone = true;
  std::map<std::int64_t, std::string> merged() const {
    std::map<std::int64_t, std::string> m;
    for (const auto& [k, v] : sent) m[k] = v.back();
    return m;
  }
};

// The ENC-1792 `bars` kit, verbatim but for the lateness the straggler needs.
std::string barsJson(const char* emit, const char* lateness = "") {
  auto field = [](const char* fn) {
    return std::string(R"({"type":"Chain","stages":[{"type":"Ref","name":"w"},)"
                       R"({"type":"VectorReducer","fn":")") + fn + R"("}]})";
  };
  return std::string(R"({"key":1,"streamKey":"NEXO","field":"lastPrice","emit":")") +
         emit + R"(","pipeline":[{"type":"Let","bindings":{"w":{"type":"TumblingWindow",)"
         R"("periodMs":60000)" + lateness + R"(}},"body":{"type":"Pack","fields":{)"
         R"("o":)" + field("first") + R"(,"h":)" + field("max") +
         R"(,"l":)" + field("min") + R"(,"c":)" + field("last") + R"(}}}]})";
}

// `pooled`: a one-worker pool (deterministic FIFO order), so buildForRequest
// mints the request's strand as a live subscription has one.
WireLog run(const std::string& json, const std::vector<Tick>& ticks,
            bool pooled = false) {
  std::shared_ptr<rt::ThreadPool> pool;
  auto prevPool = gThreadPool;
  if (pooled) {
    pool        = std::make_shared<rt::ThreadPool>(1);
    gThreadPool = pool;
  }
  AtomicStore store;
  Dispatcher disp(pool.get(), &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  deps.pool       = pool.get();
  WireLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        if (sv.watermarkNs <= log.lastWatermark) log.watermarkMonotone = false;
        log.lastWatermark = sv.watermarkNs;
        log.sent[sv.bucketStartMs].push_back(show(sv.value));
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("lastPrice", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = "NEXO";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  if (pool) pool->drain();
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  if (pool) {
    pool->drain();
    pool->shutdown();
    gThreadPool = prevPool;
  }
  return log;
}

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

// Three minutes whose OHLC differ in every field from the minute before, so a
// field carried over from the previous bar cannot pass for this bar's.
const std::vector<Tick> kInOrder = {
  {  1'000, 10}, { 20'000, 14}, { 40'000,  9}, { 59'000, 11},   // minute 0
  { 61'000, 20}, { 80'000, 25}, {100'000, 18}, {119'000, 22},   // minute 1
  {121'000, 30}, {140'000, 36}, {160'000, 27}, {179'000, 33},   // minute 2
  {181'000, 40}};                                               // closes minute 2

} // namespace

// The ticket's shape: each closed bar is sent exactly once, and right.
TEST(PackBarsOnce, EachClosedBarIsSentOnceWithEveryFieldOfThatBar) {
  const auto live = run(barsJson("onBucketClose"), kInOrder);
  EXPECT_TRUE(live.watermarkMonotone);
  ASSERT_EQ(live.sent.size(), 3u) << "minutes 0..2 closed, minute 3 open";
  const std::map<std::int64_t, std::string> want = {
    {kT0Ms,              "o=10,h=14,l=9,c=11"},
    {kT0Ms + kMinMs,     "o=20,h=25,l=18,c=22"},
    {kT0Ms + 2 * kMinMs, "o=30,h=36,l=27,c=33"}};
  for (const auto& [k, sends] : live.sent) {
    ASSERT_EQ(sends.size(), 1u) << "bar " << k << " sent " << sends.size()
                                << " times; first: " << sends.front();
    EXPECT_EQ(sends.front(), want.at(k));
  }
}

// A straggler re-sends its closed minute through all four reducers. Every
// copy on the wire must be a bar some fill produces: the bar before the
// straggler, or the bar with it — never one with only some fields updated.
TEST(PackBarsOnce, AReSentBarIsSentWholeNeverPartUpdated) {
  std::vector<Tick> live = kInOrder;
  // Minute 0 straggler, after minute 1 closed: a new high AND a new close.
  live.insert(live.begin() + 9, Tick{59'500, 50});
  const auto json = barsJson("onBucketClose", R"(,"latenessMs":180000)");
  const auto l = run(json, live);
  const auto f = run(json, inEventTimeOrder(live));
  ASSERT_EQ(f.merged().at(kT0Ms), "o=10,h=50,l=9,c=50");
  EXPECT_EQ(l.merged(), f.merged());
  EXPECT_TRUE(l.watermarkMonotone);
  ASSERT_EQ(l.sent.at(kT0Ms).size(), 2u)
      << "minute 0: sent once at its close, re-sent once for the straggler";
  EXPECT_EQ(l.sent.at(kT0Ms)[0], "o=10,h=14,l=9,c=11");
  EXPECT_EQ(l.sent.at(kT0Ms)[1], "o=10,h=50,l=9,c=50");
  for (const auto& [k, sends] : l.sent)
    if (k != kT0Ms) EXPECT_EQ(sends.size(), 1u) << "bar " << k;
}

// `onUpdate` collapses the fan-out too (ENC-1988, revising ENC-1720 /
// manifest-view-plan D13's per-field emission): a later minute goes out ONCE,
// whole. Before, it went out four times and the first copy carried the
// previous minute's h/l/c ("o=20,h=14,l=9,c=11"), the pattern ENC-1939 reported
// from live.
TEST(PackBarsOnce, OnUpdateSendsEachFannedOutBarOnceAndMergesToTheFill) {
  const auto json = barsJson("onUpdate");
  const auto l = run(json, kInOrder);
  const auto f = run(json, inEventTimeOrder(kInOrder));
  EXPECT_EQ(l.merged(), f.merged());
  ASSERT_EQ(l.sent.count(kT0Ms + kMinMs), 1u);
  EXPECT_EQ(l.sent.at(kT0Ms + kMinMs), (std::vector<std::string>{"o=20,h=25,l=18,c=22"}));
  for (const auto& [k, sends] : l.sent) EXPECT_EQ(sends.size(), 1u) << "bar " << k;
}

// ENC-1988 on a strand (the live shape): a straggler's re-send under onUpdate
// goes out once, whole, as under onBucketClose.
TEST(PackBarsOnce, OnUpdateOnAStrandSendsEachReSendWhole) {
  std::vector<Tick> live = kInOrder;
  live.insert(live.begin() + 9, Tick{59'500, 50});
  const auto json = barsJson("onUpdate", R"(,"latenessMs":180000)");
  const auto l = run(json, live, /*pooled=*/true);
  const auto f = run(json, inEventTimeOrder(live));
  EXPECT_EQ(l.merged(), f.merged());
  ASSERT_EQ(l.sent.count(kT0Ms), 1u);
  EXPECT_EQ(l.sent.at(kT0Ms),
            (std::vector<std::string>{"o=10,h=14,l=9,c=11", "o=10,h=50,l=9,c=50"}));
}

// The straggler under `onUpdate` still merges to the fill.
TEST(PackBarsOnce, OnUpdateWithAStragglerMergesToTheFill) {
  std::vector<Tick> live = kInOrder;
  live.insert(live.begin() + 9, Tick{59'500, 50});
  const auto json = barsJson("onUpdate", R"(,"latenessMs":180000)");
  const auto l = run(json, live);
  const auto f = run(json, inEventTimeOrder(live));
  EXPECT_EQ(l.merged(), f.merged());
}

// A pool and a strand (what a live subscription runs on): the fan-out still
// delivers synchronously inside the request's strand, so the bar is sent once
// at its close and once, whole, for the straggler.
TEST(PackBarsOnce, OnBucketCloseOnAStrandSendsEachReSendWhole) {
  std::vector<Tick> live = kInOrder;
  live.insert(live.begin() + 9, Tick{59'500, 50});
  const auto json = barsJson("onBucketClose", R"(,"latenessMs":180000)");
  const auto l = run(json, live, /*pooled=*/true);
  ASSERT_EQ(l.sent.count(kT0Ms), 1u);
  EXPECT_EQ(l.sent.at(kT0Ms),
            (std::vector<std::string>{"o=10,h=14,l=9,c=11", "o=10,h=50,l=9,c=50"}));
  for (const auto& [k, sends] : l.sent)
    if (k != kT0Ms) EXPECT_EQ(sends.size(), 1u) << "bar " << k;
}

namespace {

// The same bars without a Let: each field owns its window, so the request's
// fan-out of one tick to the four windows is the fan-in's CompositeRoot, not
// a Tee (independent review of ENC-1939, finding 1).
std::string barsNoLetJson(const char* lateness) {
  auto field = [&](const char* fn) {
    return std::string(R"({"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000)") +
           lateness + R"(},{"type":"VectorReducer","fn":")" + fn + R"("}]})";
  };
  return std::string(R"({"key":1,"streamKey":"NEXO","field":"lastPrice","emit":"onBucketClose",)"
         R"("pipeline":[{"type":"Pack","fields":{)") +
         R"("o":)" + field("first") + R"(,"h":)" + field("max") +
         R"(,"l":)" + field("min") + R"(,"c":)" + field("last") + R"(}}]})";
}

// A Pack below a Pack (through an Expr), every field from one Let binding.
// The Tee reaches the outer Pack's `x` before the inner Pack's `a`, `b`
// (review finding 2): the outer must not flush before the inner has.
const char* kPackBelowPack =
  R"({"key":1,"streamKey":"NEXO","field":"lastPrice","emit":"onBucketClose","pipeline":[)"
  R"({"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":60000,"latenessMs":180000}},)"
  R"("body":{"type":"Pack","fields":{)"
  R"("x":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},)"
  R"("y":{"type":"Chain","stages":[{"type":"Pack","fields":{)"
    R"("a":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},)"
    R"("b":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}},)"
    R"({"type":"Expr","expr":{"op":"add","args":[{"ref":"a"},{"ref":"b"}]}}]}}}}]})";

std::vector<Tick> withStraggler() {
  std::vector<Tick> live = kInOrder;
  live.insert(live.begin() + 9, Tick{59'500, 50});
  return live;
}

} // namespace

TEST(PackBarsOnce, WithoutALetEachBarAndEachReSendIsSentOnceWhole) {
  const auto json = barsNoLetJson(R"(,"latenessMs":180000)");
  const auto l = run(json, withStraggler());
  const auto f = run(json, inEventTimeOrder(withStraggler()));
  EXPECT_EQ(l.merged(), f.merged());
  EXPECT_EQ(l.sent.at(kT0Ms),
            (std::vector<std::string>{"o=10,h=14,l=9,c=11", "o=10,h=50,l=9,c=50"}));
  for (const auto& [k, sends] : l.sent)
    if (k != kT0Ms) EXPECT_EQ(sends.size(), 1u) << "bar " << k;
}

TEST(PackBarsOnce, APackBelowAPackFlushesAfterTheInnerOne) {
  const auto in = run(kPackBelowPack, kInOrder);
  for (const auto& [k, sends] : in.sent)
    EXPECT_EQ(sends.size(), 1u) << "bar " << k << " first: " << sends.front();
  const auto l = run(kPackBelowPack, withStraggler());
  const auto f = run(kPackBelowPack, inEventTimeOrder(withStraggler()));
  EXPECT_EQ(l.merged(), f.merged());
  EXPECT_EQ(l.sent.at(kT0Ms), (std::vector<std::string>{"x=14,y=25", "x=50,y=100"}));
}

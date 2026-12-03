// ENC-1840 / chart-fill SPEC D-g, D-h — stateful steps downstream of a window
// replace a re-sent bucket instead of counting it twice, end to end.
//
// Each run goes through a real (pool-less) Dispatcher and ends in a Responder;
// the consumer side is DynaCharting's per-key merge (ENC-1784): per bucket
// key, the record with the HIGHER watermark wins. A live run, whose straggler
// makes a window re-send a closed bucket, must merge to exactly what a fill
// (the same ticks in event-time order, so no re-send at all) merges to.
//
// And the trees whose stateful step CANNOT tell a re-send from several
// different values under one key — an Aggregate's members, a Tee's outputs —
// are refused at build, naming the node.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

struct Tick { std::int64_t ms; double px; };

struct Merged {
  std::int64_t watermarkNs;
  double       value;
};

struct WireLog {
  std::vector<std::int64_t>      sentKeys;
  std::map<std::int64_t, Merged> merged;
};

double asDouble(const ArgType& v) {
  if (auto d = std::get_if<double>(&v)) return *d;
  if (auto i = std::get_if<int>(&v)) return *i;
  return -1e300;
}

WireLog runThroughResponder(const char* json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  WireLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log.sentKeys.push_back(sv.bucketStartMs);
        auto it = log.merged.find(sv.bucketStartMs);
        if (it == log.merged.end() || sv.watermarkNs > it->second.watermarkNs)
          log.merged[sv.bucketStartMs] = Merged{sv.watermarkNs, asDouble(sv.value)};
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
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

void expectSameMerge(const WireLog& live, const WireLog& fill) {
  ASSERT_EQ(live.merged.size(), fill.merged.size());
  for (const auto& [bucket, m] : fill.merged) {
    auto it = live.merged.find(bucket);
    ASSERT_NE(it, live.merged.end()) << "bucket " << bucket;
    EXPECT_EQ(it->second.value, m.value) << "live and fill disagree on bucket " << bucket;
  }
}

std::size_t timesSent(const WireLog& l, std::int64_t key) {
  return static_cast<std::size_t>(std::count(l.sentKeys.begin(), l.sentKeys.end(), key));
}

// Minute 0: 10 @10s, 11 @20s, 12 @40s. Minute 1: 20 @60s, 21 @62s. Then a
// straggler 50 @45s (minute 0's new max AND latest event), then minute 2 and
// minute 3, so every minute before 3 closes.
const std::vector<Tick> kLive = {
  {10'000, 10}, {20'000, 11}, {40'000, 12},
  {60'000, 20}, {62'000, 21}, {45'000, 50},    // straggler: minute 0 has closed
  {120'000, 30}, {180'000, 40}};

} // namespace

// TumblingWindow → max → running SUM over the bars. The straggler re-sends
// minute 0; the Worker must replace minute 0's max, not add it, and minute
// 1's running sum must be recomputed on the corrected prefix.
TEST(ReSentBucketReplay, ARunningSumOverAWindowCountsAReSentBucketOnce) {
  constexpr const char* kJson = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":120000},
                {"type":"VectorReducer","fn":"max"},
                {"type":"Worker","fn":"sum"}]})";
  const auto live = runThroughResponder(kJson, kLive);
  const auto fill = runThroughResponder(kJson, inEventTimeOrder(kLive));
  ASSERT_EQ(fill.merged.size(), 3u) << "minutes 0, 1 and 2 closed";
  expectSameMerge(live, fill);
  EXPECT_EQ(live.merged.at(kT0Ms).value, 50.0);
  EXPECT_EQ(live.merged.at(kT0Ms + 2 * kMinMs).value, 50.0 + 21.0 + 30.0);
  EXPECT_EQ(timesSent(live, kT0Ms), 2u) << "the window re-sent minute 0";
}

// The straggler lands while minute 1 is still open, so the re-send is of the
// LATEST bucket the Worker holds — the common case. Count and mean.
TEST(ReSentBucketReplay, ACountAndAMeanOverAWindowCountAReSentBucketOnce) {
  for (const char* fn : {"count", "mean", "cumulative_return"}) {
    const std::string json = std::string(R"({
      "key":1,"streamKey":"BTC","field":"px",
      "pipeline":[{"type":"TumblingWindow","periodMs":60000},
                  {"type":"VectorReducer","fn":"last"},
                  {"type":"Worker","fn":")") + fn + R"("}]})";
    const auto live = runThroughResponder(json.c_str(), kLive);
    const auto fill = runThroughResponder(json.c_str(), inEventTimeOrder(kLive));
    expectSameMerge(live, fill);
    EXPECT_EQ(timesSent(live, kT0Ms), 2u) << fn;
  }
}

// BucketTime re-fires a closed bucket when the straggler is its latest event;
// a running sum of the samples must count that bucket once.
TEST(ReSentBucketReplay, ARunningSumOverBucketTimeCountsAReFiredBucketOnce) {
  constexpr const char* kJson = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
    "pipeline":[{"type":"Worker","fn":"sum"}]})";
  const auto live = runThroughResponder(kJson, kLive);
  const auto fill = runThroughResponder(kJson, inEventTimeOrder(kLive));
  expectSameMerge(live, fill);
  EXPECT_EQ(timesSent(live, kT0Ms), 2u) << "BucketTime re-fired minute 0";
  EXPECT_EQ(live.merged.at(kT0Ms).value, 50.0);
}

// ---------------------------------------------------------------------------
// Refusals. An Aggregate forwards a completed tuple member by member, every
// member under the bucket key of the value that released it; a Tee sends one
// input down every output into the same downstream. Fed keyed values, both
// give several DIFFERENT values under one key, which a node keeping one value
// per key cannot tell from a re-send. Refused at build, never approximated
// (manager ruling for ENC-1840; liftable once join-correctness SPEC Q5
// delivers a tuple as one unit).
namespace {

std::string buildError(const char* json) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  try {
    auto chain = tree::buildForRequest(d, deps, std::make_shared<nodes::Responder>(
        [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1}));
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
  } catch (const std::exception& ex) {
    return ex.what();
  }
  return {};
}

#define KEYED_AGG \
  R"({"type":"BucketTime","ms":60000,"child":{"type":"Aggregate","arity":2,"inputs":[)" \
  R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"},)" \
  R"({"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"

#define KEYED_TEE \
  R"({"type":"BucketTime","ms":60000,"child":{"type":"Tee","outputs":[)" \
  R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"},)" \
  R"({"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}})"

} // namespace

TEST(ReSentBucketReplay, KeyedAggregateOutputIntoAWorkerIsRefused) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":)"
                              KEYED_AGG R"(,"pipeline":[{"type":"Worker","fn":"sum"}]})");
  EXPECT_NE(err.find("Worker at pipeline[0]"), std::string::npos) << err;
  EXPECT_NE(err.find("Aggregate at node.child"), std::string::npos) << err;
}

TEST(ReSentBucketReplay, KeyedAggregateOutputIntoAWindowIsRefused) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":)"
                              KEYED_AGG
                              R"(,"pipeline":[{"type":"TumblingWindow","periodMs":300000}]})");
  EXPECT_NE(err.find("TumblingWindow at pipeline[0]"), std::string::npos) << err;
  EXPECT_NE(err.find("Aggregate at node.child"), std::string::npos) << err;
}

// Through stateless steps the members are still members.
TEST(ReSentBucketReplay, KeyedAggregateOutputThroughAnExprIsStillRefused) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":)"
                              KEYED_AGG
                              R"(,"pipeline":[{"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},2]}},)"
                              R"({"type":"Worker","fn":"sum"}]})");
  EXPECT_NE(err.find("Aggregate at node.child"), std::string::npos) << err;
}

TEST(ReSentBucketReplay, KeyedTeeOutputIntoAWorkerIsRefused) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":)"
                              KEYED_TEE R"(,"pipeline":[{"type":"Worker","fn":"sum"}]})");
  EXPECT_NE(err.find("Tee at node.child"), std::string::npos) << err;
}

// What stays legal: an unkeyed Aggregate (raw ticks — Worker appends them as
// before), a keyed Pack (one record per bucket), a keyed Aggregate into a
// stateless step, a window fed by an UNKEYED join (it buckets the members as
// raw values), a Let binding read by two Refs that a Pack joins, and two
// running indicators over one Let-bound bar series in separate Pack fields.
TEST(ReSentBucketReplay, TheShapesThatKeepOneValuePerKeyStillBuild) {
  for (const char* json : {
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Aggregate","arity":2,"inputs":[
               {"type":"Listener","streamKey":"BTC","field":"px"},
               {"type":"Listener","streamKey":"BTC","field":"qty"}]},
             "pipeline":[{"type":"Worker","fn":"sum"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{
               "a":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
               "b":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}}},
             "pipeline":[{"type":"Field","name":"a"},{"type":"Worker","fn":"sum"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":)" KEYED_AGG R"(,
             "pipeline":[{"type":"VectorReducer","fn":"max"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Aggregate","arity":2,"inputs":[
               {"type":"Listener","streamKey":"BTC","field":"px"},
               {"type":"Listener","streamKey":"BTC","field":"qty"}]},
             "pipeline":[{"type":"TumblingWindow","periodMs":60000},
                         // ENC-1470: a raw window's array is not a terminal value.
                         {"type":"VectorReducer","fn":"max"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Let",
               "bindings":{"x":{"type":"Chain","stages":[
                  {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]}},
               "body":{"type":"Pack","fields":{"a":{"type":"Ref","name":"x"},
                                               "b":{"type":"Ref","name":"x"}}}},
             "pipeline":[{"type":"Field","name":"a"},{"type":"Worker","fn":"sum"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Let",
               "bindings":{"c":{"type":"Chain","stages":[
                  {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"}]}},
               "body":{"type":"Pack","fields":{
                  "sum":{"type":"Chain","stages":[{"type":"Ref","name":"c"},{"type":"Worker","fn":"sum"}]},
                  "mean":{"type":"Chain","stages":[{"type":"Ref","name":"c"},{"type":"Worker","fn":"mean"}]},
                  "close":{"type":"Ref","name":"c"}}}}})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "pipeline":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"},
                         {"type":"TumblingWindow","periodMs":300000},{"type":"VectorReducer","fn":"sum"},
                         {"type":"Worker","fn":"sum"}]})",
       }) {
    EXPECT_EQ(buildError(json), "") << json;
  }
}

// Review finding (ENC-1840): a mid-chain Listener reports no keys but forwards
// the keyed values that reach it, so a Tee after it is still member-wise.
TEST(ReSentBucketReplay, AMidChainListenerDoesNotHideKeyedTeeMembers) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[
    {"type":"TumblingWindow","periodMs":60000},
    {"type":"VectorReducer","fn":"max"},
    {"type":"Listener","streamKey":"BTC","field":"nosuchfield"},
    {"type":"Tee","outputs":[{"type":"Expr","expr":{"ref":"value"}},
                             {"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},100]}}]},
    {"type":"Worker","fn":"sum"}]})");
  EXPECT_NE(err.find("Tee at pipeline[3]"), std::string::npos) << err;
}

// Review finding (ENC-1840): a Let binding read by two Refs is built once and
// fanned out through a Tee, so a Switch over those Refs still delivers two
// different values per key.
TEST(ReSentBucketReplay, ALetBindingReadByTwoRefsIsMemberWise) {
  const auto err = buildError(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let",
      "bindings":{"x":{"type":"Chain","stages":[
         {"type":"TumblingWindow","periodMs":60000},
         {"type":"VectorReducer","fn":"max"}]}},
      "body":{"type":"Switch","select":0,"cases":[
         {"type":"Chain","stages":[{"type":"Ref","name":"x"},{"type":"Expr","expr":{"ref":"value"}}]},
         {"type":"Chain","stages":[{"type":"Ref","name":"x"},
             {"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},100]}}]}]}},
    "pipeline":[{"type":"Worker","fn":"sum"}]})");
  EXPECT_NE(err.find("Let binding 'x' at node"), std::string::npos) << err;
}

// Review finding (ENC-1840): a rollup window whose period is not a whole
// multiple of the upstream grid places a re-sent bar by its NEW latest event
// time, possibly in another bucket than its first copy — counted twice.
TEST(ReSentBucketReplay, AMisalignedRollupIsRefused) {
  for (const char* period : {"30000", "90000"}) {
    const std::string json = std::string(R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"},
      {"type":"TumblingWindow","periodMs":)") + period + R"(},{"type":"VectorReducer","fn":"count"}]})";
    const auto err = buildError(json.c_str());
    EXPECT_NE(err.find("TumblingWindow at pipeline[2]"), std::string::npos) << period << ": " << err;
    EXPECT_NE(err.find("whole multiple"), std::string::npos) << err;
  }
}

// An aligned rollup (60s into 300s) with a running sum on top: live, with a
// straggler re-sending minute 0, merges to exactly the fill.
TEST(ReSentBucketReplay, AnAlignedRollupThenARunningSumConvergesWithTheFill) {
  constexpr const char* kJson = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":120000},
                {"type":"VectorReducer","fn":"max"},
                {"type":"TumblingWindow","periodMs":120000,"latenessMs":240000},
                {"type":"VectorReducer","fn":"sum"},
                {"type":"Worker","fn":"sum"}]})";
  std::vector<Tick> live = kLive;
  live.push_back({240'000, 60});
  live.push_back({300'000, 70});
  const auto l = runThroughResponder(kJson, live);
  const auto f = runThroughResponder(kJson, inEventTimeOrder(live));
  ASSERT_FALSE(f.merged.empty());
  expectSameMerge(l, f);
}

// Review finding (ENC-1840, round 2): a Pack whose field is itself member-wise
// emits one record per member, all under one key — the mark must survive it.
TEST(ReSentBucketReplay, AMemberWisePackFieldStaysMemberWise) {
  for (const char* inner : {
         R"({"type":"Tee","outputs":[{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
                                     {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})",
         R"({"type":"Aggregate","arity":2,"inputs":[{"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
                                                   {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]})"}) {
    for (const char* consumer : {R"({"type":"Worker","fn":"sum"})",
                                 R"({"type":"TumblingWindow","periodMs":300000})"}) {
      const std::string json = std::string(R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"BucketTime","ms":60000,"child":{"type":"Pack","fields":{"a":)") + inner +
        R"(}}},"pipeline":[{"type":"Field","name":"a"},)" + consumer + "]}";
      const auto err = buildError(json.c_str());
      EXPECT_NE(err.find("at node.child.fields.a"), std::string::npos) << json << "\n" << err;
    }
  }
}

// Review finding (ENC-1840, round 3): Switch cases that bucket for themselves
// each emit per bucket, so two of them put two values under one key.
TEST(ReSentBucketReplay, SwitchCasesThatBucketOnTheirOwnAreMemberWise) {
  for (const char* json : {
         // own sources
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Switch","select":0,"cases":[
               {"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},
                 {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},
               {"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},
                 {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]}]},
             "pipeline":[{"type":"Worker","fn":"sum"}]})",
         // one unkeyed binding, windowed separately on each path
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"Let","bindings":{"x":{"type":"Expr","expr":{"ref":"value"}}},
               "body":{"type":"Switch","select":0,"cases":[
                 {"type":"Chain","stages":[{"type":"Ref","name":"x"},
                   {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},
                 {"type":"Chain","stages":[{"type":"Ref","name":"x"},
                   {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"min"}]}]}},
             "pipeline":[{"type":"Worker","fn":"sum"}]})",
         // a window per case over the ROUTED values: one minute can close in both
         R"({"key":1,"streamKey":"BTC","field":"px",
             "pipeline":[{"type":"Switch","select":{"op":"gt","args":[{"ref":"value"},100]},"cases":[
                 {"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},
                 {"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]}]},
               {"type":"Worker","fn":"sum"}]})",
       }) {
    const auto err = buildError(json);
    EXPECT_NE(err.find("Switch at"), std::string::npos) << json << "\n" << err;
  }
}

// A Switch that only routes a keyed value to stateless cases stays legal.
TEST(ReSentBucketReplay, ASwitchThatOnlyRoutesKeyedValuesStillBuilds) {
  EXPECT_EQ(buildError(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"},
      {"type":"Switch","select":{"op":"gt","args":[{"ref":"value"},100]},"cases":[
        {"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},2]}},
        {"type":"Expr","expr":{"op":"mul","args":[{"ref":"value"},3]}}]},
      {"type":"Worker","fn":"sum"}]})"), "");
}

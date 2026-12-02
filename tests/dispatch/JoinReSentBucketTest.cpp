// ENC-1847 / chart-fill SPEC D-g, D-h — a join pairs a re-sent bucket with the
// other inputs' values for the SAME bucket key.
//
// Two inputs, each its own window over its own field: `p` over px, `q` over
// qty. A straggler carries only px, so only `p` re-sends its closed minute 0 —
// after `q` has already moved on to minute 1. Each run goes through a real
// (pool-less) Dispatcher and ends in a Responder; the consumer side is the
// per-key merge (DynaCharting ENC-1784): per bucket key, the HIGHER watermark
// wins. A live run must merge to exactly what a fill (the same ticks in
// event-time order, so no re-send at all) merges to.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Aggregate.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/InputPort.hpp"
#include "krn/nodes/Pack.hpp"
#include "krn/nodes/Responder.hpp"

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

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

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
  // Per bucket key, every value sent under it, in send order (= watermark
  // order: the Responder stamps each send strictly higher).
  std::map<std::int64_t, std::vector<std::string>> sent;
  std::int64_t lastWatermark = 0;
  bool         watermarkMonotone = true;

  // The per-key merge: the value with the highest watermark.
  std::map<std::int64_t, std::string> merged() const {
    std::map<std::int64_t, std::string> m;
    for (const auto& [k, v] : sent) m[k] = v.back();
    return m;
  }
  // For a member-wise Aggregate: the last tuple sent under each key.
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

WireLog run(const char* json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  WireLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        if (sv.watermarkNs <= log.lastWatermark) log.watermarkMonotone = false;
        log.lastWatermark = sv.watermarkNs;
        log.sent[sv.bucketStartMs].push_back(show(sv.value));
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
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

// Each input is its own window over its own field; lateness reaches back far
// enough for the straggler.
#define P_INPUT \
  R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"px"},)" \
  R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":180000},)" \
  R"({"type":"VectorReducer","fn":"last"}]})"
#define Q_INPUT \
  R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":"qty"},)" \
  R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":180000},)" \
  R"({"type":"VectorReducer","fn":"last"}]})"

// Minutes 0..3 carry both fields; the straggler (px 99 @45s, minute 0's latest
// event) arrives after minute 1 has closed on BOTH inputs, so `q` already holds
// minute 1 when `p` re-sends minute 0.
const std::vector<Tick> kLive = {
  {10'000, 10, 1}, {61'000, 20, 2}, {121'000, 30, 3},
  {45'000, 99, std::nullopt},                           // straggler
  {181'000, 40, 4}, {241'000, 50, 5}};

std::string packJson(const char* emit) {
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px","emit":")") + emit +
         R"(","node":{"type":"Pack","fields":{"p":)" P_INPUT R"(,"q":)" Q_INPUT R"(}}})";
}

} // namespace

// Pack, emit on every update: the re-sent `p` for minute 0 is joined with `q`'s
// value FOR MINUTE 0, not with `q`'s latest (minute 1).
TEST(JoinReSentBucket, PackOnUpdatePairsAReSentBucketWithTheSameBucket) {
  const auto json = packJson("onUpdate");
  const auto live = run(json.c_str(), kLive);
  const auto fill = run(json.c_str(), inEventTimeOrder(kLive));
  EXPECT_TRUE(live.watermarkMonotone);
  ASSERT_EQ(fill.merged().at(kT0Ms), "p=99,q=1");
  EXPECT_EQ(live.merged(), fill.merged());
  EXPECT_GE(live.sent.at(kT0Ms).size(), 2u) << "minute 0 was re-sent";
}

// Pack, emit on bucket close: the re-sent `p` for minute 0 completes minute 0
// again with `q`'s minute-0 value, so minute 0 is re-emitted.
TEST(JoinReSentBucket, PackOnBucketCloseReEmitsAReSentBucket) {
  const auto json = packJson("onBucketClose");
  const auto live = run(json.c_str(), kLive);
  const auto fill = run(json.c_str(), inEventTimeOrder(kLive));
  ASSERT_EQ(fill.merged().at(kT0Ms), "p=99,q=1");
  ASSERT_EQ(fill.merged().size(), 4u) << "minutes 0..3 closed";
  EXPECT_EQ(live.merged(), fill.merged());
  EXPECT_EQ(live.sent.at(kT0Ms).size(), 2u) << "minute 0 sent, then re-sent once";
}

// OnUpdate's as-of rule: a minute that one input never emitted takes that
// input's value for the latest minute before it. A re-send of that earlier
// minute therefore changes the later record too, and it is re-sent.
TEST(JoinReSentBucket, PackOnUpdateReSendsALaterRecordThatReadTheReSentBucket) {
  // `p` has no minute 1 (no px in minute 1), so minute 1's record reads p's
  // minute 0. The straggler then changes p's minute 0.
  const std::vector<Tick> live = {
    {10'000, 10, 1}, {61'000, std::nullopt, 2}, {121'000, 30, 3},
    {45'000, 99, std::nullopt},
    {181'000, 40, 4}, {241'000, 50, 5}};
  const auto json = packJson("onUpdate");
  const auto l = run(json.c_str(), live);
  const auto f = run(json.c_str(), inEventTimeOrder(live));
  ASSERT_EQ(f.merged().at(kT0Ms + kMinMs), "p=99,q=2");
  EXPECT_EQ(l.merged(), f.merged());
}

// Aggregate: the straggler's re-sent minute 0 must update minute 0's tuple.
// Two tick orders: the re-send is either overwritten by `p`'s next bucket
// before `q` completes the pending tuple (minute 0 silently stays stale), or
// it is paired with `q`'s NEXT bucket and emitted under it.
TEST(JoinReSentBucket, AggregatePairsAReSentBucketWithTheSameBucket) {
  constexpr const char* kJson =
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Aggregate","arity":2,"inputs":[)" P_INPUT "," Q_INPUT R"(]}})";

  // Overwritten: minute 2 closes on both inputs at once, `p` first.
  {
    const auto live = run(kJson, kLive);
    const auto fill = run(kJson, inEventTimeOrder(kLive));
    ASSERT_EQ(fill.lastTuples(2).at(kT0Ms), "99,1");
    EXPECT_EQ(live.lastTuples(2), fill.lastTuples(2));
  }
  // Paired with the next bucket: `q` closes minute 2 before `p` does.
  {
    const std::vector<Tick> live = {
      {10'000, 10, 1}, {61'000, 20, 2}, {121'000, 30, 3},
      {45'000, 99, std::nullopt},
      {181'000, std::nullopt, 4}, {182'000, 40, std::nullopt}, {241'000, 50, 5}};
    const auto l = run(kJson, live);
    const auto f = run(kJson, inEventTimeOrder(live));
    ASSERT_EQ(f.lastTuples(2).at(kT0Ms), "99,1");
    ASSERT_EQ(f.lastTuples(2).at(kT0Ms + 2 * kMinMs), "30,3");
    EXPECT_EQ(l.lastTuples(2), f.lastTuples(2));
  }
}

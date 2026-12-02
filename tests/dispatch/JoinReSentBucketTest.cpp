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
#include "krn/nodes/TumblingWindow.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <chrono>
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

// ---------------------------------------------------------------------------
// Node level: the bound, and the shapes that must not change.
namespace {

struct Sink final : INode {
  std::vector<StreamValue> out;
  void onValue(const StreamValue& sv) override { out.push_back(sv); }
  void shutdown() noexcept override {}
  std::vector<std::string> shown() const {
    std::vector<std::string> s;
    for (const auto& v : out) s.push_back(show(v.value) + "@" + std::to_string(v.bucketStartMs));
    return s;
  }
};

StreamValue at(double v, std::int64_t bucketMs) {
  return StreamValue{"S", ArgType{v}, bucketMs, (kT0Ms + bucketMs + 1) * kMsNs};
}

constexpr std::size_t kMaxKeys = 1000;   // Pack::MAX_KEYS, Aggregate::MAX_KEYS

template <class Join>
struct TwoPorts {
  std::shared_ptr<Sink> sink = std::make_shared<Sink>();
  std::shared_ptr<Join> join;
  std::shared_ptr<InputPort> p0, p1;
  explicit TwoPorts(std::shared_ptr<Join> j) : join(std::move(j)) {
    p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(join), 0);
    p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(join), 1);
  }
};

TwoPorts<Pack> makePack(EmitPolicy emit) {
  auto sink = std::make_shared<Sink>();
  TwoPorts<Pack> t(std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                          JoinBy::StreamKey, "", emit));
  t.sink = sink;
  return t;
}

TwoPorts<Aggregate> makeAggregate() {
  auto sink = std::make_shared<Sink>();
  TwoPorts<Aggregate> t(std::make_shared<Aggregate>(2, sink));
  t.sink = sink;
  return t;
}

} // namespace

// In key order a keyed Pack is exactly combineLatest, record for record.
TEST(JoinReSentBucket, PackInKeyOrderIsExactlyCombineLatest) {
  auto t = makePack(EmitPolicy::OnUpdate);
  t.p0->onValue(at(1, kMinMs));
  t.p1->onValue(at(10, kMinMs));
  t.p0->onValue(at(2, 2 * kMinMs));
  t.p1->onValue(at(20, 2 * kMinMs));
  const auto m1 = std::to_string(kMinMs), m2 = std::to_string(2 * kMinMs);
  EXPECT_EQ(t.sink->shown(), (std::vector<std::string>{
    "p=1,q=10@" + m1, "p=2,q=10@" + m2, "p=2,q=20@" + m2}));
}

// A value for a key older than every key kept is dropped, never joined with
// the wrong bucket; a key still kept is updated and re-emitted.
TEST(JoinReSentBucket, PackDropsAValueOlderThanEveryKeptKey) {
  auto t = makePack(EmitPolicy::OnBucketClose);
  for (std::size_t k = 1; k <= kMaxKeys + 1; ++k) {
    t.p0->onValue(at(static_cast<double>(k), static_cast<std::int64_t>(k) * kMinMs));
    t.p1->onValue(at(static_cast<double>(k) * 10, static_cast<std::int64_t>(k) * kMinMs));
  }
  ASSERT_EQ(t.sink->out.size(), kMaxKeys + 1);
  t.p0->onValue(at(-1, kMinMs));                     // key 1 was evicted
  EXPECT_EQ(t.sink->out.size(), kMaxKeys + 1) << "an evicted key was joined";
  t.p0->onValue(at(-2, 2 * kMinMs));                 // key 2 is kept
  ASSERT_EQ(t.sink->out.size(), kMaxKeys + 2);
  EXPECT_EQ(show(t.sink->out.back().value), "p=-2,q=20");
  EXPECT_EQ(t.sink->out.back().bucketStartMs, 2 * kMinMs);
}

// OnUpdate: a field's value at an evicted key is still its as-of value for
// the later keys it holds nothing for.
TEST(JoinReSentBucket, PackCarriesAnEvictedValueForward) {
  auto t = makePack(EmitPolicy::OnUpdate);
  t.p0->onValue(at(7, kMinMs));
  for (std::size_t k = 1; k <= kMaxKeys + 2; ++k)
    t.p1->onValue(at(static_cast<double>(k), static_cast<std::int64_t>(k) * kMinMs));
  ASSERT_FALSE(t.sink->out.empty());
  EXPECT_EQ(show(t.sink->out.back().value), "p=7,q=" + std::to_string(kMaxKeys + 2));
}

TEST(JoinReSentBucket, AggregateDropsAValueOlderThanEveryKeptKey) {
  auto t = makeAggregate();
  for (std::size_t k = 1; k <= kMaxKeys + 1; ++k) {
    t.p0->onValue(at(static_cast<double>(k), static_cast<std::int64_t>(k) * kMinMs));
    t.p1->onValue(at(static_cast<double>(k) * 10, static_cast<std::int64_t>(k) * kMinMs));
  }
  ASSERT_EQ(t.sink->out.size(), 2 * (kMaxKeys + 1));
  t.p0->onValue(at(-1, kMinMs));                     // key 1 was evicted
  EXPECT_EQ(t.sink->out.size(), 2 * (kMaxKeys + 1)) << "an evicted key was joined";
  t.p0->onValue(at(-2, 2 * kMinMs));                 // key 2 is kept: re-emitted
  ASSERT_EQ(t.sink->out.size(), 2 * (kMaxKeys + 2));
  const auto n = t.sink->out.size();
  EXPECT_EQ(show(t.sink->out[n - 2].value), "-2");
  EXPECT_EQ(show(t.sink->out[n - 1].value), "20");
  EXPECT_EQ(t.sink->out[n - 1].bucketStartMs, 2 * kMinMs);
}

// An input with no bucket key (a raw source beside a window): the barrier, as
// before ENC-1847 — last value wins per input, the tuple resets on completion.
TEST(JoinReSentBucket, AggregateWithAnUnkeyedInputKeepsTheBarrier) {
  auto t = makeAggregate();
  t.p0->onValue(at(1, kMinMs));
  t.p1->onValue(at(10, 0));
  t.p0->onValue(at(2, 2 * kMinMs));
  t.p0->onValue(at(3, 3 * kMinMs));
  t.p1->onValue(at(20, 0));
  EXPECT_EQ(t.sink->shown(), (std::vector<std::string>{
    "1@0", "10@0", "3@0", "20@0"}));
}

// Review finding (ENC-1847): a record re-emitted for a LATER key keeps an event
// time inside that key, never the arriving value's. A downstream event-time
// window places values by event time, so a wrong one lands in the wrong bucket.
TEST(JoinReSentBucket, PackOnUpdateReEmitsALaterKeyAtItsOwnEventTime) {
  auto t = makePack(EmitPolicy::OnUpdate);
  for (std::int64_t k = 4; k <= 7; ++k) t.p1->onValue(at(static_cast<double>(k), k * kMinMs));
  t.p0->onValue(at(1, 4 * kMinMs));                  // reads into keys 5..7 too
  ASSERT_EQ(t.sink->out.size(), 4u);
  for (const auto& o : t.sink->out) {
    const std::int64_t etMs = o.eventTimeNs / kMsNs - kT0Ms;
    EXPECT_GE(etMs, o.bucketStartMs);
    EXPECT_LT(etMs, o.bucketStartMs + kMinMs) << "key " << o.bucketStartMs;
  }
}

// ENC-1855 (reverses the end-to-end rollup ENC-1847 built on purpose): a
// window below a JOIN of windows is refused at build. The join's inputs keep
// separate event-time clocks, so one input carries the rollup's clock ahead of
// the other's re-sends by a gap nothing declares. Reproduced before the
// refusal, with every lateness 180 s (so ENC-1853's own rule held):
//   Chain[Pack{p: px->TW(1m), q: qty->TW(1m)}, Field p, TW(1m, late 3m), last]
//   live: px/qty @0:10 (1,1), @1:10 (5,2); qty only @2:10, 3:10, 3:50, 4:10;
//         straggler px=7 @0:20; then @6:40 (2,7).
//   p's clock is at 1:10, so p accepts the straggler and re-sends minute 0 at
//   0:20; q has closed minute 3 at 3:50, so the rollup's cutoff is 0:50 and it
//   drops the re-send (window.late_dropped).
//   fill {0:7, 1:5, 2:5, 3:5}   live {0:1, 1:5, 2:5, 3:5}
namespace {
std::string buildError(const std::string& json) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  auto responder = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  try {
    auto chain = tree::buildForRequest(d, deps, responder);
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}
} // namespace

// The reproduction above, kept executable: the join and Field are built by the
// builder (that much is allowed), and the refused rollup is a real
// TumblingWindow attached past the Responder, so only the build check is
// bypassed. Live drops p's re-send that a fill keeps.
TEST(JoinReSentBucket, ARollupBelowAJoinOfWindowsDropsLiveWhatAFillKeeps) {
  struct Rollup {
    std::shared_ptr<Sink> sink = std::make_shared<Sink>();
    std::shared_ptr<TumblingWindow> window = std::make_shared<TumblingWindow>(
        std::chrono::milliseconds(60'000), sink, std::chrono::milliseconds(180'000));
    std::map<std::int64_t, std::string> merged() const {
      std::map<std::int64_t, std::string> m;
      for (const auto& v : sink->out)
        if (auto vec = std::get_if<std::vector<double>>(&v.value); vec && !vec->empty()) {
          std::ostringstream os;
          os << vec->back();
          m[v.bucketStartMs] = os.str();
        }
      return m;
    }
  };
  const std::string json =
    R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)"
    R"({"type":"Pack","fields":{"p":)" P_INPUT R"(,"q":)" Q_INPUT R"(}},)"
    R"({"type":"Field","name":"p"}]}})";
  const std::vector<Tick> live = {
    {10'000, 1, 1}, {70'000, 5, 2}, {130'000, std::nullopt, 3},
    {190'000, std::nullopt, 4}, {230'000, std::nullopt, 5}, {250'000, std::nullopt, 6},
    {20'000, 7, std::nullopt},                          // straggler: p re-sends minute 0
    {400'000, 2, 7}};
  auto drive = [&](const std::vector<Tick>& ticks, Rollup& r) {
    AtomicStore store;
    Dispatcher disp(/*threadPool=*/nullptr, &store);
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    auto responder = std::make_shared<nodes::Responder>(
        [&r](const server::RequestKey&, const StreamValue& sv) { r.window->onValue(sv); },
        server::RequestKey{1});
    rapidjson::Document d;
    d.Parse(json.c_str());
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
  };
  Rollup l, f;
  drive(live, l);
  drive(inEventTimeOrder(live), f);
  const auto lm = l.merged(), fm = f.merged();
  ASSERT_EQ(fm.size(), 4u) << "minutes 0..3 closed";
  EXPECT_EQ(fm.at(kT0Ms), "7");
  EXPECT_EQ(lm.at(kT0Ms), "1") << "the re-sent minute 0 reached the rollup live";
  for (std::int64_t m = 1; m <= 3; ++m)
    EXPECT_EQ(lm.at(kT0Ms + m * kMinMs), fm.at(kT0Ms + m * kMinMs)) << "minute " << m;
  EXPECT_EQ(f.window->lateDropped(), 0u);
  EXPECT_EQ(l.window->lateDropped(), 1u) << "window.late_dropped";
}

TEST(JoinReSentBucket, ARollupBelowAJoinOfWindowsIsRefused) {
  const std::string pack = R"({"type":"Pack","fields":{"p":)" P_INPUT R"(,"q":)" Q_INPUT R"(}})";
  // The reproduced shape and the ENC-1847 5-minute rollup; BucketTime is a
  // window too. (An Aggregate or a Tee merge below a window is already refused
  // as member-wise, ENC-1840, so a Pack is the join this reaches.)
  for (const std::string& rollup : {
         std::string(R"({"type":"TumblingWindow","periodMs":60000,"latenessMs":180000},{"type":"VectorReducer","fn":"last"})"),
         std::string(R"({"type":"TumblingWindow","periodMs":300000,"latenessMs":3600000},{"type":"VectorReducer","fn":"sum"})"),
         std::string(R"({"type":"BucketTime","ms":60000,"latenessMs":3600000,"child":{"type":"Worker","fn":"sum"}})")}) {
    for (const std::string& join : {pack + R"(,{"type":"Field","name":"p"})", pack + R"(,{"type":"Field","name":"q"})"}) {
      const auto err = buildError(
          R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)" +
          join + "," + rollup + "]}}");
      EXPECT_NE(err.find("another bucketing node merged with it"), std::string::npos)
          << join << " -> " << rollup << ": " << err;
      EXPECT_NE(err.find("ENC-1855"), std::string::npos) << err;
    }
  }
  // Control: the same join with no window below it builds, and so does the
  // rollup moved inside each input, before the join.
  EXPECT_EQ(buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)" +
                       pack + R"(,{"type":"Field","name":"p"}]}})"), "");
  EXPECT_EQ(buildError(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Pack","fields":{)"
                       R"("p":{"type":"Chain","stages":[)" P_INPUT R"(,{"type":"TumblingWindow","periodMs":300000,"latenessMs":3600000},{"type":"VectorReducer","fn":"sum"}]},)"
                       R"("q":{"type":"Chain","stages":[)" Q_INPUT R"(,{"type":"TumblingWindow","periodMs":300000,"latenessMs":3600000},{"type":"VectorReducer","fn":"sum"}]}}}})"), "");
}

// Review finding (ENC-1847): a keyed tuple's values are consumed by the
// barrier too, so an input that later turns unkeyed does not re-pair them.
TEST(JoinReSentBucket, AggregateDoesNotRePairAnEmittedKeyedValue) {
  auto t = makeAggregate();
  t.p0->onValue(at(1, kMinMs));
  t.p1->onValue(at(10, kMinMs));
  ASSERT_EQ(t.sink->out.size(), 2u);
  t.p1->onValue(at(20, 0));
  EXPECT_EQ(t.sink->out.size(), 2u) << "value 1 was paired twice";
}

// Review finding (ENC-1847): a NEW key older than every kept key, while the
// keys are full, is dropped as too late (and counted) rather than inserted and
// evicted in silence — and it evicts nothing that was kept.
TEST(JoinReSentBucket, ANewKeyBeyondTheKeptOnesIsTooLate) {
  auto t = makePack(EmitPolicy::OnBucketClose);
  for (std::size_t k = 1; k <= kMaxKeys + 1; ++k) {   // keys 2,4,..: key 2 evicted
    const auto key = static_cast<std::int64_t>(2 * k) * kMinMs;
    t.p0->onValue(at(static_cast<double>(k), key));
    t.p1->onValue(at(static_cast<double>(k), key));
  }
  const auto before = t.sink->out.size();
  t.p0->onValue(at(-1, 3 * kMinMs));                  // between horizon and oldest
  t.p1->onValue(at(-1, 3 * kMinMs));
  EXPECT_EQ(t.sink->out.size(), before);
  t.p0->onValue(at(-4, 4 * kMinMs));                  // key 4, the oldest kept
  ASSERT_EQ(t.sink->out.size(), before + 1) << "a kept key was evicted";
  EXPECT_EQ(show(t.sink->out.back().value), "p=-4,q=2");
}

// ENC-1841 (chart-fill SPEC D-g, history = live; D-f, no look-ahead).
//
// A BAR READS EACH FIELD AS OF ITS OWN LAST EVENT TIME (Nick, option B,
// 2026-12-01). BucketTime samples its pull child (an AtomicAccessor) from the
// AtomicStore. Before this the store kept one latest-ARRIVAL value per key, so
// a straggler's field that newer ticks do not carry was what the open bar's
// next sample read — a value from an earlier event time leaking into a later
// bar — and a re-fired closed bar read a field written after it.
//
// Every test runs the same ticks twice through a real Dispatcher → BucketTime
// → AtomicAccessor → Responder: once as live delivers them (with a straggler)
// and once in event-time order (an L1 fill). The consumer keeps one value per
// bucket key, the higher watermark winning (DynaCharting's merge, ENC-1784).
// Live must equal the fill, key for key.
//
// Slice 1 covers RAW fields. Builtin atomics are ENC-1842
// (tests/dispatch/AsOfBuiltinTest.cpp); computer writes and providers are
// ENC-1843 and ENC-1844; the end-to-end gate is ENC-1845.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/GroupSplit.hpp"
#include "krn/nodes/Tee.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

// One tick: `px` always (it is the clock's field), `vol` only when set.
struct Tick {
  std::int64_t          ms;
  double                px;
  std::optional<double> vol;
};

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

struct Merged {
  std::int64_t watermarkNs;
  double       value;
};

// Per bucket key, the view with the higher watermark.
std::map<std::int64_t, Merged> run(const char* json, const std::vector<Tick>& ticks,
                                   std::size_t buildAfter = 0,
                                   std::size_t* sends = nullptr) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  std::map<std::int64_t, Merged> merged;
  auto responder = std::make_shared<nodes::Responder>(
      [&merged, sends](const server::RequestKey&, const StreamValue& sv) {
        if (sends) ++*sends;
        const double* d = std::get_if<double>(&sv.value);
        auto it = merged.find(sv.bucketStartMs);
        if (it == merged.end() || sv.watermarkNs > it->second.watermarkNs)
          merged[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain;
  for (std::size_t i = 0; i <= ticks.size(); ++i) {
    if (i == buildAfter) chain = tree::buildForRequest(d, deps, responder);
    if (i == ticks.size()) break;
    const Tick& t = ticks[i];
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    if (t.vol) payload->AddMember("vol", *t.vol, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return merged;
}

// Clocked by `px`; each one-minute bar samples `vol`.
constexpr const char* kVolBars = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
})";

void expectLiveEqualsFill(const std::map<std::int64_t, Merged>& live,
                          const std::map<std::int64_t, Merged>& fill) {
  ASSERT_EQ(live.size(), fill.size());
  for (const auto& [bucket, m] : fill) {
    auto it = live.find(bucket);
    ASSERT_NE(it, live.end()) << "bucket " << bucket;
    EXPECT_EQ(it->second.value, m.value)
        << "live and fill disagree on bucket +" << (bucket - kT0Ms) << "ms";
  }
}

} // namespace

// THE REPRODUCTION. Minute 0 carries vol 1 @0s and 2 @30s. Minute 1's ticks
// carry no vol. A straggler @10s (vol 99) arrives once minute 1 is open; it is
// not minute 0's latest event, so nothing re-fires. As of minute 1's last
// event (65s) the latest vol by event time is the 30s tick's 2 — the fill's
// answer. The latest-arrival store answered 99: the straggler's field leaked
// into the open bar.
TEST(AsOfEventTime, ALateTicksFieldNeverLeaksIntoTheOpenBar) {
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0},
    {60'000, 20, std::nullopt},
    {10'000, 5, 99.0},                        // straggler: minute 0 has closed
    {65'000, 21, std::nullopt},
    {120'000, 30, std::nullopt}};             // closes minute 1
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 2u);
  EXPECT_EQ(f.at(kT0Ms).value, 2.0);
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 2.0);
  EXPECT_EQ(l.at(kT0Ms + kMinMs).value, 2.0)
      << "the straggler's vol (99) leaked into the open minute";
  expectLiveEqualsFill(l, f);
}

// The mirror: a re-fired closed bar must not read a field written AFTER it.
// Minute 0's last tick (55s) arrives late, after minute 1's 62s tick wrote
// vol 7. The re-fire samples minute 0 as of 55s: vol 2 (the 30s tick), as the
// fill has it — never 7, which is minute 1's.
TEST(AsOfEventTime, AReFiredBarDoesNotReadANewerField) {
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0},
    {60'000, 20, std::nullopt}, {62'000, 21, 7.0},
    {55'000, 15, std::nullopt},               // straggler: minute 0's latest
    {120'000, 30, std::nullopt}};
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 2u);
  EXPECT_EQ(f.at(kT0Ms).value, 2.0);
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 7.0);
  EXPECT_EQ(l.at(kT0Ms).value, 2.0)
      << "the re-fired minute 0 read minute 1's vol (look-ahead)";
  expectLiveEqualsFill(l, f);
}

// A late tick that IS newer than a field's stored version is that field's
// value as of the open bar — in the fill too. As-of is not "never show a
// straggler": minute 0's last vol is the straggler's own (50s > 30s), and the
// open minute, which carries no vol, reads it as the fill does.
TEST(AsOfEventTime, ALateButNewerFieldIsWhatTheFillShowsToo) {
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0},
    {60'000, 20, std::nullopt},
    {50'000, 14, 5.0},                        // late, but vol's newest by event time
    {65'000, 21, std::nullopt},
    {120'000, 30, std::nullopt}};
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  EXPECT_EQ(f.at(kT0Ms).value, 5.0);
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 5.0);
  expectLiveEqualsFill(l, f);
}

// THE REVIEW'S CASES (ENC-1841 adversarial pass). A straggler changes the
// as-of answer for EVERY bar whose last event is at or after it, so each of
// those bars re-fires or is re-sampled, not only the straggler's own.

// P1: the straggler (50s) is not minute 0's latest event (55s) but is newer
// than its last vol (30s). Minute 0 re-fires as of 55s and reads it.
TEST(AsOfEventTime, AStragglerReFiresItsBucketEvenWhenALaterEventSampledIt) {
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0}, {55'000, 12, std::nullopt},
    {60'000, 20, std::nullopt},
    {50'000, 14, 5.0},
    {120'000, 30, std::nullopt}};
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  EXPECT_EQ(f.at(kT0Ms).value, 5.0);
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 5.0);
  expectLiveEqualsFill(l, f);
}

// P2: no later in-order tick re-binds the open minute; the straggler must
// re-take its pending sample itself.
TEST(AsOfEventTime, AStragglerReSamplesTheOpenBar) {
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0},
    {60'000, 20, std::nullopt},
    {50'000, 14, 5.0},
    {120'000, 30, std::nullopt}};
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 5.0);
  expectLiveEqualsFill(l, f);
}

// P3: closed bars between the straggler's and the open one re-fire too.
TEST(AsOfEventTime, AStragglerReFiresEveryLaterClosedBarWithinTheLateness) {
  constexpr const char* kWide = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":180000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
  })";
  const std::vector<Tick> live = {
    {0, 10, 1.0}, {30'000, 11, 2.0},
    {70'000, 20, std::nullopt}, {125'000, 30, std::nullopt},
    {50'000, 14, 5.0},
    {200'000, 40, std::nullopt}};
  const auto l = run(kWide, live);
  const auto f = run(kWide, inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 3u);
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 5.0);
  EXPECT_EQ(f.at(kT0Ms + 2 * kMinMs).value, 5.0);
  expectLiveEqualsFill(l, f);
}

// P7: a tree with NO bucketing clock reads the latest arrival, exactly as
// before, even when a neighbour on the same store declared the key.
TEST(AsOfEventTime, ANeighboursDeclarationDoesNotChangeAPlainTree) {
  constexpr const char* kPlain = R"({
    "key":2,"streamKey":"BTC","field":"px",
    "node":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}
  })";
  auto plainLastValues = [&](bool withNeighbour) {
    AtomicStore store;
    Dispatcher disp(nullptr, &store);
    tree::Deps deps;
    deps.store = &store;
    deps.dispatcher = &disp;
    std::vector<double> got;
    auto responder = std::make_shared<nodes::Responder>(
        [&got](const server::RequestKey&, const StreamValue& sv) {
          if (auto d = std::get_if<double>(&sv.value)) got.push_back(*d);
        },
        server::RequestKey{2});
    tree::BuiltChain neighbour;
    if (withNeighbour) {
      rapidjson::Document n;
      n.Parse(kVolBars);
      neighbour = tree::buildForRequest(
          n, deps, std::make_shared<nodes::Responder>(
                       [](const server::RequestKey&, const StreamValue&) {},
                       server::RequestKey{1}));
    }
    rapidjson::Document d;
    d.Parse(kPlain);
    auto chain = tree::buildForRequest(d, deps, responder);
    for (const Tick& t : std::vector<Tick>{{10'000, 10, 1.0}, {30'000, 11, 2.0},
                                           {5'000, 12, std::nullopt}}) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      payload->AddMember("px", t.px, payload->GetAllocator());
      if (t.vol) payload->AddMember("vol", *t.vol, payload->GetAllocator());
      Event ev;
      ev.symbol = "BTC";
      ev.payload = payload;
      ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
      disp.onTick(ev);
    }
    for (auto* c : {&chain, &neighbour}) {
      for (auto& n : c->keepAlive) if (n) n->shutdown();
      if (c->head) c->head->shutdown();
    }
    return got;
  };
  const auto alone = plainLastValues(false);
  EXPECT_EQ(alone, (std::vector<double>{1.0, 2.0, 2.0}));
  EXPECT_EQ(plainLastValues(true), alone);
}

// A key no clock declared a lookback on keeps the single latest-ARRIVAL slot,
// exactly as before ENC-1841, and reports no versions.
TEST(AsOfEventTime, AnUndeclaredKeyKeepsItsLatestArrivalSlot) {
  AtomicStore store;
  store.setAt("BTC", "vol", 1.0, 30 * kMsNs);
  store.setAt("BTC", "vol", 99.0, 10 * kMsNs);    // older, arrives later
  EXPECT_EQ(std::get<double>(*store.get("BTC", "vol")), 99.0);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 20 * kMsNs)), 99.0);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 1u);
}

// A declared key answers as of a time, keeps arrival order among equal times
// (the fill's tie-break), says "no value yet" before its first version, and
// retains only the lookback span plus the newest version older than it.
TEST(AsOfEventTime, ADeclaredKeyAnswersAsOfAndIsBounded) {
  AtomicStore store;
  store.declareLookback("BTC", "vol", 1000 * kMsNs);
  store.setAt("BTC", "vol", 1.0, 100 * kMsNs);
  store.setAt("BTC", "vol", 3.0, 300 * kMsNs);
  store.setAt("BTC", "vol", 2.0, 200 * kMsNs);    // late
  store.setAt("BTC", "vol", 2.5, 200 * kMsNs);    // same time, arrives later
  bool known = false;
  EXPECT_FALSE(store.getAsOf("BTC", "vol", 50 * kMsNs, &known).has_value());
  EXPECT_TRUE(known) << "the key exists; it just had no value yet";
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 250 * kMsNs)), 2.5);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 400 * kMsNs)), 3.0);
  EXPECT_EQ(std::get<double>(*store.get("BTC", "vol")), 2.5)
      << "get stays the latest arrival for every reader that asks no time";

  // Far ahead: everything older than 2000ms - 1000ms goes but the newest base.
  store.setAt("BTC", "vol", 4.0, 2000 * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 2u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 1995 * kMsNs)), 3.0);
  // ENC-1871 (manager ruling: refuse, never approximate): a reader asking
  // for a time whose version was pruned is answered UNKNOWN — empty, with the
  // key known so no provider fills it in — and counted. Never the oldest
  // kept version (3.0), which is newer than the time asked.
  known = false;
  const std::uint64_t unknown0 = store.asOfUnknownReads();
  auto lag = store.getAsOf("BTC", "vol", 150 * kMsNs, &known);
  EXPECT_FALSE(lag.has_value());
  EXPECT_TRUE(known);
  EXPECT_EQ(store.asOfUnknownReads(), unknown0 + 1);

  // An untimed write collapses the key to one version: today's behaviour.
  store.set("BTC", "vol", 8.0);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 1u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 1 * kMsNs)), 8.0);
}

// BucketTime declares its lateness span to its pull child, through a clock
// hop, with no builder plumbing.
TEST(AsOfEventTime, BucketTimeDeclaresItsLookbackToItsPullChild) {
  AtomicStore store;
  auto acc = std::make_shared<AtomicAccessor>("BTC", "vol", &store, nullptr);
  BucketTime bt(std::chrono::milliseconds(60'000), acc, false,
                std::chrono::milliseconds(5'000));
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 5'000 * kMsNs);
  EXPECT_EQ(store.lookbackNs("BTC", "px"), -1) << "nobody declared px";
}

// A zero lookback still prunes: only the newest and the base survive.
TEST(AsOfEventTime, AZeroLookbackKeepsOnlyTheNewestAndItsBase) {
  AtomicStore store;
  store.declareLookback("BTC", "vol", 0);
  for (int i = 1; i <= 100; ++i) store.setAt("BTC", "vol", double(i), i * kMsNs);
  EXPECT_LE(store.versionCount("BTC", "vol"), 2u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 100 * kMsNs)), 100.0);
}

// The lookback reaches pull readers through every clock hop: a Tee's outputs
// at build, and a GroupSplit's per-key children as each is built.
TEST(AsOfEventTime, TheLookbackReachesReadersThroughATeeAndAGroupSplit) {
  AtomicStore store;
  auto vol = std::make_shared<AtomicAccessor>("BTC", "vol", &store, nullptr);
  auto tee = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{vol});
  BucketTime overTee(std::chrono::milliseconds(60'000), tee);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 60'000 * kMsNs);

  GroupSplitChildClock cc;
  cc.samplesAtClock = true;
  auto gs = std::make_shared<GroupSplit>(
      [&store](const std::string&) {
        return std::make_shared<AtomicAccessor>("ETH", "oi", &store, nullptr);
      },
      /*deliverToChild=*/true, cc);
  BucketTime overSplit(std::chrono::milliseconds(60'000), gs, false,
                       std::chrono::milliseconds(7'000));
  EXPECT_EQ(store.lookbackNs("ETH", "oi"), -1) << "no child yet";
  (void)overSplit.bindAtClock(StreamValue{"ETH", 1.0, 0, kT0Ms * kMsNs});
  EXPECT_EQ(store.lookbackNs("ETH", "oi"), 7'000 * kMsNs)
      << "the key's child got the lookback when it was built";
  overTee.shutdown();
  overSplit.shutdown();
}

// Review 2, finding 1: a tree built mid-stream. The value the store already
// holds keeps its own event time as the base version, so an older straggler
// arriving after the subscription does not outrank it.
TEST(AsOfEventTime, ASubscriptionMidStreamKeepsTheExistingValuesEventTime) {
  const std::vector<Tick> live = {
    {30'000, 11, 2.0},                         // before the tree is built
    {60'000, 20, std::nullopt},
    {10'000, 5, 99.0},                         // straggler, inside the lateness
    {65'000, 21, std::nullopt},
    {120'000, 30, std::nullopt}};
  const auto l = run(kVolBars, live, /*buildAfter=*/1);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  EXPECT_EQ(f.at(kT0Ms + kMinMs).value, 2.0);
  ASSERT_TRUE(l.count(kT0Ms + kMinMs));
  EXPECT_EQ(l.at(kT0Ms + kMinMs).value, 2.0) << "the straggler's 99 outranked 2";
}

// Review 2, finding 3: a straggler re-fires only the bars whose as-of answer
// it can change. A day of minutes, vol written every minute, one straggler
// carrying vol into minute 0: only minute 0 changes, so (lateness one day)
// live sends minute 0 once more and nothing else — not 1439 re-fires.
TEST(AsOfEventTime, AStragglerReFiresOnlyTheBarsItChanges) {
  constexpr const char* kDay = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":86400000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
  })";
  std::vector<Tick> inOrder;
  for (int m = 0; m < 1440; ++m)
    inOrder.push_back({m * kMinMs + 40'000, 100.0 + m, double(m)});
  std::vector<Tick> live = inOrder;
  live.push_back({50'000, 1.0, 77.0});          // minute 0's newest vol, a day late
  live.push_back({1440 * kMinMs + 1'000, 1.0, std::nullopt});
  inOrder.push_back(live[live.size() - 2]);
  inOrder.push_back(live.back());
  std::size_t liveSends = 0, fillSends = 0;
  const auto l = run(kDay, live, 0, &liveSends);
  const auto f = run(kDay, inEventTimeOrder(inOrder), 0, &fillSends);
  EXPECT_EQ(f.at(kT0Ms).value, 77.0);
  expectLiveEqualsFill(l, f);
  EXPECT_EQ(liveSends, fillSends + 1) << "only minute 0 is sent again";
}

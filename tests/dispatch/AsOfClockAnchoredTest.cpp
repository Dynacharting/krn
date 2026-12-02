// ENC-1871 (chart-fill SPEC M6, D-g history = live, D-f no look-ahead).
//
// AS-OF HISTORY IS KEPT BACK FROM THE READING CLOCK, NOT FROM THE FIELD. The
// as-of store (ENC-1841) used to keep each declared key's versions back from
// that key's OWN newest version, by the lateness. A key whose writes run
// further ahead of the clock that reads it than the lateness — another
// symbol's field, or a quantity-only tick ahead of a late price — had already
// dropped the versions a late bar needs, and the read answered the oldest kept
// version: a value from after the bar (look-ahead). Now each `BucketTime`
// publishes its floor (`AsOfFloor`: the oldest time it may still sample as
// of) and the store, and the Dispatcher's builtin history, keep back to it.
//
// Manager ruling (ENC-1870 / ENC-1871 comments): when a version a read needs
// is gone anyway — the 100,000-version cap, or retention — the read answers
// UNKNOWN, counted and warned, never a newer value.
//
// Every case runs the ticks as live delivers them and in event-time order (an
// L1 fill), merging per bucket key with the higher watermark winning
// (DynaCharting, ENC-1784), and pins the expected bars absolutely: the old
// store failed each of them with a value from after its bar.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Metrics.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

struct Tick {
  std::string                                 symbol;
  std::int64_t                                ms;
  std::vector<std::pair<std::string, double>> fields;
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

struct Result {
  std::map<std::int64_t, Merged> bars;   // per bucket key, higher watermark wins
  std::uint64_t unknownReads{0};
  std::uint64_t lateWritesPruned{0};
  std::uint64_t capDrops{0};
};

// One-minute bars clocked by BTC `px` (default lateness: one period), the
// child reading `(readKey, readField)`. `extra`: more subscriptions (a builtin
// is computed only while one is subscribed).
Result run(const std::string& readKey, const std::string& readField,
           const std::vector<Tick>& ticks, std::size_t maxVersions = 0,
           const std::vector<std::string>& extra = {}) {
  AtomicStore store;
  if (maxVersions) store.setMaxAsOfVersions(maxVersions);
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Result r;
  auto responder = std::make_shared<nodes::Responder>(
      [&r](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        auto it = r.bars.find(sv.bucketStartMs);
        if (it == r.bars.end() || sv.watermarkNs > it->second.watermarkNs)
          r.bars[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{2});
  const std::string json =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"BucketTime","ms":60000,
                  "child":{"type":"AtomicAccessor","streamKey":")" + readKey +
      R"(","field":")" + readField + R"("}}})";
  std::vector<tree::BuiltChain> chains;
  {
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    chains.push_back(tree::buildForRequest(d, deps, responder));
  }
  for (const std::string& e : extra) {
    rapidjson::Document d;
    d.Parse(e.c_str());
    EXPECT_FALSE(d.HasParseError()) << e;
    chains.push_back(tree::buildForRequest(d, deps, sink));
  }
  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : t.fields) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      payload->AddMember(k, rapidjson::Value(v), payload->GetAllocator());
    }
    Event ev;
    ev.symbol      = t.symbol;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  r.unknownReads     = store.asOfUnknownReads();
  r.lateWritesPruned = store.asOfLateWritesPruned();
  r.capDrops         = store.asOfVersionsDropped();
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  return r;
}

void expectBars(const Result& r, const std::map<std::int64_t, double>& want,
                const char* what) {
  ASSERT_EQ(r.bars.size(), want.size()) << what;
  for (const auto& [offsetMs, v] : want) {
    auto it = r.bars.find(kT0Ms + offsetMs);
    ASSERT_NE(it, r.bars.end()) << what << ": no bar +" << offsetMs << "ms";
    EXPECT_DOUBLE_EQ(it->second.value, v)
        << what << ": bar +" << offsetMs << "ms read a value from another time";
  }
}

Tick px(std::int64_t ms) { return {"BTC", ms, {{"px", 1.0}}}; }

} // namespace

// Case 1 (the ticket): a BTC bar reads an ETH field while ETH's ticks run
// well ahead of the BTC clock. ETH runs 4 minutes past it before a late BTC
// trade re-fires bar 0 as of 55 s; the old store had kept ETH only back to
// 240 s and answered 240 for both bars.
TEST(AsOfClockAnchored, ACrossSymbolFieldRunningAheadOfTheClock) {
  std::vector<Tick> live = {px(0), px(50)};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(70'000));
  live.push_back(px(55'000));    // late: bar 0's newest event, re-fired
  live.push_back(px(130'000));   // closes bar 1 (as of 70 s)
  const auto l = run("ETH", "vol", live);
  const auto f = run("ETH", "vol", inEventTimeOrder(live));
  const std::map<std::int64_t, double> want = {{0, 50'000.0}, {kMinMs, 70'000.0}};
  expectBars(f, want, "fill");
  expectBars(l, want, "live");
  EXPECT_EQ(l.unknownReads, 0u);
}

// Case 2 (the ticket): a quantity-only tick at 150 s arrives before a late
// price tick at 50 s. The old store, kept back from qty's own newest (150 s),
// had dropped qty@10 s and qty@40 s, and both bars read qty@80 s.
TEST(AsOfClockAnchored, AQuantityOnlyTickAheadOfALatePrice) {
  const std::vector<Tick> live = {
      px(0),
      {"BTC", 10'000, {{"qty", 10.0}}},
      {"BTC", 40'000, {{"qty", 40.0}}},
      px(45'000),
      px(70'000),                          // closes bar 0 (as of 45 s)
      {"BTC", 80'000, {{"qty", 80.0}}},
      {"BTC", 150'000, {{"qty", 150.0}}},  // quantity only, ahead of the clock
      px(50'000),                          // the late price: bar 0 as of 50 s
      px(130'000),                         // closes bar 1 (as of 70 s)
  };
  const auto l = run("BTC", "qty", live);
  const auto f = run("BTC", "qty", inEventTimeOrder(live));
  const std::map<std::int64_t, double> want = {{0, 40.0}, {kMinMs, 40.0}};
  expectBars(f, want, "fill");
  expectBars(l, want, "live");
  EXPECT_EQ(l.unknownReads, 0u);
}

// Case 3 (ENC-1875, folded in): px@0, px@60, vol@70, vol@130, vol@200, then
// a late vol@30. The old store inserted that write and erased it at once,
// uncounted, so the open bar's as-of-60 s read returned vol@130.
TEST(AsOfClockAnchored, ALateWriteUnderAFieldThatRanAheadIsKept) {
  const std::vector<Tick> live = {
      px(0), px(60'000),
      {"BTC", 70'000, {{"vol", 70.0}}},
      {"BTC", 130'000, {{"vol", 130.0}}},
      {"BTC", 200'000, {{"vol", 200.0}}},
      {"BTC", 30'000, {{"vol", 30.0}}},    // late
      px(125'000),                         // closes bar 1 (as of 60 s)
  };
  const auto l = run("BTC", "vol", live);
  const auto f = run("BTC", "vol", inEventTimeOrder(live));
  // Bar 0 is as of 0 s, when vol had no value: it emits nothing.
  const std::map<std::int64_t, double> want = {{kMinMs, 30.0}};
  expectBars(f, want, "fill");
  expectBars(l, want, "live");
  EXPECT_EQ(l.lateWritesPruned, 0u) << "the late write is within the clock's reach";
  EXPECT_EQ(l.unknownReads, 0u);
}

// Case 4 (the manager ruling, at the cap): ETH runs so far ahead that the
// version cap drops what the late BTC trade's re-fire needs. The re-fired bar
// answers UNKNOWN — nothing is sent, counted and warned — and never a newer
// ETH value; the bar already sent keeps its value.
TEST(AsOfClockAnchored, AVersionDroppedByTheCapAnswersUnknownNeverNewer) {
  std::vector<Tick> live = {px(0), px(50'000)};
  for (std::int64_t ms = 0; ms <= 50'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(70'000));                      // bar 0 sent: as of 50 s
  for (std::int64_t ms = 51'000; ms <= 1'000'000; ms += 1'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(55'000));    // late: re-fire bar 0 as of 55 s — pruned by the cap
  live.push_back(px(130'000));   // closes bar 1 as of 70 s — pruned too
  const auto l = run("ETH", "vol", live, /*maxVersions=*/100);
  EXPECT_GT(l.capDrops, 0u) << "control: the cap was reached";
  expectBars(l, {{0, 50'000.0}}, "live at the cap");
  EXPECT_GE(l.unknownReads, 2u) << "each unanswerable read is counted";
}

// Case 5: builtins (ENC-1842's half of the same store). A BTC bar reads ETH's
// `last` while ETH runs ahead; the Dispatcher's builtin history and the
// store's builtin versions both keep back to the BTC clock's floor.
TEST(AsOfClockAnchored, ABuiltinOfAFieldRunningAheadOfTheClock) {
  std::vector<Tick> live = {px(0), px(50'000)};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back(px(70'000));
  live.push_back(px(55'000));
  live.push_back(px(130'000));
  const std::vector<std::string> subs = {
      R"({"key":2,"streamKey":"ETH","field":"vol"})",
      R"({"key":3,"streamKey":"ETH","field":"last"})"};
  const auto l = run("ETH", "last", live, 0, subs);
  const auto f = run("ETH", "last", inEventTimeOrder(live), 0, subs);
  const std::map<std::int64_t, double> want = {{0, 50'000.0}, {kMinMs, 70'000.0}};
  expectBars(f, want, "fill");
  expectBars(l, want, "live");
}

// The store alone: a timed write older than the base a key keeps is erased
// as it lands, and that is counted (the ENC-1872 rule: never silent); a read
// that needed it answers unknown, counted, never the newer base.
TEST(AsOfClockAnchored, AWriteErasedOnInsertIsCountedAndItsTimeReadsUnknown) {
  AtomicStore store;
  auto floor = std::make_shared<AsOfFloor>();
  store.declareLookback("BTC", "vol", 0, floor);
  store.setAt("BTC", "vol", 50.0, 50 * kMsNs);
  store.setAt("BTC", "vol", 100.0, 100 * kMsNs);
  floor->advanceTo(90 * kMsNs);
  store.setAt("BTC", "vol", 110.0, 110 * kMsNs);    // prunes nothing: 50 is the base
  EXPECT_EQ(store.versionCount("BTC", "vol"), 3u);
  EXPECT_EQ(store.asOfLateWritesPruned(), 0u);
  store.setAt("BTC", "vol", 20.0, 20 * kMsNs);      // older than the base
  EXPECT_EQ(store.asOfLateWritesPruned(), 1u);
  bool known = false;
  EXPECT_FALSE(store.getAsOf("BTC", "vol", 30 * kMsNs, &known).has_value());
  EXPECT_TRUE(known);
  EXPECT_EQ(store.asOfUnknownReads(), 1u);
  EXPECT_DOUBLE_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 60 * kMsNs)), 50.0);

  // The floor rules, not the key's newest: a write 10 minutes ahead keeps
  // everything back to the floor.
  store.setAt("BTC", "vol", 700.0, 700'000 * kMsNs);
  EXPECT_DOUBLE_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 95 * kMsNs)), 50.0);
  EXPECT_DOUBLE_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 105 * kMsNs)), 100.0);
  store.withdrawLookback("BTC", "vol", 0, floor);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), -1);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 1u);
}

// An unset floor (the clock has seen no data) keeps everything, to the cap.
TEST(AsOfClockAnchored, AnUnsetFloorKeepsEverythingToTheCap) {
  AtomicStore store;
  store.setMaxAsOfVersions(10);
  auto floor = std::make_shared<AsOfFloor>();
  store.declareLookback("ETH", "vol", 0, floor);
  for (int i = 1; i <= 8; ++i) store.setAt("ETH", "vol", double(i), i * 60'000 * kMsNs);
  EXPECT_EQ(store.versionCount("ETH", "vol"), 8u);
  for (int i = 9; i <= 20; ++i) store.setAt("ETH", "vol", double(i), i * 60'000 * kMsNs);
  EXPECT_EQ(store.versionCount("ETH", "vol"), 10u);
  EXPECT_EQ(store.asOfVersionsDropped(), 10u);
}

// ENC-1870 (chart-fill SPEC D-g; follow-up to ENC-1841's as-of store).
//
// An as-of lookback a clock declares on an `AtomicStore` key is a reference
// held by the declaring `AtomicAccessor`, withdrawn when that node is torn
// down. Once no declarer remains the key collapses back to one latest-arrival
// slot. Independently, the versions one key keeps are capped
// (`kMaxAsOfVersions`); past the cap the oldest go and are counted.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Metrics.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <variant>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight

// The ticket's repro: one-minute bars of `vol`, clocked by `px`, under a
// lateness of 4e12 ms (the largest accepted, ~126 years).
constexpr const char* kHugeLateness = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,"latenessMs":4000000000000,
          "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
})";

struct Rig {
  AtomicStore store;
  Dispatcher  disp{/*threadPool=*/nullptr, &store};
  tree::Deps  deps;
  std::shared_ptr<nodes::Responder> responder;
  Rig() {
    deps.store      = &store;
    deps.dispatcher = &disp;
    responder = std::make_shared<nodes::Responder>(
        [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  }
  tree::BuiltChain build(const char* json) {
    rapidjson::Document d;
    d.Parse(json);
    EXPECT_FALSE(d.HasParseError()) << json;
    return tree::buildForRequest(d, deps, responder);
  }
  void tick(std::int64_t ms) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", 1.0, payload->GetAllocator());
    payload->AddMember("vol", double(ms), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
    disp.onTick(ev);
  }
};

void teardown(tree::BuiltChain& chain) {
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
}

} // namespace

// The ticket's repro, end to end through the builder and a real Dispatcher:
// after teardown 200,000 in-order ticks leave ONE version of BTC/vol.
TEST(AsOfLookbackWithdraw, TheReproEndsWithOneVersionAfterTeardown) {
  Rig rig;
  auto chain = rig.build(kHugeLateness);
  ASSERT_EQ(rig.store.lookbackNs("BTC", "vol"), 4'000'000'000'000LL * kMsNs);
  for (int i = 0; i < 100; ++i) rig.tick(i);
  // Control: while the tree lives, the key keeps history — the counter below
  // would read 1 for a wrong reason if declaration never happened.
  EXPECT_GT(rig.store.versionCount("BTC", "vol"), 50u);

  teardown(chain);
  EXPECT_EQ(rig.store.lookbackNs("BTC", "vol"), -1) << "no declarer remains";
  for (int i = 100; i < 200'100; ++i) rig.tick(i);
  EXPECT_EQ(rig.store.versionCount("BTC", "vol"), 1u);
  EXPECT_EQ(std::get<double>(*rig.store.get("BTC", "vol")), 200'099.0);
  EXPECT_EQ(std::get<double>(*rig.store.getAsOf("BTC", "vol", (kT0Ms + 5) * kMsNs)),
            200'099.0)
      << "an undeclared key answers every time with its latest arrival";
}

// Without the teardown, the same repro is bounded by the cap and counted. Run
// end to end under a small cap (a Debug build pays ~0.1 ms per live tick).
TEST(AsOfLookbackWithdraw, TheReproWithoutTeardownStopsAtTheCapAndCounts) {
  Rig rig;
  rig.store.setMaxAsOfVersions(1'000);
  auto chain = rig.build(kHugeLateness);
  const auto before = util::MetricRegistry::instance().snapshotCounters();
  const double metric0 = before.contains("store.asof_versions_dropped")
                             ? before.at("store.asof_versions_dropped") : 0.0;
  for (int i = 0; i < 5'000; ++i) rig.tick(i);
  EXPECT_EQ(rig.store.versionCount("BTC", "vol"), 1'000u);
  EXPECT_EQ(rig.store.asOfVersionsDropped(), 4'000u);
  const auto after = util::MetricRegistry::instance().snapshotCounters();
  ASSERT_TRUE(after.contains("store.asof_versions_dropped"));
  EXPECT_GE(after.at("store.asof_versions_dropped") - metric0, 4'000.0);
  // ENC-1871 (manager ruling): a time older than what the cap kept is
  // answered UNKNOWN and counted — never the oldest kept (4,000), which is
  // from after the time asked.
  const std::uint64_t unknown0 = rig.store.asOfUnknownReads();
  bool known = false;
  auto old = rig.store.getAsOf("BTC", "vol", (kT0Ms + 10) * kMsNs, &known);
  EXPECT_FALSE(old.has_value());
  EXPECT_TRUE(known);
  EXPECT_EQ(rig.store.asOfUnknownReads(), unknown0 + 1);
  // The oldest kept time itself still reads exactly.
  auto edge = rig.store.getAsOf("BTC", "vol", (kT0Ms + 4'000) * kMsNs);
  ASSERT_TRUE(edge.has_value());
  EXPECT_EQ(std::get<double>(*edge), 4'000.0);
  teardown(chain);
  EXPECT_EQ(rig.store.versionCount("BTC", "vol"), 1u);
}

// The default cap: 200,000 in-order versions on a key declared ~126 years
// back keep exactly `kMaxAsOfVersions`, the rest counted.
TEST(AsOfLookbackWithdraw, TheDefaultCapHoldsUnderTheLargestLateness) {
  AtomicStore store;
  EXPECT_EQ(store.maxAsOfVersions(), kMaxAsOfVersions);
  store.declareLookback("BTC", "vol", 4'000'000'000'000LL * kMsNs);
  for (int i = 1; i <= 200'000; ++i) store.setAt("BTC", "vol", double(i), i * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), kMaxAsOfVersions);
  EXPECT_EQ(store.asOfVersionsDropped(), 200'000u - kMaxAsOfVersions);
  store.withdrawLookback("BTC", "vol", 4'000'000'000'000LL * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 1u);
}

// Declarations are reference-counted: the widest LIVE one governs, a narrower
// withdrawal changes nothing, the widest's withdrawal prunes to the next, and
// the last one's collapses the key.
TEST(AsOfLookbackWithdraw, DeclarationsAreReferenceCounted) {
  AtomicStore store;
  store.declareLookback("BTC", "vol", 5 * kMsNs);
  store.declareLookback("BTC", "vol", 60 * kMsNs);
  store.declareLookback("BTC", "vol", 60 * kMsNs);
  for (int i = 1; i <= 100; ++i) store.setAt("BTC", "vol", double(i), i * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 62u);   // [40, 100] + base

  store.withdrawLookback("BTC", "vol", 1 * kMsNs);    // never declared: no-op
  store.withdrawLookback("BTC", "vol", 5 * kMsNs);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 60 * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 62u);

  store.withdrawLookback("BTC", "vol", 60 * kMsNs);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 60 * kMsNs) << "one 60ms declarer is left";
  store.declareLookback("BTC", "vol", 5 * kMsNs);
  store.withdrawLookback("BTC", "vol", 60 * kMsNs);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 5 * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 7u) << "pruned to [95, 100] + base now";
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 97 * kMsNs)), 97.0);

  store.withdrawLookback("BTC", "vol", 5 * kMsNs);
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), -1);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 1u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 50 * kMsNs)), 100.0);
  store.withdrawLookback("BTC", "vol", 5 * kMsNs);    // over-withdrawal: no-op

  // A key withdrawn and declared again starts from its current value as base.
  store.declareLookback("BTC", "vol", 10 * kMsNs);
  store.setAt("BTC", "vol", 101.0, 101 * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 2u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "vol", 100 * kMsNs)), 100.0);
}

// Two subscriptions on one key: tearing one down keeps the other's history;
// tearing both down collapses the key.
TEST(AsOfLookbackWithdraw, ASecondTreeKeepsTheKeyDeclared) {
  Rig rig;
  auto wide = rig.build(kHugeLateness);
  auto narrow = rig.build(R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
  })");
  for (int i = 0; i < 100; ++i) rig.tick(i * 1'000);
  teardown(wide);
  EXPECT_EQ(rig.store.lookbackNs("BTC", "vol"), 60'000 * kMsNs);
  for (int i = 100; i < 300; ++i) rig.tick(i * 1'000);
  // ENC-1871: kept back to the clock's floor, which a tick's store write sees
  // as of the PREVIOUS tick (the clock moves after the write): one more.
  EXPECT_LE(rig.store.versionCount("BTC", "vol"), 63u) << "pruned to the narrow span";
  EXPECT_GT(rig.store.versionCount("BTC", "vol"), 1u);
  teardown(narrow);
  EXPECT_EQ(rig.store.lookbackNs("BTC", "vol"), -1);
  EXPECT_EQ(rig.store.versionCount("BTC", "vol"), 1u);
}

// A configured cap below the lookback's reach is counted, and a declaration
// made on an accessor after its shutdown is not made (nothing would withdraw
// it — a GroupSplit child built late).
TEST(AsOfLookbackWithdraw, ASmallCapAndALateDeclaration) {
  AtomicStore store;
  store.setMaxAsOfVersions(100);
  EXPECT_EQ(store.maxAsOfVersions(), 100u);
  store.declareLookback("BTC", "vol", 1'000'000 * kMsNs);
  for (int i = 1; i <= 1'000; ++i) store.setAt("BTC", "vol", double(i), i * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 100u);
  EXPECT_EQ(store.asOfVersionsDropped(), 900u);

  store.setMaxAsOfVersions(0);
  EXPECT_EQ(store.maxAsOfVersions(), 2u) << "a version and its base, at least";

  auto acc = std::make_shared<AtomicAccessor>("ETH", "oi", &store, nullptr);
  acc->shutdown();
  acc->declareAsOfLookback(AsOfDemand{7 * kMsNs, nullptr});
  EXPECT_EQ(store.lookbackNs("ETH", "oi"), -1);
}

// A withdrawal that re-prunes under a cap lowered since the last write counts
// what the cap drops (review finding: it used to be dropped uncounted).
TEST(AsOfLookbackWithdraw, AWithdrawalCountsWhatTheCapDrops) {
  AtomicStore store;
  store.declareLookback("BTC", "vol", 1'000'000 * kMsNs);
  store.declareLookback("BTC", "vol", 500'000 * kMsNs);
  for (int i = 1; i <= 50; ++i) store.setAt("BTC", "vol", double(i), i * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 50u);
  store.setMaxAsOfVersions(10);
  store.withdrawLookback("BTC", "vol", 1'000'000 * kMsNs);
  EXPECT_EQ(store.versionCount("BTC", "vol"), 10u);
  EXPECT_EQ(store.asOfVersionsDropped(), 40u);
}

// The accessor withdraws EVERY declaration it holds — one per clock that
// bound it — and only once, however often it is shut down.
TEST(AsOfLookbackWithdraw, AnAccessorWithdrawsEachDeclarationOnce) {
  AtomicStore store;
  auto acc = std::make_shared<AtomicAccessor>("BTC", "vol", &store, nullptr);
  BucketTime a(std::chrono::milliseconds(60'000), acc, false,
               std::chrono::milliseconds(5'000));
  BucketTime b(std::chrono::milliseconds(60'000), acc, false,
               std::chrono::milliseconds(9'000));
  store.declareLookback("BTC", "vol", 1 * kMsNs);   // someone else's
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 9'000 * kMsNs);
  acc->shutdown();
  acc->shutdown();
  EXPECT_EQ(store.lookbackNs("BTC", "vol"), 1 * kMsNs) << "the other declarer stays";
  a.shutdown();
  b.shutdown();
}

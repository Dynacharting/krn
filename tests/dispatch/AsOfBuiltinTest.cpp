// ENC-1842 (chart-fill SPEC M6, slice 2; D-g history = live, D-f no look-ahead).
//
// BUILTIN ATOMICS AS OF EVENT TIME. ENC-1841 made a bar read each RAW field as
// of its own last event time. Builtin atomics (`Dispatcher::
// computeAndStoreAtomics`: mean, sum, last, ...) were still computed over an
// ARRIVAL-ordered history and written untimed, so a straggler's builtin value
// leaked into the open bar and a re-fired closed bar read a value computed
// over ticks from after it.
//
// Every test runs the same ticks twice through a real Dispatcher → BucketTime
// → AtomicAccessor(<builtin>) → Responder: once as live delivers them (with a
// straggler) and once in event-time order (the fill). The consumer keeps one
// value per bucket key, the higher watermark winning (DynaCharting's merge,
// ENC-1784). Live must equal the fill, key for key.
//
// A builtin is only computed while something subscribes to it (ENC-792/M10),
// so each run also subscribes a plain Listener on the builtin, as a chart
// that shows the builtin's own series would.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Metrics.hpp"
#include "krn/FunctionMap.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <atomic>
#include <stdexcept>
#include <cmath>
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

struct Tick {
  std::int64_t ms;
  double       px;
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

struct Run {
  std::map<std::int64_t, Merged> bars;     // per bucket key, the newest view
  std::vector<double>            pushed;   // the plain builtin Listener's values
};

// `bars`: a BucketTime clocked by `px` whose child reads `key` from the store.
// `pushKey`: the builtin the plain Listener subscribes to (enables the compute).
Run run(const std::string& key, const std::string& pushKey,
        const std::vector<Tick>& ticks, util::Config cfg = {},
        std::int64_t latenessMs = 60'000) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Run out;
  auto barResponder = std::make_shared<nodes::Responder>(
      [&out](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        auto it = out.bars.find(sv.bucketStartMs);
        if (it == out.bars.end() || sv.watermarkNs > it->second.watermarkNs)
          out.bars[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  auto pushResponder = std::make_shared<nodes::Responder>(
      [&out](const server::RequestKey&, const StreamValue& sv) {
        if (const double* d = std::get_if<double>(&sv.value)) out.pushed.push_back(*d);
      },
      server::RequestKey{2});

  const std::string barsJson =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"BucketTime","ms":60000,"latenessMs":)" +
      std::to_string(latenessMs) +
      R"(,"child":{"type":"AtomicAccessor","streamKey":"BTC","field":")" + key +
      R"("}}})";
  const std::string pushJson =
      R"({"key":2,"streamKey":"BTC","field":")" + pushKey + R"("})";
  rapidjson::Document b, p;
  b.Parse(barsJson.c_str());
  p.Parse(pushJson.c_str());
  EXPECT_FALSE(b.HasParseError()) << barsJson;
  EXPECT_FALSE(p.HasParseError()) << pushJson;
  auto bars = tree::buildForRequest(b, deps, barResponder);
  auto push = tree::buildForRequest(p, deps, pushResponder);

  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto* c : {&bars, &push}) {
    for (auto& n : c->keepAlive) if (n) n->shutdown();
    if (c->head) c->head->shutdown();
  }
  return out;
}

void expectLiveEqualsFill(const Run& live, const Run& fill) {
  ASSERT_EQ(live.bars.size(), fill.bars.size());
  for (const auto& [bucket, m] : fill.bars) {
    auto it = live.bars.find(bucket);
    ASSERT_NE(it, live.bars.end()) << "bucket " << bucket;
    EXPECT_DOUBLE_EQ(it->second.value, m.value)
        << "live and fill disagree on bucket +" << (bucket - kT0Ms) << "ms";
  }
}

} // namespace

// THE ACCEPTANCE CASE. Minute 0: px 10 @0s, 20 @30s. Minute 1 opens @60s
// (30). A straggler @10s (100) lands in the closed minute 0, then 40 @65s and
// 120s closes minute 1. The fill: minute 0 as of 30s is mean(10,100,20), and
// minute 1 as of 65s is mean of all five. Before ENC-1842 the straggler's
// mean was written untimed: minute 0 never learned of it (live 15).
TEST(AsOfBuiltin, AStragglersMeanReachesItsOwnBarAsTheFillHasIt) {
  const std::vector<Tick> live = {
    {0, 10}, {30'000, 20},
    {60'000, 30},
    {10'000, 100},                            // straggler: minute 0 has closed
    {65'000, 40},
    {120'000, 50}};
  const auto l = run("mean", "mean", live);
  const auto f = run("mean", "mean", inEventTimeOrder(live));
  ASSERT_EQ(f.bars.size(), 2u);
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms).value, (10.0 + 100.0 + 20.0) / 3.0);
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms + kMinMs).value, 200.0 / 5.0);
  EXPECT_DOUBLE_EQ(l.bars.at(kT0Ms).value, (10.0 + 100.0 + 20.0) / 3.0)
      << "minute 0 never saw its own straggler's mean";
  expectLiveEqualsFill(l, f);
}

// The mirror: a re-fired closed bar must not read a mean that includes ticks
// from after it. Minute 0's last tick (55s) arrives after minute 1's 62s tick.
// Minute 0 re-fires as of 55s: mean(10,20,15), never one including 30 or 70.
TEST(AsOfBuiltin, AReFiredBarDoesNotReadANewerMean) {
  const std::vector<Tick> live = {
    {0, 10}, {30'000, 20},
    {60'000, 30}, {62'000, 70},
    {55'000, 15},                             // straggler: minute 0's latest
    {120'000, 50}};
  const auto l = run("mean", "mean", live);
  const auto f = run("mean", "mean", inEventTimeOrder(live));
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms).value, 15.0);
  EXPECT_DOUBLE_EQ(l.bars.at(kT0Ms).value, 15.0)
      << "the re-fired minute 0 read a mean over minute 1's ticks (look-ahead)";
  expectLiveEqualsFill(l, f);
}

// A straggler changes the builtin for EVERY later bar (a running mean carries
// it forward), so every kept closed bar after it re-fires, not only the next
// version's range a raw field would bound it to.
TEST(AsOfBuiltin, AStragglerChangesEveryLaterBarWithinTheLateness) {
  const std::vector<Tick> live = {
    {0, 10}, {30'000, 20},
    {70'000, 30}, {125'000, 40}, {185'000, 50},
    {20'000, 1000},                           // minute 0, three minutes late
    {245'000, 60}};
  const auto l = run("mean", "mean", live, {}, /*latenessMs=*/240'000);
  const auto f = run("mean", "mean", inEventTimeOrder(live), {}, 240'000);
  ASSERT_EQ(f.bars.size(), 4u);
  expectLiveEqualsFill(l, f);
}

// History is kept in EVENT-TIME order, so an order-sensitive builtin is the
// fill's too. `last` as of minute 1 is the newest by event time (40 @65s),
// and the plain Listener's pushed `last` after the straggler is 30 (the
// 60s tick), not the straggler's arrival-latest 100.
TEST(AsOfBuiltin, HistoryIsInEventTimeOrderForAnOrderSensitiveBuiltin) {
  const std::vector<Tick> live = {
    {0, 10}, {30'000, 20},
    {60'000, 30},
    {10'000, 100},
    {65'000, 40},
    {120'000, 50}};
  const auto l = run("last", "last", live);
  const auto f = run("last", "last", inEventTimeOrder(live));
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms).value, 20.0);
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms + kMinMs).value, 40.0);
  expectLiveEqualsFill(l, f);
  ASSERT_EQ(l.pushed.size(), 6u);
  EXPECT_DOUBLE_EQ(l.pushed[3], 30.0) << "the history was arrival-ordered";
}

// A BOUNDED history (taHistoryMax) is still the fill's: a version as of a time
// inside the lateness is computed over the last N ticks AT OR BEFORE that
// time, so the history keeps N ticks behind the lateness span, not just the
// last N overall.
TEST(AsOfBuiltin, ABoundedHistoryKeepsWhatTheLatenessNeeds) {
  util::Config cfg;
  cfg.taHistoryMax = 3;
  std::vector<Tick> live;
  for (int i = 0; i < 12; ++i) live.push_back({i * 5'000, 10.0 + i});   // minute 0
  for (int i = 0; i < 12; ++i) live.push_back({60'000 + i * 5'000, 50.0 + i});
  // Minute 0's straggler arrives 12 ticks late: a history of the last 3
  // entries overall no longer reaches minute 0's window (50s, 52s, 55s).
  live.push_back({52'000, 999});
  live.push_back({120'000, 1});
  const auto l = run("mean", "mean", live, cfg, /*latenessMs=*/120'000);
  const auto f = run("mean", "mean", inEventTimeOrder(live), cfg, 120'000);
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms).value, (20.0 + 999.0 + 21.0) / 3.0);
  expectLiveEqualsFill(l, f);
}

// With `atomicKeyNamespaceByField` the builtin lives at `<field>.<fn>`, and the
// same rule holds there.
TEST(AsOfBuiltin, TheNamespacedKeyIsAsOfToo) {
  util::Config cfg;
  cfg.atomicKeyNamespaceByField = true;
  const std::vector<Tick> live = {
    {0, 10}, {30'000, 20},
    {60'000, 30},
    {10'000, 100},
    {65'000, 40},
    {120'000, 50}};
  const auto l = run("px.mean", "px.mean", live, cfg);
  const auto f = run("px.mean", "px.mean", inEventTimeOrder(live), cfg);
  EXPECT_DOUBLE_EQ(f.bars.at(kT0Ms).value, (10.0 + 100.0 + 20.0) / 3.0);
  expectLiveEqualsFill(l, f);
}

// In event-time order nothing changes: the pushed builtin values are exactly
// the arrival-order computation's, one per tick.
TEST(AsOfBuiltin, InOrderTicksPushWhatTheyAlwaysPushed) {
  std::vector<Tick> ticks;
  for (int i = 0; i < 20; ++i) ticks.push_back({i * 7'000, double(i * i % 11)});
  const auto r = run("mean", "mean", ticks);
  ASSERT_EQ(r.pushed.size(), ticks.size());
  double sum = 0;
  for (std::size_t i = 0; i < ticks.size(); ++i) {
    sum += ticks[i].px;
    EXPECT_DOUBLE_EQ(r.pushed[i], sum / double(i + 1));
  }
}

// The store side: a derived write replaces the versions at its times (no
// duplicate version per recompute) and reports that everything after a
// changed time changed.
TEST(AsOfBuiltin, ADerivedWriteReplacesItsVersionsAndChangesEverythingAfter) {
  AtomicStore store;
  store.declareLookback("BTC", "mean", 1'000 * kMsNs);
  store.setDerivedAt("BTC", "mean", {{100 * kMsNs, 1.0}});
  store.setDerivedAt("BTC", "mean", {{200 * kMsNs, 2.0}});
  store.setDerivedAt("BTC", "mean", {{150 * kMsNs, 5.0}, {200 * kMsNs, 3.0}});
  EXPECT_EQ(store.versionCount("BTC", "mean"), 3u);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "mean", 120 * kMsNs)), 1.0);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "mean", 170 * kMsNs)), 5.0);
  EXPECT_EQ(std::get<double>(*store.getAsOf("BTC", "mean", 250 * kMsNs)), 3.0);
  EXPECT_EQ(std::get<double>(*store.get("BTC", "mean")), 3.0);
  EXPECT_EQ(store.asOfChangedUntil("BTC", "mean", 150 * kMsNs),
            std::numeric_limits<std::int64_t>::max());
  EXPECT_EQ(store.asOfChangedUntil("BTC", "mean", 160 * kMsNs), 160 * kMsNs)
      << "nothing was written at 160ms";
}

// Review finding 2: the CLOCK field sorts before the builtin's source field.
// Each tick carries `px` (the clock) and `vol`; the bar reads `vol.mean`. The
// Dispatcher delivers fields in name order, so before the two-pass ingest the
// clock saw the straggler before `vol`'s versions for it were written, and
// minute 0 never re-fired.
TEST(AsOfBuiltin, AClockOnAnEarlierFieldSeesThisTicksBuiltins) {
  struct VTick { std::int64_t ms; double vol; bool clock = true; };
  auto runTwo = [](const std::vector<VTick>& ticks) {
    util::Config cfg;
    cfg.atomicKeyNamespaceByField = true;
    AtomicStore store;
    Dispatcher disp(nullptr, &store, cfg);
    tree::Deps deps;
    deps.store = &store;
    deps.dispatcher = &disp;
    std::map<std::int64_t, Merged> bars;
    auto sink = [](auto* out) {
      return std::make_shared<nodes::Responder>(
          [out](const server::RequestKey&, const StreamValue& sv) {
            if (!out) return;
            const double* d = std::get_if<double>(&sv.value);
            auto it = out->find(sv.bucketStartMs);
            if (it == out->end() || sv.watermarkNs > it->second.watermarkNs)
              (*out)[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
          },
          server::RequestKey{1});
    };
    std::vector<tree::BuiltChain> chains;
    for (const char* json : {
             R"({"key":1,"streamKey":"BTC","field":"px",
                 "node":{"type":"BucketTime","ms":60000,"latenessMs":60000,
                         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol.mean"}}})",
             R"({"key":2,"streamKey":"BTC","field":"vol"})",
             R"({"key":3,"streamKey":"BTC","field":"vol.mean"})"}) {
      rapidjson::Document d;
      d.Parse(json);
      chains.push_back(tree::buildForRequest(
          d, deps, sink(chains.empty() ? &bars : nullptr)));
    }
    for (const VTick& t : ticks) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      if (t.clock) payload->AddMember("px", 1.0, payload->GetAllocator());
      payload->AddMember("vol", t.vol, payload->GetAllocator());
      Event ev;
      ev.symbol = "BTC";
      ev.payload = payload;
      ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
      disp.onTick(ev);
    }
    for (auto& c : chains) {
      for (auto& n : c.keepAlive) if (n) n->shutdown();
      if (c.head) c.head->shutdown();
    }
    return bars;
  };
  std::vector<VTick> live = {{0, 10}, {30'000, 20}, {60'000, 30},
                             {10'000, 100}, {65'000, 40}, {120'000, 50}};
  std::vector<VTick> fill = live;
  std::stable_sort(fill.begin(), fill.end(),
                   [](const VTick& a, const VTick& b) { return a.ms < b.ms; });
  const auto l = runTwo(live);
  const auto f = runTwo(fill);
  ASSERT_TRUE(f.count(kT0Ms));
  EXPECT_DOUBLE_EQ(f.at(kT0Ms).value, (10.0 + 100.0 + 20.0) / 3.0)
      << "the fill's own bar read the previous tick's vol.mean";
  ASSERT_EQ(l.size(), f.size());
  for (const auto& [k, m] : f) EXPECT_DOUBLE_EQ(l.at(k).value, m.value) << k;

  // The same straggler WITHOUT the clock's field (ENC-1869's shape): the
  // builtin's versions are written, the store's watcher re-samples minute 0,
  // and the corrected bar rides the clock's next value.
  std::vector<VTick> quiet = {{0, 10}, {30'000, 20}, {60'000, 30},
                              {10'000, 100, false}, {65'000, 40}, {120'000, 50}};
  std::vector<VTick> quietFill = quiet;
  std::stable_sort(quietFill.begin(), quietFill.end(),
                   [](const VTick& a, const VTick& b) { return a.ms < b.ms; });
  const auto lq = runTwo(quiet);
  const auto fq = runTwo(quietFill);
  ASSERT_EQ(lq.size(), fq.size());
  for (const auto& [k, m] : fq) EXPECT_DOUBLE_EQ(lq.at(k).value, m.value) << k;
}

// Review finding 1: with a lookback declared, an untimed stream (every tick
// joins the newest time) and a stream that repeats one event time stay at
// taHistoryMax entries.
TEST(AsOfBuiltin, AHistoryNeverHoldsMoreThanTheCapAtOneTime) {
  for (const bool timed : {false, true}) {
    util::Config cfg;
    cfg.taHistoryMax = 5;
    AtomicStore store;
    Dispatcher disp(nullptr, &store, cfg);
    tree::Deps deps;
    deps.store = &store;
    deps.dispatcher = &disp;
    std::vector<double> pushed;
    std::vector<tree::BuiltChain> chains;
    for (const char* json : {
             R"({"key":1,"streamKey":"BTC","field":"px",
                 "node":{"type":"BucketTime","ms":60000,
                         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"mean"}}})",
             R"({"key":2,"streamKey":"BTC","field":"mean"})"}) {
      rapidjson::Document d;
      d.Parse(json);
      chains.push_back(tree::buildForRequest(
          d, deps, std::make_shared<nodes::Responder>(
                       [&pushed](const server::RequestKey& k, const StreamValue& sv) {
                         if (std::get_if<int>(&k) && std::get<int>(k) == 2)
                           if (auto v = std::get_if<double>(&sv.value)) pushed.push_back(*v);
                       },
                       server::RequestKey{chains.empty() ? 1 : 2})));
    }
    ASSERT_GE(store.lookbackNs("BTC", "mean"), 0);
    for (int i = 0; i < 1000; ++i) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      payload->AddMember("px", double(i), payload->GetAllocator());
      Event ev;
      ev.symbol = "BTC";
      ev.payload = payload;
      ev.eventTimeNs = timed ? kT0Ms * kMsNs : 0;
      disp.onTick(ev);
    }
    EXPECT_EQ(disp.historyLength("BTC", "px"), 5u) << (timed ? "one time" : "untimed");
    ASSERT_FALSE(pushed.empty());
    EXPECT_DOUBLE_EQ(pushed.back(), (995.0 + 996 + 997 + 998 + 999) / 5.0);
    for (auto& c : chains) {
      for (auto& n : c.keepAlive) if (n) n->shutdown();
      if (c.head) c.head->shutdown();
    }
  }
}

// ── Round-2 review: a general harness (any fields per tick, any tree) ───────
namespace {
using FTick = std::pair<std::int64_t, std::map<std::string, double>>;

std::map<std::int64_t, Merged> runTree(const std::string& barsJson,
                                       const std::vector<std::string>& pushKeys,
                                       const std::vector<FTick>& ticks,
                                       const util::Config& cfg) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  std::map<std::int64_t, Merged> bars;
  std::vector<tree::BuiltChain> chains;
  auto build = [&](const std::string& json, std::map<std::int64_t, Merged>* out) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    chains.push_back(tree::buildForRequest(
        d, deps, std::make_shared<nodes::Responder>(
                     [out](const server::RequestKey&, const StreamValue& sv) {
                       if (!out) return;
                       const double* v = std::get_if<double>(&sv.value);
                       auto it = out->find(sv.bucketStartMs);
                       if (it == out->end() || sv.watermarkNs > it->second.watermarkNs)
                         (*out)[sv.bucketStartMs] = Merged{sv.watermarkNs, v ? *v : -1.0};
                     },
                     server::RequestKey{static_cast<int>(chains.size() + 1)})));
  };
  build(barsJson, &bars);
  for (const auto& k : pushKeys)
    build(R"({"key":9,"streamKey":"BTC","field":")" + k + R"("})", nullptr);
  for (const auto& [ms, f] : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : f) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      rapidjson::Value val(v);
      payload->AddMember(k, val, payload->GetAllocator());
    }
    Event ev;
    ev.symbol = "BTC";
    ev.payload = payload;
    ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  return bars;
}

std::vector<FTick> sortedByTime(std::vector<FTick> t) {
  std::stable_sort(t.begin(), t.end(),
                   [](const FTick& a, const FTick& b) { return a.first < b.first; });
  return t;
}

double lateDropped() {
  const auto c = util::MetricRegistry::instance().snapshotCounters();
  auto it = c.find("window.late_dropped");
  return it == c.end() ? 0.0 : it->second;
}
} // namespace

// Review 2, finding 1: ENC-1872 counts a dropped value ONCE per path. A tick
// tells the store's watchers once, after every raw and builtin key it changed
// is written — not once per builtin key the tree reads.
TEST(AsOfBuiltin, ALateWriteIsCountedOnceHoweverManyBuiltinsItChanged) {
  util::Config cfg;
  cfg.atomicKeyNamespaceByField = true;
  const std::string bars =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"BucketTime","ms":60000,
                  "child":{"type":"Tee","outputs":[
                    {"type":"AtomicAccessor","streamKey":"BTC","field":"vol"},
                    {"type":"AtomicAccessor","streamKey":"BTC","field":"vol.mean"},
                    {"type":"AtomicAccessor","streamKey":"BTC","field":"vol.sum"}]}}})";
  const std::vector<FTick> ticks = {
    {0, {{"px", 10}, {"vol", 1}}}, {60'000, {{"px", 11}, {"vol", 2}}},
    {120'000, {{"px", 12}}}, {150'000, {{"px", 13}}},     // minute 0 is gone
    {30'000, {{"vol", 5}}},                               // vol-only, too late
    {180'000, {{"px", 14}}}};
  const double before = lateDropped();
  runTree(bars, {"vol", "vol.mean", "vol.sum"}, ticks, cfg);
  EXPECT_EQ(lateDropped() - before, 1.0)
      << "one late value was counted once per key it changed";
}

// Review 2, finding 2: a builtin that throws on some windows. The fill writes
// no version where it throws (the one before stays in force); live must too,
// and a straggler's earlier versions are recomputed even when the CURRENT
// window throws.
TEST(AsOfBuiltin, ABuiltinThatThrowsOnSomeWindowsMatchesTheFill) {
  static std::atomic<int> n{0};
  const std::string fn = "enc1842_throws13_" + std::to_string(n++);   // per invocation (ENC-1102)
  FunctionMap::instance().registerFunction(fn, [](const std::vector<double>& w) {
    double s = 0;
    for (double x : w) {
      if (x == 13) throw std::runtime_error("13");
      s += x;
    }
    return s;
  });
  util::Config cfg;
  cfg.atomicKeyNamespaceByField = true;
  cfg.taHistoryMax = 2;
  const std::string key = "vol." + fn;
  const std::string bars =
      R"({"key":1,"streamKey":"BTC","field":"px",
          "node":{"type":"BucketTime","ms":60000,"latenessMs":240000,
                  "child":{"type":"AtomicAccessor","streamKey":"BTC","field":")" + key +
      R"("}}})";
  const std::vector<FTick> ticks = {
    {0, {{"px", 1}, {"vol", 1}}}, {30'000, {{"px", 1}, {"vol", 2}}},
    {60'000, {{"px", 1}, {"vol", 3}}}, {70'000, {{"px", 1}, {"vol", 4}}},
    {65'000, {{"vol", 13}}},                    // windows holding it throw
    {130'000, {{"px", 1}, {"vol", 6}}}, {200'000, {{"px", 1}}}};
  const auto l = runTree(bars, {"vol", key}, ticks, cfg);
  const auto f = runTree(bars, {"vol", key}, sortedByTime(ticks), cfg);
  ASSERT_EQ(l.size(), f.size());
  for (const auto& [k, m] : f) {
    ASSERT_TRUE(l.count(k)) << k;
    EXPECT_DOUBLE_EQ(l.at(k).value, m.value) << "bucket +" << (k - kT0Ms) << "ms";
  }
}

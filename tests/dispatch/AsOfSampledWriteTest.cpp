// ENC-1869 (chart-fill SPEC D-g, history = live; D-f, no wall clock).
//
// A LATE WRITE TO A FIELD A BAR SAMPLES, ON A TICK THAT DOES NOT DRIVE THE
// CLOCK. After ENC-1841 a bar reads each field as of its own last event time,
// and a straggler that reaches the clock re-fires the bars it changes. One
// that carries the sampled field but not the clock's field — a quote-only tick
// under a trade clock, the normal market shape, or another symbol's key under
// a cross-symbol read — was written into the store's versions and reached no
// clock, so neither the closed bars it changes nor the open bar's pending
// sample were re-taken.
//
// The store now tells the BucketTime that declared the key (`AsOfWatcher`).
// The bars are re-sampled at once and the closed ones are delivered with the
// clock's NEXT value (manager ruling A, 2026-12-01): data-driven, through the
// clock's own delivery path.
//
// Each case runs the same ticks as live delivers them and in event-time order
// (an L1 fill), merging per bucket key with the higher watermark winning
// (DynaCharting, ENC-1784). Live must equal the fill.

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
  std::string                                   symbol;
  std::int64_t                                  ms;
  std::vector<std::pair<std::string, double>>   fields;
};

// Stable: ticks at one event time keep their given order, in live and fill.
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
  std::map<std::int64_t, Merged> merged;   // per bucket key, higher watermark wins
  std::size_t                    sends{0};
};

Result run(const char* json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Result r;
  auto responder = std::make_shared<nodes::Responder>(
      [&r](const server::RequestKey&, const StreamValue& sv) {
        ++r.sends;
        const double* d = std::get_if<double>(&sv.value);
        auto it = r.merged.find(sv.bucketStartMs);
        if (it == r.merged.end() || sv.watermarkNs > it->second.watermarkNs)
          r.merged[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain = tree::buildForRequest(d, deps, responder);
  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : t.fields) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      rapidjson::Value val(v);
      payload->AddMember(k, val, payload->GetAllocator());
    }
    Event ev;
    ev.symbol      = t.symbol;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return r;
}

// Clocked by BTC `px`; each one-minute bar samples BTC `vol`.
constexpr const char* kVolBars = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"vol"}}
})";

// Clocked by BTC `px`; each bar samples ETH `vol` (a cross-symbol read).
constexpr const char* kEthVolBars = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"AtomicAccessor","streamKey":"ETH","field":"vol"}}
})";

void expectLiveEqualsFill(const Result& live, const Result& fill) {
  ASSERT_EQ(live.merged.size(), fill.merged.size());
  for (const auto& [bucket, m] : fill.merged) {
    auto it = live.merged.find(bucket);
    ASSERT_NE(it, live.merged.end()) << "bucket " << bucket;
    EXPECT_EQ(it->second.value, m.value)
        << "live and fill disagree on bucket +" << (bucket - kT0Ms) << "ms";
  }
}

Tick bt(std::int64_t ms, std::vector<std::pair<std::string, double>> f) {
  return Tick{"BTC", ms, std::move(f)};
}
Tick eth(std::int64_t ms, double vol) { return Tick{"ETH", ms, {{"vol", vol}}}; }

} // namespace

// THE TICKET'S EXAMPLE. Clock on px, sampling vol. A vol-only straggler @50s
// arrives after minute 1 opened. In event-time order it precedes minute 0's
// last event (55s) and minute 1's (60s), so both bars read vol 5 in the fill.
// Before ENC-1869 only the px Listener heard of a tick, so live kept 2 and 2.
TEST(AsOfSampledWrite, AVolOnlyStragglerRefiresTheBarsItChanges) {
  const std::vector<Tick> live = {
    bt(0,       {{"px", 10}, {"vol", 1}}),
    bt(30'000,  {{"px", 11}, {"vol", 2}}),
    bt(55'000,  {{"px", 12}}),
    bt(60'000,  {{"px", 13}}),
    bt(50'000,  {{"vol", 5}}),                 // straggler: no px
    bt(120'000, {{"px", 14}})};                // the clock's next value
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  ASSERT_EQ(f.merged.size(), 2u);
  EXPECT_EQ(f.merged.at(kT0Ms).value, 5.0);
  EXPECT_EQ(f.merged.at(kT0Ms + kMinMs).value, 5.0);
  EXPECT_EQ(l.merged.at(kT0Ms).value, 5.0) << "the closed bar was not re-fired";
  EXPECT_EQ(l.merged.at(kT0Ms + kMinMs).value, 5.0)
      << "the open bar's pending sample was not re-taken";
  expectLiveEqualsFill(l, f);
}

// The same with the sampled key on another symbol: a BTC clock reading ETH.
TEST(AsOfSampledWrite, ACrossSymbolStragglerRefiresTheBarsItChanges) {
  const std::vector<Tick> live = {
    eth(0, 1),      bt(0,      {{"px", 10}}),
    eth(30'000, 2), bt(30'000, {{"px", 11}}),
    bt(55'000, {{"px", 12}}),
    bt(60'000, {{"px", 13}}),
    eth(50'000, 5),                            // straggler on ETH
    bt(120'000, {{"px", 14}})};
  const auto l = run(kEthVolBars, live);
  const auto f = run(kEthVolBars, inEventTimeOrder(live));
  ASSERT_EQ(f.merged.size(), 2u);
  EXPECT_EQ(f.merged.at(kT0Ms).value, 5.0);
  EXPECT_EQ(f.merged.at(kT0Ms + kMinMs).value, 5.0);
  expectLiveEqualsFill(l, f);
}

// THE DOCUMENTED CONSEQUENCE OF RULING A. The corrected closed bar rides the
// clock's next value: with no later px, minute 0 keeps its first view. The
// open bar's sample is re-taken at once, so it is right whenever it closes.
TEST(AsOfSampledWrite, ACorrectionWaitsForTheClocksNextValue) {
  const std::vector<Tick> noLaterClock = {
    bt(0,       {{"px", 10}, {"vol", 1}}),
    bt(30'000,  {{"px", 11}, {"vol", 2}}),
    bt(55'000,  {{"px", 12}}),
    bt(60'000,  {{"px", 13}}),
    bt(50'000,  {{"vol", 5}})};
  const auto quiet = run(kVolBars, noLaterClock);
  EXPECT_EQ(quiet.sends, 1u);
  EXPECT_EQ(quiet.merged.at(kT0Ms).value, 2.0);

  auto withClock = noLaterClock;
  withClock.push_back(bt(61'000, {{"px", 15}}));    // same bucket: closes nothing
  const auto r = run(kVolBars, withClock);
  EXPECT_EQ(r.sends, 2u) << "the re-fire rides any clock value, not only a closing one";
  EXPECT_EQ(r.merged.at(kT0Ms).value, 5.0);
}

// The in-order common case queues nothing: a sampled write newer than every
// bar's last event changes no bar. Live sends exactly what the fill sends.
TEST(AsOfSampledWrite, AnInOrderSampledWriteRefiresNothing) {
  const std::vector<Tick> ticks = {
    bt(0,       {{"px", 10}, {"vol", 1}}),
    bt(20'000,  {{"vol", 3}}),
    bt(30'000,  {{"px", 11}}),
    bt(40'000,  {{"vol", 4}}),
    bt(60'000,  {{"px", 12}}),
    bt(120'000, {{"px", 13}})};
  const auto r = run(kVolBars, ticks);
  EXPECT_EQ(r.sends, 2u);
  EXPECT_EQ(r.merged.at(kT0Ms).value, 3.0);          // as of 30s
  EXPECT_EQ(r.merged.at(kT0Ms + kMinMs).value, 4.0);
}

// A straggler that carries BOTH the clock's field and the sampled one reaches
// the bar twice — through the store's watcher and as a late clock value. The
// bar is re-fired once: minute 0 at 60s, its re-fire, minute 1 at 120s.
TEST(AsOfSampledWrite, AStragglerOnBothFieldsRefiresEachBarOnce) {
  const std::vector<Tick> live = {
    bt(0,       {{"px", 10}, {"vol", 1}}),
    bt(55'000,  {{"px", 12}}),
    bt(60'000,  {{"px", 13}}),
    bt(50'000,  {{"px", 9}, {"vol", 5}}),
    bt(120'000, {{"px", 14}})};
  const auto l = run(kVolBars, live);
  const auto f = run(kVolBars, inEventTimeOrder(live));
  expectLiveEqualsFill(l, f);
  EXPECT_EQ(l.sends, 3u);
}

// ── ENC-1872: a sampled write older than every kept bar is counted ──────────
//
// The default lateness is one period. After px @150s the cutoff is 90s, so
// minute 0 is no longer kept. A write @30s can never correct minute 0 live: it
// is the same drop as a clock value past the bound, and is counted in
// `window.late_dropped`, once per value. Before ENC-1872 the clock path
// counted and the sampled-write path did not.

namespace {
double lateDroppedMetric() {
  const auto c = util::MetricRegistry::instance().snapshotCounters();
  auto it = c.find("window.late_dropped");
  return it == c.end() ? 0.0 : it->second;
}
double lateDropsIn(const char* json, const std::vector<Tick>& ticks) {
  const double before = lateDroppedMetric();
  run(json, ticks);
  return lateDroppedMetric() - before;
}
std::vector<Tick> pastMinuteZero(std::vector<Tick> stragglers) {
  std::vector<Tick> t = {
    bt(0,       {{"px", 10}, {"vol", 1}}),
    bt(60'000,  {{"px", 11}, {"vol", 2}}),
    bt(120'000, {{"px", 12}}),
    bt(150'000, {{"px", 13}})};                 // cutoff 90s: minute 0 is gone
  for (auto& s : stragglers) t.push_back(std::move(s));
  t.push_back(bt(180'000, {{"px", 14}}));
  return t;
}
} // namespace

TEST(AsOfSampledWrite, AVolOnlyWriteOlderThanEveryKeptBarIsCounted) {
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(30'000, {{"vol", 5}})})), 1.0)
      << "a sampled write that cannot reach its own bar was dropped silently";
}

TEST(AsOfSampledWrite, ACrossSymbolWriteOlderThanEveryKeptBarIsCounted) {
  std::vector<Tick> ticks = {eth(0, 1)};
  for (auto& t : pastMinuteZero({eth(30'000, 5)})) ticks.push_back(std::move(t));
  EXPECT_EQ(lateDropsIn(kEthVolBars, ticks), 1.0);
}

// Each path counts its own drop: a straggler that reaches the node both ways
// (the store's watcher, then the late clock value) counts on each. A px-only
// straggler reaches only the clock path, as before ENC-1872.
TEST(AsOfSampledWrite, AStragglerOnBothFieldsIsCountedOnEachPath) {
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(30'000, {{"px", 9}, {"vol", 5}})})),
            2.0);
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(30'000, {{"px", 9}})})), 1.0);
}

// The write path's rule is by bucket: a write into the oldest kept bar but
// older than the clock path's cutoff (90s) still corrects that bar, so it is
// no drop; the px at the same time is past the cutoff and is.
TEST(AsOfSampledWrite, AWriteInTheOldestKeptBarBeforeTheCutoffIsNotCounted) {
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(70'000, {{"vol", 5}})})), 0.0);
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(70'000, {{"px", 9}})})), 1.0);
}

// A write in a bar still kept corrects that bar and is not a drop.
TEST(AsOfSampledWrite, AWriteInAKeptBarIsNotCounted) {
  EXPECT_EQ(lateDropsIn(kVolBars, pastMinuteZero({bt(100'000, {{"vol", 5}})})), 0.0);
}

// ── the store's watch contract ───────────────────────────────────────────────

namespace {
struct CountingWatcher final : AsOfWatcher {
  std::vector<std::int64_t> seen;
  void onVersionWritten(std::int64_t t) override { seen.push_back(t); }
};
} // namespace

TEST(AsOfSampledWrite, StoreReportsTimedWritesOncePerBatchAndWatcher) {
  AtomicStore store;
  auto w = std::make_shared<CountingWatcher>();
  store.declareLookback("BTC", "a", 1'000);
  store.declareLookback("BTC", "b", 1'000);
  store.watchVersions("BTC", "a", w);
  store.watchVersions("BTC", "b", w);
  store.watchVersions("BTC", "a", w);          // a repeat is a no-op

  store.setBatchAt("BTC", {{"a", 1.0}, {"b", 2.0}, {"c", 3.0}}, 7);
  store.setAt("BTC", "c", 4.0, 8);             // unwatched key
  store.set("BTC", "a", 5.0);                  // untimed: not reported
  store.setAt("ETH", "a", 6.0, 9);             // another symbol's key
  store.setAt("BTC", "b", 7.0, 10);
  EXPECT_EQ(w->seen, (std::vector<std::int64_t>{7, 10}));

  w.reset();                                    // a dead watcher is dropped
  store.setAt("BTC", "a", 8.0, 11);
  SUCCEED();
}

// REVIEW PROBE (ENC-1871 adversarial review) — not for commit.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {
constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;

struct Tick {
  std::string symbol;
  std::int64_t ms;                 // event time offset (ms); may be negative
  std::vector<std::pair<std::string, double>> fields;
  bool untimed{false};
};
struct Emit { std::int64_t bucket; std::int64_t evNs; double v; };
struct Res {
  std::vector<Emit> emits;
  std::map<std::int64_t, std::pair<std::int64_t, double>> merged;
  std::uint64_t unknown{0}, capDrops{0}, latePruned{0};
};

Res runJson(const std::vector<std::string>& jsons, const std::vector<Tick>& ticks,
            std::int64_t t0Ms = kT0Ms, std::size_t maxVersions = 0,
            const std::vector<std::pair<std::size_t, std::size_t>>& killAt = {}) {
  AtomicStore store;
  if (maxVersions) store.setMaxAsOfVersions(maxVersions);
  Dispatcher disp(nullptr, &store);
  tree::Deps deps; deps.store = &store; deps.dispatcher = &disp;
  Res r;
  auto resp = std::make_shared<nodes::Responder>(
      [&r](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        r.emits.push_back({sv.bucketStartMs, sv.eventTimeNs, d ? *d : -1.0});
        auto it = r.merged.find(sv.bucketStartMs);
        if (it == r.merged.end() || sv.watermarkNs >= it->second.first)
          r.merged[sv.bucketStartMs] = {sv.watermarkNs, d ? *d : -1.0};
      }, server::RequestKey{1});
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{2});
  std::vector<tree::BuiltChain> chains;
  for (std::size_t i = 0; i < jsons.size(); ++i) {
    rapidjson::Document d; d.Parse(jsons[i].c_str());
    EXPECT_FALSE(d.HasParseError()) << jsons[i];
    chains.push_back(tree::buildForRequest(d, deps, i == 0 ? resp : sink));
  }
  auto kill = [&](std::size_t c) {
    for (auto& n : chains[c].keepAlive) if (n) n->shutdown();
    if (chains[c].head) chains[c].head->shutdown();
  };
  for (std::size_t i = 0; i < ticks.size(); ++i) {
    for (auto& [at, c] : killAt) if (at == i) kill(c);
    const Tick& t = ticks[i];
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [name, v] : t.fields) {
      rapidjson::Value k(name.c_str(), payload->GetAllocator());
      payload->AddMember(k, rapidjson::Value(v), payload->GetAllocator());
    }
    Event ev; ev.symbol = t.symbol; ev.payload = payload;
    ev.eventTimeNs = t.untimed ? 0 : (t0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  r.unknown = store.asOfUnknownReads();
  r.capDrops = store.asOfVersionsDropped();
  r.latePruned = store.asOfLateWritesPruned();
  for (std::size_t c = 0; c < chains.size(); ++c) kill(c);
  return r;
}

std::string bucketJson(const std::string& type, const std::string& readSym,
                       const std::string& readField, std::int64_t latenessMs = -1,
                       int key = 1) {
  std::string late = latenessMs >= 0 ? (",\"latenessMs\":" + std::to_string(latenessMs)) : "";
  return R"({"key":)" + std::to_string(key) + R"(,"streamKey":"BTC","field":"px",
      "node":{"type":")" + type + R"(","ms":60000)" + late + R"(,
              "child":{"type":"AtomicAccessor","streamKey":")" + readSym +
         R"(","field":")" + readField + R"("}}})";
}

// The look-ahead invariant: every emitted value is a write whose event time
// (value == event ms) is at or before the clock time it was sampled as of.
int countLookAhead(const Res& r, std::int64_t t0Ms, std::string* first = nullptr) {
  int n = 0;
  for (const auto& e : r.emits) {
    if (e.v < -0.5) continue;
    const std::int64_t valNs = (t0Ms + static_cast<std::int64_t>(e.v)) * kMsNs;
    if (valNs > e.evNs) {
      if (n == 0 && first)
        *first = "bucket " + std::to_string(e.bucket - t0Ms) + " asOf " +
                 std::to_string(e.evNs / kMsNs - t0Ms) + "ms read value@" +
                 std::to_string(static_cast<std::int64_t>(e.v)) + "ms";
      ++n;
    }
  }
  return n;
}
} // namespace

// P1: Interval over a cross-symbol field that runs ahead of its clock.
TEST(ReviewProbe, IntervalCrossSymbolRunsAhead) {
  std::vector<Tick> live = {{"BTC", 0, {{"px", 1}}}};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back({"BTC", 50'000, {{"px", 1}}});
  live.push_back({"BTC", 130'000, {{"px", 1}}});
  auto r = runJson({bucketJson("Interval", "ETH", "vol")}, live);
  std::string first;
  int la = countLookAhead(r, kT0Ms, &first);
  for (auto& e : r.emits) printf("Interval emit asOf=%lld v=%g\n",
      (long long)(e.evNs / kMsNs - kT0Ms), e.v);
  EXPECT_EQ(la, 0) << first;
}

// P2: pre-epoch (negative) event times under BucketTime.
TEST(ReviewProbe, BucketTimePreEpoch) {
  const std::int64_t t0 = -10'000'000;   // ms before the epoch, aligned to minutes
  std::vector<Tick> live = {{"BTC", 0, {{"px", 1}}}, {"BTC", 50'000, {{"px", 1}}}};
  for (std::int64_t ms = 0; ms <= 300'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back({"BTC", 70'000, {{"px", 1}}});
  live.push_back({"BTC", 130'000, {{"px", 1}}});
  auto r = runJson({bucketJson("BucketTime", "ETH", "vol")}, live, t0);
  std::string first;
  int la = countLookAhead(r, t0, &first);
  for (auto& e : r.emits) printf("preEpoch emit asOf=%lld v=%g\n",
      (long long)(e.evNs / kMsNs - t0), e.v);
  EXPECT_EQ(la, 0) << first;
}

// P3: an untimed write to the read key (documented collapse).
TEST(ReviewProbe, UntimedWriteToReadKey) {
  std::vector<Tick> live = {{"BTC", 0, {{"px", 1}}}, {"BTC", 50'000, {{"px", 1}}}};
  for (std::int64_t ms = 0; ms <= 50'000; ms += 10'000)
    live.push_back({"ETH", ms, {{"vol", double(ms)}}});
  live.push_back({"BTC", 70'000, {{"px", 1}}});
  live.push_back({"ETH", 0, {{"vol", 999'000.0}}, /*untimed=*/true});
  live.push_back({"BTC", 55'000, {{"px", 1}}});   // late: bar 0 re-fired
  live.push_back({"BTC", 130'000, {{"px", 1}}});
  auto r = runJson({bucketJson("BucketTime", "ETH", "vol")}, live);
  for (auto& e : r.emits) printf("untimed emit bucket=%lld asOf=%lld v=%g\n",
      (long long)(e.bucket - kT0Ms), (long long)(e.evNs / kMsNs - kT0Ms), e.v);
  std::string first;
  EXPECT_EQ(countLookAhead(r, kT0Ms, &first), 0) << first;
}

// P4: fuzz. BTC px clock, read key = ETH vol (cross), BTC qty (same symbol),
// or ETH builtin max (over vol). Values are their own event ms, monotone, so
// any look-ahead is visible. Random arrival delays, lateness, caps, a second
// subscription on another clock (ETH-clocked) withdrawn mid-stream.
TEST(ReviewProbe, FuzzNoLookAhead) {
  std::mt19937_64 rng(12345);
  int total = 0, totalLA = 0, mismatches = 0;
  std::string firstLA;
  for (int iter = 0; iter < 400; ++iter) {
    const int mode = iter % 3;
    const std::int64_t lateness = std::vector<std::int64_t>{0, 5'000, 30'000, 60'000, 200'000}[rng() % 5];
    const std::size_t cap = (rng() % 4 == 0) ? 20 : 0;
    std::vector<std::pair<std::int64_t, Tick>> arr;   // (arrival, tick)
    const std::int64_t maxDelayBtc = static_cast<std::int64_t>(rng() % 120'000);
    const std::int64_t maxDelayOther = static_cast<std::int64_t>(rng() % 240'000);
    const std::int64_t aheadOther = static_cast<std::int64_t>(rng() % 200'000);
    for (std::int64_t ms = 0; ms < 600'000; ms += 1'000 + static_cast<std::int64_t>(rng() % 9'000)) {
      std::int64_t d = (rng() % 5 == 0) ? static_cast<std::int64_t>(rng() % (maxDelayBtc + 1)) : 0;
      arr.push_back({ms + d, {"BTC", ms, {{"px", 1}}}});
    }
    for (std::int64_t ms = 1; ms < 600'000; ms += 500 + static_cast<std::int64_t>(rng() % 7'000)) {
      std::int64_t d = (rng() % 4 == 0) ? static_cast<std::int64_t>(rng() % (maxDelayOther + 1)) : 0;
      // the other field runs AHEAD: it arrives `aheadOther` earlier than its time
      std::int64_t arrival = ms - aheadOther + d;
      if (mode == 1) arr.push_back({arrival, {"BTC", ms, {{"qty", double(ms)}}}});
      else arr.push_back({arrival, {"ETH", ms, {{"vol", double(ms)}}}});
    }
    std::stable_sort(arr.begin(), arr.end(),
                     [](const auto& a, const auto& b) { return a.first < b.first; });
    std::vector<Tick> live;
    for (auto& [a, t] : arr) live.push_back(t);
    live.push_back({"BTC", 2'000'000, {{"px", 1}}});   // flush refires
    std::vector<std::string> js;
    const std::string field = mode == 1 ? "qty" : (mode == 2 ? "max" : "vol");
    const std::string sym = mode == 1 ? "BTC" : "ETH";
    js.push_back(bucketJson("BucketTime", sym, field, lateness));
    // a second reader of the same key, on an ETH clock (runs ahead), withdrawn
    js.push_back(R"({"key":5,"streamKey":"ETH","field":"vol","node":{"type":"BucketTime","ms":60000,"latenessMs":1000,"child":{"type":"AtomicAccessor","streamKey":")" + sym + R"(","field":")" + field + R"("}}})");
    if (mode == 2) {
      js.push_back(R"({"key":2,"streamKey":"ETH","field":"vol"})");
      js.push_back(R"({"key":3,"streamKey":"ETH","field":"max"})");
    }
    std::vector<std::pair<std::size_t, std::size_t>> kill;
    if (rng() % 2) kill.push_back({live.size() / 2, 1});
    auto r = runJson(js, live, kT0Ms, cap, kill);
    ++total;
    std::string f;
    int la = countLookAhead(r, kT0Ms, &f);
    if (la && firstLA.empty())
      firstLA = "iter " + std::to_string(iter) + " mode " + std::to_string(mode) +
                " lateness " + std::to_string(lateness) + " cap " + std::to_string(cap) + ": " + f;
    totalLA += la;
    (void)mismatches;
  }
  printf("fuzz: %d runs, %d look-ahead emissions\n", total, totalLA);
  EXPECT_EQ(totalLA, 0) << firstLA;
}

// P5: live == fill when nothing can be dropped (lateness beyond every delay).
TEST(ReviewProbe, FuzzLiveEqualsFill) {
  std::mt19937_64 rng(777);
  int runs = 0, bad = 0; std::string firstBad;
  for (int iter = 0; iter < 300; ++iter) {
    const int mode = iter % 4;   // 0 ETH vol, 1 BTC qty, 2 ETH max, 3 ETH min
    std::vector<std::pair<std::int64_t, Tick>> arr;
    const std::int64_t maxDelayBtc = static_cast<std::int64_t>(rng() % 120'000);
    const std::int64_t maxDelayOther = static_cast<std::int64_t>(rng() % 240'000);
    const std::int64_t aheadOther = static_cast<std::int64_t>(rng() % 300'000);
    for (std::int64_t ms = 0; ms < 600'000; ms += 2 * (500 + static_cast<std::int64_t>(rng() % 4'500))) {
      std::int64_t d = (rng() % 5 == 0) ? static_cast<std::int64_t>(rng() % (maxDelayBtc + 1)) : 0;
      arr.push_back({ms + d, {"BTC", ms, {{"px", 1}}}});
    }
    for (std::int64_t ms = 1; ms < 600'000; ms += 2 * (250 + static_cast<std::int64_t>(rng() % 3'500))) {
      std::int64_t d = (rng() % 4 == 0) ? static_cast<std::int64_t>(rng() % (maxDelayOther + 1)) : 0;
      std::int64_t arrival = ms - aheadOther + d;
      if (mode == 1) arr.push_back({arrival, {"BTC", ms, {{"qty", double(ms)}}}});
      else arr.push_back({arrival, {"ETH", ms, {{"vol", double(ms)}}}});
    }
    std::stable_sort(arr.begin(), arr.end(),
                     [](const auto& a, const auto& b) { return a.first < b.first; });
    std::vector<Tick> live;
    for (auto& [a, t] : arr) live.push_back(t);
    live.push_back({"BTC", 2'000'000, {{"px", 1}}});
    std::vector<Tick> fill = live;
    std::stable_sort(fill.begin(), fill.end(), [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
    const std::string field = mode == 1 ? "qty" : mode == 2 ? "max" : mode == 3 ? "min" : "vol";
    const std::string sym = mode == 1 ? "BTC" : "ETH";
    std::vector<std::string> js = {bucketJson("BucketTime", sym, field, 20000)};
    if (mode >= 2) {
      js.push_back(R"({"key":2,"streamKey":"ETH","field":"vol"})");
      js.push_back(R"({"key":3,"streamKey":"ETH","field":")" + field + R"("})");
    }
    auto l = runJson(js, live);
    auto f = runJson(js, fill);
    ++runs;
    bool ok = l.merged.size() == f.merged.size();
    std::string why;
    for (auto& [b, wv] : f.merged) {
      auto it = l.merged.find(b);
      if (it == l.merged.end()) { ok = false; why = "missing bar " + std::to_string(b - kT0Ms); break; }
      if (it->second.second != wv.second) {
        ok = false;
        why = "bar " + std::to_string(b - kT0Ms) + " live=" + std::to_string(it->second.second) +
              " fill=" + std::to_string(wv.second) + " unknown=" + std::to_string(l.unknown) +
              " latePruned=" + std::to_string(l.latePruned);
        break;
      }
    }
    if (!ok) { ++bad; if (firstBad.empty()) firstBad = "iter " + std::to_string(iter) + " mode " + std::to_string(mode) + ": " + why + " sizes " + std::to_string(l.merged.size()) + "/" + std::to_string(f.merged.size()); }
  }
  printf("live==fill: %d runs, %d mismatching\n", runs, bad);
  EXPECT_EQ(bad, 0) << firstBad;
}

#include <thread>
#include <mutex>
// P6: two ingress threads (BTC clock, ETH key running ahead), concurrent.
TEST(ReviewProbe, ConcurrentIngressNoLookAhead) {
  int totalLA = 0; std::string firstLA; std::size_t emits = 0; std::uint64_t unk = 0;
  for (int iter = 0; iter < 40; ++iter) {
    AtomicStore store;
    if (iter % 2) store.setMaxAsOfVersions(50);
    Dispatcher disp(nullptr, &store);
    tree::Deps deps; deps.store = &store; deps.dispatcher = &disp;
    std::mutex m; Res r;
    auto resp = std::make_shared<nodes::Responder>(
        [&](const server::RequestKey&, const StreamValue& sv) {
          std::lock_guard<std::mutex> lk(m);
          const double* d = std::get_if<double>(&sv.value);
          r.emits.push_back({sv.bucketStartMs, sv.eventTimeNs, d ? *d : -1.0});
        }, server::RequestKey{1});
    const std::string field = (iter % 4 < 2) ? "vol" : "max";
    std::vector<tree::BuiltChain> chains;
    std::vector<std::string> js = {bucketJson("BucketTime", "ETH", field, 30'000)};
    js.push_back(R"({"key":2,"streamKey":"ETH","field":"vol"})");
    auto sink = std::make_shared<nodes::Responder>(
        [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{2});
    for (std::size_t i = 0; i < js.size(); ++i) {
      rapidjson::Document d; d.Parse(js[i].c_str());
      chains.push_back(tree::buildForRequest(d, deps, i == 0 ? resp : sink));
    }
    auto send = [&](const std::string& sym, const std::string& f, std::int64_t ms, double v) {
      auto payload = std::make_shared<rapidjson::Document>();
      payload->SetObject();
      rapidjson::Value k(f.c_str(), payload->GetAllocator());
      payload->AddMember(k, rapidjson::Value(v), payload->GetAllocator());
      Event ev; ev.symbol = sym; ev.payload = payload; ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
      disp.onTick(ev);
    };
    std::thread te([&] {
      std::mt19937_64 rng(iter * 7 + 1);
      for (std::int64_t ms = 1; ms < 900'000; ms += 2 * (50 + rng() % 400)) {
        std::int64_t t = ms;
        if (rng() % 6 == 0) t = std::max<std::int64_t>(1, ms - static_cast<std::int64_t>(rng() % 200'000)) | 1;
        send("ETH", "vol", t, double(t));
      }
    });
    std::thread tb([&] {
      std::mt19937_64 rng(iter * 13 + 3);
      for (std::int64_t ms = 0; ms < 600'000; ms += 2 * (100 + rng() % 2000)) {
        std::int64_t t = ms;
        if (rng() % 4 == 0) t = std::max<std::int64_t>(0, ms - static_cast<std::int64_t>(rng() % 40'000)) & ~1LL;
        send("BTC", "px", t, 1.0);
      }
      send("BTC", "px", 2'000'000, 1.0);
    });
    te.join(); tb.join();
    for (auto& c : chains) { for (auto& n : c.keepAlive) if (n) n->shutdown(); if (c.head) c.head->shutdown(); }
    std::string f; int la = countLookAhead(r, kT0Ms, &f);
    if (la && firstLA.empty()) firstLA = "iter " + std::to_string(iter) + ": " + f;
    totalLA += la; emits += r.emits.size(); unk += store.asOfUnknownReads();
  }
  printf("concurrent: emits=%zu lookahead=%d unknown=%llu\n", emits, totalLA, (unsigned long long)unk);
  EXPECT_EQ(totalLA, 0) << firstLA;
}

// PROBE — not for commit.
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
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {
constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;
struct Tick {
  std::string symbol;
  std::int64_t ms;
  std::vector<std::pair<std::string, double>> fields;
};
std::vector<Tick> ordered(std::vector<Tick> t) {
  std::stable_sort(t.begin(), t.end(), [](auto& a, auto& b) { return a.ms < b.ms; });
  return t;
}
struct Res {
  std::map<std::int64_t, std::pair<std::int64_t, double>> merged;
  std::size_t sends{0};
};
Res run(const std::string& json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  Res r;
  auto responder = std::make_shared<nodes::Responder>(
      [&r](const server::RequestKey&, const StreamValue& sv) {
        ++r.sends;
        const double* d = std::get_if<double>(&sv.value);
        auto key = sv.bucketStartMs;
        auto it = r.merged.find(key);
        if (it == r.merged.end() || sv.watermarkNs > it->second.first)
          r.merged[key] = {sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  tree::BuiltChain chain = tree::buildForRequest(d, deps, responder);
  for (const Tick& t : ticks) {
    auto p = std::make_shared<rapidjson::Document>();
    p->SetObject();
    for (auto& [n, v] : t.fields) {
      rapidjson::Value k(n.c_str(), p->GetAllocator());
      p->AddMember(k, rapidjson::Value(v), p->GetAllocator());
    }
    Event ev;
    ev.symbol = t.symbol;
    ev.payload = p;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return r;
}
std::string dump(const std::vector<Tick>& ts) {
  std::ostringstream o;
  for (auto& t : ts) {
    o << t.symbol << "@" << t.ms / 1000.0 << "{";
    for (auto& [n, v] : t.fields) o << n << "=" << v << " ";
    o << "} ";
  }
  return o.str();
}
std::string dumpRes(const Res& r) {
  std::ostringstream o;
  for (auto& [k, v] : r.merged) o << (k - kT0Ms) / 1000 << "s=" << v.second << " ";
  return o.str();
}
std::string bars(const char* volSym, int lateMs) {
  std::string late = lateMs >= 0 ? (",\"latenessMs\":" + std::to_string(lateMs)) : "";
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"BucketTime","ms":60000)") +
         late + R"(,"child":{"type":"AtomicAccessor","streamKey":")" + volSym +
         R"(","field":"vol"}}})";
}

// Fuzz: in-order stream perturbed by delays < lateness, then a far flush tick.
int fuzz(const std::string& json, const char* volSym, int lateMs, int maxDelayMs,
         unsigned seed0, int iters, bool verbose) {
  int fails = 0;
  for (int it = 0; it < iters; ++it) {
    std::mt19937 rng(seed0 + it);
    std::vector<std::pair<std::int64_t, Tick>> arr;   // (arrivalKey, tick)
    std::int64_t t = 0;
    double v = 1;
    for (int i = 0; i < 14; ++i) {
      t += 1000 * (1 + rng() % 40);
      int kind = rng() % 3;   // 0 px only, 1 vol only, 2 both
      Tick tk;
      if (std::string(volSym) == "BTC") {
        tk.symbol = "BTC"; tk.ms = t;
        if (kind != 1) tk.fields.push_back({"px", v});
        if (kind != 0) tk.fields.push_back({"vol", v});
      } else {
        if (kind == 1) tk = Tick{volSym, t, {{"vol", v}}};
        else tk = Tick{"BTC", t, {{"px", v}}};
      }
      v += 1;
      std::int64_t delay = (rng() % 4 == 0) ? (rng() % maxDelayMs) : 0;
      arr.push_back({t + delay, tk});
    }
    std::stable_sort(arr.begin(), arr.end(), [](auto& a, auto& b) { return a.first < b.first; });
    std::vector<Tick> live;
    for (auto& [_, tk] : arr) live.push_back(tk);
    live.push_back(Tick{"BTC", t + 10 * 60'000, {{"px", 999}}});
    live.push_back(Tick{"BTC", t + 11 * 60'000, {{"px", 1000}}});
    auto l = run(json, live);
    auto f = run(json, ordered(live));
    bool same = l.merged.size() == f.merged.size();
    for (auto& [k, m] : f.merged) {
      auto i2 = l.merged.find(k);
      if (i2 == l.merged.end() || i2->second.second != m.second) same = false;
    }
    if (!same) {
      ++fails;
      if (verbose && fails <= 3)
        ADD_FAILURE() << "seed " << seed0 + it << "\nlive ticks: " << dump(live)
                      << "\nlive: " << dumpRes(l) << "\nfill: " << dumpRes(f);
    }
  }
  return fails;
}
}  // namespace

TEST(ProbeENC1869, FuzzSameSymbolDelayUnderLateness) {
  int f = fuzz(bars("BTC", -1), "BTC", -1, 59'000, 1000, 2000, true);
  EXPECT_EQ(f, 0) << f << " / 2000 mismatches";
}
TEST(ProbeENC1869, FuzzCrossSymbolDelayUnderLateness) {
  int f = fuzz(bars("ETH", -1), "ETH", -1, 59'000, 5000, 2000, true);
  EXPECT_EQ(f, 0) << f << " / 2000 mismatches";
}
TEST(ProbeENC1869, FuzzSameSymbolBigLateness) {
  int f = fuzz(bars("BTC", 300'000), "BTC", 300'000, 250'000, 9000, 2000, true);
  EXPECT_EQ(f, 0) << f << " / 2000 mismatches";
}
TEST(ProbeENC1869, FuzzCrossSymbolBigLateness) {
  int f = fuzz(bars("ETH", 300'000), "ETH", 300'000, 250'000, 13000, 2000, true);
  EXPECT_EQ(f, 0) << f << " / 2000 mismatches";
}

#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/Tee.hpp"
#include <atomic>
#include <chrono>
#include <thread>

namespace {
struct CountNode final : INode {
  std::map<std::int64_t, int> perBucket;
  std::mutex m;
  void onValue(const StreamValue& sv) override { std::lock_guard g(m); ++perBucket[sv.bucketStartMs]; }
  void shutdown() noexcept override {}
};
struct Sink final : INode { void onValue(const StreamValue&) override {} void shutdown() noexcept override {} };

std::map<std::int64_t, int> pushPulses(bool straggleOrder) {
  AtomicStore store;
  auto acc = std::make_shared<AtomicAccessor>("BTC", "vol", &store, std::make_shared<Sink>());
  auto cnt = std::make_shared<CountNode>();
  auto tee = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{acc, cnt});
  BucketTime bt(std::chrono::milliseconds(60'000), tee);
  auto px = [&](std::int64_t ms) { bt.onValue(StreamValue{"BTC", 1.0, 0, (kT0Ms + ms) * kMsNs}); };
  auto vol = [&](std::int64_t ms, double v) { store.setAt("BTC", "vol", v, (kT0Ms + ms) * kMsNs); };
  vol(0, 1); px(0);
  if (!straggleOrder) vol(50'000, 5);
  px(55'000); px(60'000);
  if (straggleOrder) vol(50'000, 5);
  px(120'000);
  bt.shutdown();
  return cnt->perBucket;
}
}  // namespace

TEST(ProbeENC1869, TeePushOutputGetsExtraPulsesFromVolOnlyStraggler) {
  auto live = pushPulses(true);
  auto fill = pushPulses(false);
  std::ostringstream o;
  for (auto& [k, n] : live) o << (k - kT0Ms) / 1000 << "s:" << n << " ";
  o << " | fill: ";
  for (auto& [k, n] : fill) o << (k - kT0Ms) / 1000 << "s:" << n << " ";
  EXPECT_EQ(live, fill) << o.str();
}

// Stress: concurrent sampled writes (other thread), clock values, and
// BucketTime construction/destruction on the same watched key.
TEST(ProbeENC1869, StressConcurrentWritesClockAndTeardown) {
  AtomicStore store;
  std::atomic<bool> stop{false};
  auto acc0 = std::make_shared<AtomicAccessor>("ETH", "vol", &store, std::make_shared<Sink>());
  auto bt0 = std::make_shared<BucketTime>(std::chrono::milliseconds(1'000), acc0, false,
                                          std::chrono::milliseconds(50'000));
  std::atomic<std::int64_t> now{1'000'000};
  std::thread clock([&] {
    while (!stop) { auto t = now.fetch_add(7); bt0->onValue(StreamValue{"BTC", 1.0, 0, (kT0Ms + t) * kMsNs}); }
  });
  std::thread writer([&] {
    std::mt19937 rng(1);
    while (!stop) { auto t = now.load() - (rng() % 40'000); store.setAt("ETH", "vol", double(t), (kT0Ms + t) * kMsNs); }
  });
  std::thread churn([&] {
    while (!stop) {
      auto a = std::make_shared<AtomicAccessor>("ETH", "vol", &store, std::make_shared<Sink>());
      auto b = std::make_shared<BucketTime>(std::chrono::milliseconds(1'000), a, true,
                                            std::chrono::milliseconds(50'000));
      b->onValue(StreamValue{"BTC", 1.0, 0, (kT0Ms + now.load()) * kMsNs});
      b->shutdown();
    }
  });
  std::this_thread::sleep_for(std::chrono::seconds(4));
  stop = true;
  clock.join(); writer.join(); churn.join();
  bt0->shutdown();
  SUCCEED();
}

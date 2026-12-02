#include <cstdlib>
#include <iostream>
// Adversarial review of ENC-1882. Throwaway.
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/util/Config.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;

struct Bar { std::int64_t watermarkNs; double value; bool isDouble; };
using Tick = std::pair<std::int64_t, std::map<std::string, double>>;
using Bars = std::map<std::int64_t, Bar>;

Bars run(const std::string& key, const std::vector<std::string>& listen,
         const std::vector<Tick>& ticks, const util::Config& cfg,
         const std::string& clock = "px") {
  AtomicStore store;
  Dispatcher disp(nullptr, &store, cfg);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  Bars bars;
  std::vector<tree::BuiltChain> chains;
  auto build = [&](const std::string& json, Bars* out) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    chains.push_back(tree::buildForRequest(
        d, deps, std::make_shared<nodes::Responder>(
                     [out](const server::RequestKey&, const StreamValue& sv) {
                       if (!out) return;
                       const double* v = std::get_if<double>(&sv.value);
                       auto it = out->find(sv.bucketStartMs);
                       if (it == out->end() || sv.watermarkNs > it->second.watermarkNs)
                         (*out)[sv.bucketStartMs] = Bar{sv.watermarkNs, v ? *v : 0.0, v != nullptr};
                     },
                     server::RequestKey{static_cast<int>(chains.size() + 1)})));
  };
  build(R"({"key":1,"streamKey":"BTC","field":")" + clock + R"(",
            "node":{"type":"BucketTime","ms":60000,"latenessMs":240000,
                    "child":{"type":"AtomicAccessor","streamKey":"BTC","field":")" +
            key + R"("}}})", &bars);
  for (const auto& k : listen)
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
    if (std::getenv("DBG")) {
      auto v = store.getAsOf("BTC", key, (kT0Ms + std::atoll(std::getenv("DBG"))) * kMsNs);
      std::cout << "  after " << ms << ": asOf120k=" << (v && std::get_if<double>(&*v) ? std::get<double>(*v) : -1) << "\n";
    }
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  return bars;
}

std::vector<Tick> fillOrder(std::vector<Tick> t) {
  std::stable_sort(t.begin(), t.end(), [](const Tick& a, const Tick& b) { return a.first < b.first; });
  return t;
}
bool same(const Bar& a, const Bar& b) {
  if (a.isDouble != b.isDouble) return false;
  if (std::isnan(a.value) && std::isnan(b.value)) return true;
  return a.value == b.value;
}
std::string compare(const Bars& live, const Bars& fill) {
  std::ostringstream o;
  if (live.size() != fill.size()) o << "live " << live.size() << " bars, fill " << fill.size() << "; ";
  for (const auto& [bucket, f] : fill) {
    auto it = live.find(bucket);
    if (it == live.end()) { o << "live lacks +" << (bucket - kT0Ms) << "; "; continue; }
    if (!same(it->second, f))
      o << "bucket +" << (bucket - kT0Ms) << ": live " << it->second.value
        << (it->second.isDouble ? "" : "(nd)") << " fill " << f.value << (f.isDouble ? "" : "(nd)") << "; ";
  }
  return o.str();
}
std::string dump(const std::vector<Tick>& t) {
  std::ostringstream o;
  for (auto& [ms, f] : t) { o << "{" << ms << ":"; for (auto& [k, v] : f) o << k << "=" << v << ","; o << "} "; }
  return o.str();
}

// A sum that throws when the window ends with 999.
const std::string& thrName() {
  static const std::string n = [] {
    std::string name = "enc1882rev_thr";
    FunctionMap::instance().registerFunction(name, [](const std::vector<double>& w) -> double {
      if (!w.empty() && w.back() == 999) throw std::runtime_error("no");
      double s = 0; for (double x : w) s += x; return s;
    });
    return name;
  }();
  return n;
}

}  // namespace

// S1: the other field arrived later at a time but THREW there (wrote nothing);
// the straggler skips the time and leaves its own stale version.
TEST(Enc1882Review, S1_OthersLaterButThrew) {
  const auto& fn = thrName();
  util::Config cfg;
  std::vector<Tick> t = {
    {0, {{"px", 10}, {"qty", 1}}},
    {60'000, {{"px", 20}}},
    {60'000, {{"qty", 999}}},
    {130'000, {{"px", 40}}},
    {45'000, {{"px", 5}}},
    {190'000, {{"px", 50}}},
  };
  auto live = run(fn, {"qty", fn}, t, cfg);
  auto fill = run(fn, {"qty", fn}, fillOrder(t), cfg);
  EXPECT_EQ(compare(live, fill), "");
}

// S2: the straggler's field is last at a time but its window throws there; the
// recompute erases the version the other field wrote earlier at that time.
TEST(Enc1882Review, S2_LastWriterThrowsErasesOther) {
  const auto& fn = thrName();
  util::Config cfg;
  std::vector<Tick> t = {
    {0, {{"px", 10}, {"qty", 1}}},
    {60'000, {{"qty", 3}}},
    {60'000, {{"px", 999}}},
    {130'000, {{"px", 40}}},
    {45'000, {{"px", 5}}},
    {190'000, {{"px", 50}}},
  };
  auto live = run(fn, {"qty", fn}, t, cfg);
  auto fill = run(fn, {"qty", fn}, fillOrder(t), cfg);
  EXPECT_EQ(compare(live, fill), "");
}

// S3: a tick field whose name is a builtin's ("sum").
TEST(Enc1882Review, S3_FieldNamedLikeBuiltin) {
  util::Config cfg;
  std::vector<Tick> t = {
    {0, {{"px", 10}, {"sum", 1}}},
    {60'000, {{"px", 20}, {"sum", 3}}},
    {130'000, {{"px", 40}}},
    {45'000, {{"px", 5}}},
    {190'000, {{"px", 50}}},
  };
  auto live = run("sum", {"sum"}, t, cfg);
  auto fill = run("sum", {"sum"}, fillOrder(t), cfg);
  EXPECT_EQ(compare(live, fill), "");
}

// Fuzz: random ticks, three fields, equal times, stragglers, every function.
static void fuzz(const util::Config& cfg, bool ns, int seeds, int nTicks, bool withThrow,
                 const char* tag) {
  std::vector<std::string> names;
  FunctionMap::instance().forEach([&](const std::string& n, const Func& f) {
    if (f && (withThrow || n.rfind("enc1882rev", 0) != 0)) names.push_back(n);
  });
  std::sort(names.begin(), names.end());
  if (withThrow) names = {thrName()};
  const std::vector<std::string> fields = {"a", "px", "z"};
  int fails = 0;
  std::map<std::string, int> perFn;
  std::string firstFail;
  for (int seed = 1; seed <= seeds; ++seed) {
    std::mt19937 rng(seed);
    std::vector<Tick> ticks;
    std::int64_t front = 0;
    for (int i = 0; i < nTicks; ++i) {
      std::int64_t ms;
      if (i > 2 && rng() % 3 == 0) {
        ms = front - static_cast<std::int64_t>(rng() % 15) * 10'000;
        if (ms < 0) ms = 0;
      } else {
        front += static_cast<std::int64_t>(rng() % 4) * 10'000;
        ms = front;
      }
      std::map<std::string, double> f;
      while (f.empty())
        for (auto& fl : fields) if (rng() % 2) {
          double v = static_cast<double>(rng() % 20 + 1);
          if (withThrow && rng() % 6 == 0) v = 999;
          f[fl] = v;
        }
      ticks.push_back({ms, f});
    }
    ticks.push_back({front + 300'000, {{"px", 1}}});
    for (const auto& fn : names) {
      for (const std::string& owner : ns ? fields : std::vector<std::string>{""}) {
        const std::string key = ns ? owner + "." + fn : fn;
        std::vector<std::string> listen = {"a", "z", fn};
        auto live = run(key, listen, ticks, cfg);
        auto fill = run(key, listen, fillOrder(ticks), cfg);
        auto c = compare(live, fill);
        if (!c.empty()) {
          ++fails; ++perFn[fn];
          if (firstFail.empty() || ticks.size() < 0)
            if (firstFail.empty())
              firstFail = fn + " key=" + key + " seed " + std::to_string(seed) + ": " + c +
                          "\n ticks: " + dump(ticks);
        }
      }
    }
  }
  std::ostringstream o;
  for (auto& [k, v] : perFn) o << k << ":" << v << " ";
  EXPECT_EQ(fails, 0) << tag << " per fn: " << o.str() << "\nfirst: " << firstFail;
}

TEST(Enc1882Review, FuzzFlat) { util::Config c; fuzz(c, false, 60, 30, false, "flat"); }
TEST(Enc1882Review, FuzzFlatShort) { util::Config c; c.taHistoryMax = 3; fuzz(c, false, 60, 30, false, "flat3"); }
TEST(Enc1882Review, FuzzFlatShort1) { util::Config c; c.taHistoryMax = 1; fuzz(c, false, 40, 30, false, "flat1"); }
TEST(Enc1882Review, FuzzNs) { util::Config c; c.atomicKeyNamespaceByField = true; fuzz(c, true, 30, 30, false, "ns"); }
TEST(Enc1882Review, FuzzNsShort) { util::Config c; c.atomicKeyNamespaceByField = true; c.taHistoryMax = 2; fuzz(c, true, 30, 30, false, "ns2"); }
TEST(Enc1882Review, FuzzElision) { util::Config c; c.storeWriteElision = true; fuzz(c, false, 40, 30, false, "elide"); }
TEST(Enc1882Review, FuzzFlatThrow) { thrName(); util::Config c; c.taHistoryMax = 4; fuzz(c, false, 200, 30, true, "throw"); }

// S4: ONE field, flat (no sharing): a later tick at an existing time throws.
TEST(Enc1882Review, S4_OneFieldLaterSameTimeThrows) {
  const auto& fn = thrName();
  util::Config cfg;
  std::vector<Tick> t = {
    {0, {{"px", 10}}},
    {60'000, {{"px", 20}}},
    {60'000, {{"px", 999}}},
    {130'000, {{"px", 40}}},
    {45'000, {{"px", 5}}},
    {190'000, {{"px", 50}}},
  };
  auto live = run(fn, {fn}, t, cfg);
  auto fill = run(fn, {fn}, fillOrder(t), cfg);
  EXPECT_EQ(compare(live, fill), "");
}
TEST(Enc1882Review, FuzzNsThrow) { thrName(); util::Config c; c.atomicKeyNamespaceByField = true; c.taHistoryMax = 4; fuzz(c, true, 200, 30, true, "nsthrow"); }

TEST(Enc1882Review, DebugSeed9) {
  const auto& fn = thrName();
  util::Config cfg; cfg.taHistoryMax = 4;
  std::vector<Tick> t = {{10000,{{"a",9},{"px",9}}},{20000,{{"px",999}}},{30000,{{"a",999},{"z",16}}},{0,{{"px",19},{"z",12}}},{40000,{{"a",999},{"px",999}}},{50000,{{"a",18},{"z",11}}},{70000,{{"px",9},{"z",999}}},{80000,{{"px",16}}},{80000,{{"px",7},{"z",14}}},{110000,{{"a",15},{"z",1}}},{140000,{{"px",10}}},{160000,{{"px",999}}},{180000,{{"px",3}}},{180000,{{"z",14}}},{110000,{{"a",1},{"z",5}}},{190000,{{"a",1},{"px",14},{"z",8}}},{220000,{{"a",1},{"px",6}}},{250000,{{"a",2},{"z",2}}},{280000,{{"px",999}}},{300000,{{"a",11},{"z",999}}},{220000,{{"px",13},{"z",14}}},{190000,{{"z",2}}},{320000,{{"px",20}}},{340000,{{"a",15},{"px",999},{"z",1}}},{350000,{{"a",8},{"px",1},{"z",999}}},{370000,{{"a",13},{"z",13}}},{300000,{{"px",999}}},{380000,{{"px",8},{"z",1}}},{370000,{{"a",999},{"z",2}}},{300000,{{"z",3}}},{680000,{{"px",1}}}};
  auto live = run(fn, {"a","z",fn}, t, cfg);
  std::cout << "----fill\n";
  auto fill = run(fn, {"a","z",fn}, fillOrder(t), cfg);
  std::cout << "cmp " << compare(live, fill) << "\n";
}

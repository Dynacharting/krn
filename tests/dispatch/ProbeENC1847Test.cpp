// TEMPORARY adversarial probe for ENC-1847 — not to be committed.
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
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;
constexpr std::int64_t kMinMs = 60'000;

struct PTick {
  std::int64_t ms;
  std::map<std::string, double> f;
};

std::string pshow(const ArgType& v) {
  std::ostringstream os;
  if (auto d = std::get_if<double>(&v)) { os << *d; return os.str(); }
  if (auto i = std::get_if<int>(&v))    { os << *i; return os.str(); }
  if (auto r = std::get_if<Record>(&v)) {
    for (std::size_t k = 0; k < r->fields.size(); ++k) {
      if (k) os << ",";
      os << r->fields[k].name << "=" << pshow(r->fields[k].value.value);
    }
    return os.str();
  }
  return "?";
}

struct PLog {
  std::map<std::int64_t, std::vector<std::string>> sent;
  std::int64_t lastWatermark = 0;
  bool mono = true;
  std::size_t total = 0;
  std::map<std::int64_t, std::string> merged() const {
    std::map<std::int64_t, std::string> m;
    for (const auto& [k, v] : sent) m[k] = v.back();
    return m;
  }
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

PLog prun(const std::string& json, const std::vector<PTick>& ticks) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  PLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        if (sv.watermarkNs <= log.lastWatermark) log.mono = false;
        log.lastWatermark = sv.watermarkNs;
        log.sent[sv.bucketStartMs].push_back(pshow(sv.value));
        ++log.total;
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [k, v] : t.f)
    { rapidjson::Value kk(k.c_str(), payload->GetAllocator());
      rapidjson::Value vv(v);
      payload->AddMember(kk, vv, payload->GetAllocator()); }
    Event ev;
    ev.symbol = "BTC";
    ev.payload = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}

std::vector<PTick> sorted(std::vector<PTick> t) {
  std::stable_sort(t.begin(), t.end(), [](auto& a, auto& b) { return a.ms < b.ms; });
  return t;
}

std::string input(const char* field, const char* fn, long lateMs = 3'600'000) {
  return std::string(R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":")") +
         field + R"("},{"type":"TumblingWindow","periodMs":60000,"latenessMs":)" +
         std::to_string(lateMs) + R"(},{"type":"VectorReducer","fn":")" + fn + R"("}]})";
}

std::string packJson(const char* emit, int nf, const char* fn) {
  std::string s = std::string(R"({"key":1,"streamKey":"BTC","field":"px","emit":")") + emit +
                  R"(","node":{"type":"Pack","fields":{"p":)" + input("px", fn);
  if (nf >= 2) s += R"(,"q":)" + input("qty", fn);
  if (nf >= 3) s += R"(,"r":)" + input("vol", fn);
  return s + "}}}";
}
std::string aggJson(int nf, const char* fn) {
  std::string s = R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":)" +
                  std::to_string(nf) + R"(,"inputs":[)" + input("px", fn);
  if (nf >= 2) s += "," + input("qty", fn);
  if (nf >= 3) s += "," + input("vol", fn);
  return s + "]}}";
}

std::string dump(const std::vector<PTick>& t) {
  std::ostringstream os;
  for (auto& x : t) {
    os << "{" << x.ms << ":";
    for (auto& [k, v] : x.f) os << k << "=" << v << " ";
    os << "} ";
  }
  return os.str();
}
std::string dumpMap(const std::map<std::int64_t, std::string>& m) {
  std::ostringstream os;
  for (auto& [k, v] : m) os << "  [" << (k == 0 ? -1 : (k - kT0Ms) / kMinMs) << "] " << v << "\n";
  return os.str();
}

std::vector<PTick> gen(std::mt19937& rng, int nf, int minutes, int nticks, int nStrag, double pField) {
  std::uniform_int_distribution<int> ms(0, minutes * 60'000 - 1);
  std::uniform_real_distribution<double> u(0, 1);
  const char* names[3] = {"px", "qty", "vol"};
  std::vector<PTick> t;
  for (int i = 0; i < nticks; ++i) {
    PTick x{ms(rng), {}};
    for (int f = 0; f < nf; ++f)
      if (u(rng) < pField) x.f[names[f]] = static_cast<double>(1 + (rng() % 50));
    if (x.f.empty()) x.f[names[rng() % nf]] = static_cast<double>(1 + (rng() % 50));
    t.push_back(x);
  }
  t = sorted(t);
  // Move nStrag ticks later in the arrival order.
  for (int s = 0; s < nStrag && t.size() > 2; ++s) {
    std::size_t i = rng() % (t.size() - 1);
    std::size_t j = i + 1 + rng() % (t.size() - i - 1);
    PTick x = t[i];
    t.erase(t.begin() + static_cast<std::ptrdiff_t>(i));
    t.insert(t.begin() + static_cast<std::ptrdiff_t>(j), x);
  }
  return t;
}

} // namespace

TEST(ProbeENC1847, RandomLiveVsFill) {
  struct Case { std::string name; std::string json; bool agg; int nf; };
  std::vector<Case> cases;
  for (const char* fn : {"last", "sum"})
    for (int nf : {2, 3}) {
      cases.push_back({std::string("PackOnUpdate/") + fn + "/" + std::to_string(nf), packJson("onUpdate", nf, fn), false, nf});
      cases.push_back({std::string("PackOnBucketClose/") + fn + "/" + std::to_string(nf), packJson("onBucketClose", nf, fn), false, nf});
      cases.push_back({std::string("Aggregate/") + fn + "/" + std::to_string(nf), aggJson(nf, fn), true, nf});
    }
  for (auto& c : cases) {
    int fails = 0, nonmono = 0;
    for (unsigned seed = 1; seed <= 300; ++seed) {
      std::mt19937 rng(seed);
      auto live = gen(rng, c.nf, 8, 25, 1 + seed % 4, 0.55);
      auto fill = sorted(live);
      auto l = prun(c.json, live);
      auto f = prun(c.json, fill);
      if (!l.mono) ++nonmono;
      auto lm = c.agg ? l.lastTuples(c.nf) : l.merged();
      auto fm = c.agg ? f.lastTuples(c.nf) : f.merged();
      if (lm != fm) {
        if (fails++ < 1)
          std::cout << "DIVERGE " << c.name << " seed=" << seed << "\nlive: " << dump(live)
                    << "\nLIVE merged:\n" << dumpMap(lm) << "FILL merged:\n" << dumpMap(fm);
      }
    }
    std::cout << c.name << ": diverged " << fails << "/300, nonmono " << nonmono << "\n";
    EXPECT_EQ(fails, 0) << c.name;
  }
}

// Pack onUpdate -> Field -> 5-minute rollup. A straggler re-emits LATER keys
// with the straggler's (older) event time; the rollup places by event time.
TEST(ProbeENC1847, RollupAfterPackOnUpdate) {
  const std::string json =
    std::string(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)"
      R"({"type":"Pack","fields":{"p":)") + input("px", "last") + R"(,"q":)" + input("qty", "last") +
    R"(}},{"type":"Field","name":"p"},)"
    R"({"type":"TumblingWindow","periodMs":300000,"latenessMs":3600000},)"
    R"({"type":"VectorReducer","fn":"sum"}]}})";
  // p only in minute 4; q in minutes 4..7; straggler px for minute 4 after minute 7.
  std::vector<PTick> live = {
    {4 * 60'000 + 1'000, {{"px", 10}, {"qty", 1}}},
    {5 * 60'000 + 1'000, {{"qty", 2}}},
    {6 * 60'000 + 1'000, {{"qty", 3}}},
    {7 * 60'000 + 1'000, {{"qty", 4}}},
    {4 * 60'000 + 30'000, {{"px", 100}}},       // straggler for minute 4
    {8 * 60'000 + 1'000, {{"qty", 5}}},
    {11 * 60'000 + 1'000, {{"px", 1}, {"qty", 6}}},
    {16 * 60'000 + 1'000, {{"px", 1}, {"qty", 7}}},
  };
  auto l = prun(json, live);
  auto f = prun(json, sorted(live));
  std::cout << "LIVE:\n" << dumpMap(l.merged()) << "FILL:\n" << dumpMap(f.merged());
  EXPECT_EQ(l.merged(), f.merged());
}

// Aggregate: a port flipping keyed -> unkeyed re-emits a member already
// consumed by an earlier (keyed) tuple. At base 61e97a9 the barrier reset after
// every completed tuple, so a lone port-1 value completed nothing.
namespace {
struct PSink final : INode {
  std::vector<StreamValue> out;
  void onValue(const StreamValue& sv) override { out.push_back(sv); }
  void shutdown() noexcept override {}
};
StreamValue pat(double v, std::int64_t b) {
  return StreamValue{"S", ArgType{v}, b, (kT0Ms + b + 1) * kMsNs};
}
}
TEST(ProbeENC1847, AggregateKeyedToUnkeyedReusesConsumedValue) {
  auto sink = std::make_shared<PSink>();
  auto agg = std::make_shared<Aggregate>(2, sink);
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(agg), 1);
  p0->onValue(pat(1, kT0Ms));
  p1->onValue(pat(10, kT0Ms));        // keyed tuple {1,10} emitted
  ASSERT_EQ(sink->out.size(), 2u);
  p1->onValue(pat(20, 0));            // unkeyed: base would hold it, waiting for p0
  std::cout << "emitted after lone unkeyed p1: " << sink->out.size() - 2 << " values";
  for (std::size_t i = 2; i < sink->out.size(); ++i) std::cout << " " << pshow(sink->out[i].value);
  std::cout << "\n";
  EXPECT_EQ(sink->out.size(), 2u) << "p0's value 1 was already consumed by the keyed tuple";
}

// Pack: a new key older than every kept key but newer than the horizon is
// inserted then evicted immediately — silently, not counted as late.
TEST(ProbeENC1847, PackGapKeyEvictedSilently) {
  auto sink = std::make_shared<PSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose);
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  // keys 2,4,6,... (1001 of them) — evicts key 2, horizon = 2.
  for (int k = 1; k <= 1001; ++k) {
    p0->onValue(pat(k, 2LL * k * kMinMs));
    p1->onValue(pat(k * 10, 2LL * k * kMinMs));
  }
  const auto before = sink->out.size();
  // Key 3 (between horizon 2 and oldest kept 4): both fields arrive.
  p0->onValue(pat(-1, 3 * kMinMs));
  p1->onValue(pat(-2, 3 * kMinMs));
  std::cout << "records emitted for key 3: " << sink->out.size() - before << "\n";
  EXPECT_EQ(sink->out.size() - before, 1u) << "key 3 neither joined nor counted late";
}

// Pack onUpdate amplification: one re-sent value re-emits up to MAX_KEYS records.
TEST(ProbeENC1847, PackOnUpdateReSendAmplification) {
  auto sink = std::make_shared<PSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnUpdate);
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  p0->onValue(pat(1, kMinMs));
  for (int k = 1; k <= 999; ++k) p1->onValue(pat(k, k * kMinMs));
  const auto before = sink->out.size();
  p0->onValue(pat(2, kMinMs));
  std::cout << "records from ONE re-sent value: " << sink->out.size() - before << "\n";
}

#include <fstream>
namespace { long rssKb() { std::ifstream f("/proc/self/status"); std::string l;
  while (std::getline(f, l)) if (l.rfind("VmRSS:", 0) == 0) return std::stol(l.substr(6)); return 0; } }
TEST(ProbeENC1847, MemoryPerSymbol) {
  auto sink = std::make_shared<PSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnBucketClose);
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  const long before = rssKb();
  const int syms = 1000;
  for (int k = 1; k <= 1000; ++k) {
    for (int s = 0; s < syms; ++s) {
      StreamValue a{"S" + std::to_string(s), ArgType{1.0 * k}, k * kMinMs, 1};
      StreamValue b{"S" + std::to_string(s), ArgType{2.0 * k}, k * kMinMs, 1};
      p0->onValue(a); p1->onValue(b);
    }
    sink->out.clear(); sink->out.shrink_to_fit();
  }
  const long after = rssKb();
  std::cout << "Pack 2 fields, " << syms << " symbols x 1000 keys: +" << (after - before) / 1024
            << " MiB (sizeof ArgValue=" << sizeof(ArgValue) << ", ArgType=" << sizeof(ArgType) << ")\n";
}

TEST(ProbeENC1847, PackOnUpdateKeyAndEventTimeDisagree) {
  auto sink = std::make_shared<PSink>();
  auto pack = std::make_shared<Pack>(std::vector<std::string>{"p", "q"}, sink,
                                     JoinBy::StreamKey, "", EmitPolicy::OnUpdate);
  auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
  auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
  for (int k = 4; k <= 7; ++k) p1->onValue(pat(k, kT0Ms + k * kMinMs));   // event time inside own bucket
  p0->onValue(pat(100, kT0Ms + 4 * kMinMs));                              // p's bucket 4 closes late (fill order)
  int bad = 0;
  for (auto& o : sink->out) {
    const std::int64_t evMs = o.eventTimeNs / kMsNs;
    const bool inside = evMs >= o.bucketStartMs && evMs < o.bucketStartMs + kMinMs;
    std::cout << "key=+" << (o.bucketStartMs - kT0Ms) / kMinMs << "min eventTime=+"
              << (evMs - kT0Ms) / 1000.0 << "s " << pshow(o.value) << (inside ? "" : "  <-- event time outside its key") << "\n";
    bad += !inside;
  }
  EXPECT_EQ(bad, 0);
}

// Same tree as RollupAfterPackOnUpdate, fill order only, with the correct answer.
TEST(ProbeENC1847, RollupAfterPackOnUpdateFillIsWrong) {
  const std::string json =
    std::string(R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Chain","stages":[)"
      R"({"type":"Pack","fields":{"p":)") + input("px", "last") + R"(,"q":)" + input("qty", "last") +
    R"(}},{"type":"Field","name":"p"},)"
    R"({"type":"TumblingWindow","periodMs":300000,"latenessMs":3600000},)"
    R"({"type":"VectorReducer","fn":"sum"}]}})";
  std::vector<PTick> fill = {
    {4 * 60'000 + 1'000, {{"px", 100}, {"qty", 1}}},
    {5 * 60'000 + 1'000, {{"qty", 2}}},
    {6 * 60'000 + 1'000, {{"qty", 3}}},
    {7 * 60'000 + 1'000, {{"qty", 4}}},
    {8 * 60'000 + 1'000, {{"qty", 5}}},
    {11 * 60'000 + 1'000, {{"qty", 6}}},
    {11 * 60'000 + 2'000, {{"px", 1}}},
    {16 * 60'000 + 1'000, {{"px", 1}, {"qty", 7}}},
  };
  auto f = prun(json, fill);
  std::cout << "FILL rollup:\n" << dumpMap(f.merged());
  // p's as-of value is 100 for keys 4..8; key 4 is in [0,5), keys 5..8 in [5,10).
  EXPECT_EQ(f.merged().at(kT0Ms), "100");
  EXPECT_EQ(f.merged().at(kT0Ms + 5 * kMinMs), "400");
}

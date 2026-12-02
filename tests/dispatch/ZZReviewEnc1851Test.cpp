// TEMPORARY adversarial review of ENC-1851 — to be deleted.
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
#include <iostream>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

using namespace krn;

namespace {
constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;

struct T { std::string sym; std::int64_t ms; double px; };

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

using Log = std::map<std::int64_t, std::vector<std::string>>;

std::optional<Log> run(const std::string& json, const std::vector<T>& ticks, std::string* why = nullptr) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps; deps.store = &store; deps.dispatcher = &disp;
  Log log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log[sv.bucketStartMs].push_back(sv.symbol + ":" + show(sv.value));
      }, server::RequestKey{1});
  rapidjson::Document d; d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain;
  try { chain = tree::buildForRequest(d, deps, responder); }
  catch (const std::exception& ex) { if (why) *why = ex.what(); return std::nullopt; }
  for (const auto& t : ticks) {
    auto p = std::make_shared<rapidjson::Document>(); p->SetObject();
    p->AddMember("px", t.px, p->GetAllocator());
    Event ev; ev.symbol = t.sym; ev.payload = p; ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}
std::map<std::int64_t, std::string> merged(const Log& l) {
  std::map<std::int64_t, std::string> m; for (auto& [k, v] : l) m[k] = v.back(); return m;
}
std::vector<T> sorted(std::vector<T> t) {
  std::stable_sort(t.begin(), t.end(), [](const T& a, const T& b) { return a.ms < b.ms; });
  return t;
}
void diff(const std::map<std::int64_t, std::string>& live, const std::map<std::int64_t, std::string>& fill) {
  int shown = 0;
  for (auto& [k, v] : fill) {
    auto it = live.find(k);
    if (it == live.end() || it->second != v) {
      if (shown++ < 6)
        std::cout << "  key " << (k - kT0Ms) << " fill=" << v << " live="
                  << (it == live.end() ? "<missing>" : it->second) << "\n";
    }
  }
  std::cout << "  live keys=" << live.size() << " fill keys=" << fill.size() << "\n";
}
} // namespace

// F1: by:"none" join over a GroupSplit of per-symbol windows. One JSON path,
// N runtime clocks. Live: AAPL's feed runs ahead of MSFT's (in order for each
// symbol; nothing is late for any window).
TEST(ZZReview1851, ByNoneJoinOverGroupSplitWindows) {
  const std::string json = R"({"key":1,"streamKey":"AAPL","field":"px","emit":"onBucketClose",
    "node":{"type":"Pack","by":"none","fields":{"p":{"type":"Chain","stages":[
      {"type":"Listener","streamKey":"AAPL","field":"px"},
      {"type":"Listener","streamKey":"MSFT","field":"px"},
      {"type":"GroupSplit","child":{"type":"Chain","stages":[
         {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"}]}}]}}}})";
  std::vector<T> live;
  for (int s = 0; s <= 100; s += 2) live.push_back({"AAPL", s * 1000LL + 500, double(s)});
  for (int s = 1; s <= 101; s += 2) live.push_back({"MSFT", s * 1000LL + 500, double(s)});
  std::string why;
  auto l = run(json, live, &why);
  auto f = run(json, sorted(live));
  ASSERT_TRUE(l && f) << why;
  diff(merged(*l), merged(*f));
  EXPECT_EQ(merged(*l), merged(*f));
}

// F1b: same with Aggregate.
TEST(ZZReview1851, ByNoneAggregateOverGroupSplitWindows) {
  const std::string json = R"({"key":1,"streamKey":"AAPL","field":"px",
    "node":{"type":"Aggregate","arity":1,"by":"none","inputs":[{"type":"Chain","stages":[
      {"type":"Listener","streamKey":"AAPL","field":"px"},
      {"type":"Listener","streamKey":"MSFT","field":"px"},
      {"type":"GroupSplit","child":{"type":"Chain","stages":[
         {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"}]}}]}]}})";
  std::vector<T> live;
  for (int s = 0; s <= 100; s += 2) live.push_back({"AAPL", s * 1000LL + 500, double(s)});
  for (int s = 1; s <= 101; s += 2) live.push_back({"MSFT", s * 1000LL + 500, double(s)});
  std::string why;
  auto l = run(json, live, &why);
  auto f = run(json, sorted(live));
  ASSERT_TRUE(l && f) << why;
  diff(merged(*l), merged(*f));
  EXPECT_EQ(merged(*l), merged(*f));
}

// F2: rollup whose upstream lateness exceeds the downstream window's.
TEST(ZZReview1851, RollupWithLongerUpstreamLateness) {
  const std::string json = R"({"key":1,"streamKey":"BTC","field":"px","pipeline":[
    {"type":"TumblingWindow","periodMs":1000,"latenessMs":600000},
    {"type":"VectorReducer","fn":"last"},
    {"type":"TumblingWindow","periodMs":60000},
    {"type":"VectorReducer","fn":"sum"}]})";
  std::vector<T> live;
  for (int s = 0; s <= 400; ++s) live.push_back({"BTC", s * 1000LL + 500, double(s)});
  live.push_back({"BTC", 100 * 1000LL + 900, -100000.0});   // straggler, 300 s late
  live.push_back({"BTC", 460 * 1000LL + 500, 0.0});
  std::string why;
  auto l = run(json, live, &why);
  auto f = run(json, sorted(live));
  ASSERT_TRUE(l && f) << why;
  diff(merged(*l), merged(*f));
  EXPECT_EQ(merged(*l), merged(*f));
}

// F3: a join over two DENSE, regular inputs on different grids (1 s and
// 600 s, default lateness). The declared-lateness count is 2 + 2 = 4, so it
// builds; but a 1 s key is kept until the 600 s input is past it by 1,200 s,
// so ~1,800 keys are held and the safety cap evicts — taking the 600 s
// input's own re-sendable bucket with it.
namespace {
struct PQ { std::int64_t ms; std::optional<double> px, qty; };
std::optional<Log> runPQ(const std::string& json, const std::vector<PQ>& ticks, std::string* why) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps; deps.store = &store; deps.dispatcher = &disp;
  Log log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log[sv.bucketStartMs].push_back(show(sv.value));
      }, server::RequestKey{1});
  rapidjson::Document d; d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  tree::BuiltChain chain;
  try { chain = tree::buildForRequest(d, deps, responder); }
  catch (const std::exception& ex) { if (why) *why = ex.what(); return std::nullopt; }
  for (const auto& t : ticks) {
    auto p = std::make_shared<rapidjson::Document>(); p->SetObject();
    if (t.px) p->AddMember("px", *t.px, p->GetAllocator());
    if (t.qty) p->AddMember("qty", *t.qty, p->GetAllocator());
    Event ev; ev.symbol = "BTC"; ev.payload = p; ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}
std::string win(const char* f, int period, const char* fn) {
  return std::string(R"({"type":"Chain","stages":[{"type":"Listener","streamKey":"BTC","field":")") + f +
         R"("},{"type":"TumblingWindow","periodMs":)" + std::to_string(period) +
         R"(},{"type":"VectorReducer","fn":")" + fn + R"("}]})";
}
} // namespace

TEST(ZZReview1851, MixedGridJoinCapEvictsAReSendableBucket) {
  for (const char* type : {"Pack", "Aggregate"}) {
    std::string json = std::string(type) == "Pack"
      ? R"({"key":1,"streamKey":"BTC","field":"px","emit":"onBucketClose","node":{"type":"Pack","fields":{"p":)" +
          win("px", 1000, "last") + R"(,"q":)" + win("qty", 600000, "sum") + "}}}"
      : R"({"key":1,"streamKey":"BTC","field":"px","node":{"type":"Aggregate","arity":2,"inputs":[)" +
          win("px", 1000, "last") + "," + win("qty", 600000, "sum") + "]}}";
    std::vector<PQ> live;
    for (int s = 0; s < 1200; ++s) live.push_back({s * 1000LL + 500, double(s), 1.0});
    live.push_back({599 * 1000LL + 900, std::nullopt, 1000.0});   // qty straggler, inside 600 s lateness
    live.push_back({1200 * 1000LL + 500, 0.0, 0.0});
    std::vector<PQ> fill = live;
    std::stable_sort(fill.begin(), fill.end(), [](const PQ& a, const PQ& b) { return a.ms < b.ms; });
    std::string why;
    auto l = runPQ(json, live, &why);
    auto f = runPQ(json, fill, &why);
    ASSERT_TRUE(l && f) << type << ": " << why;
    std::cout << type << " key0 live sends=" << l->count(kT0Ms) << "\n";
    std::map<std::int64_t, std::string> lm, fm;
    for (auto& [k, v] : *l) { std::string s; for (auto& x : v) s += x + "|"; lm[k] = v.back(); }
    for (auto& [k, v] : *f) fm[k] = v.back();
    std::cout << type << " key0: live=" << lm[kT0Ms] << " fill=" << fm[kT0Ms] << "\n";
    diff(lm, fm);
    EXPECT_EQ(lm, fm) << type;
  }
}

// F1c: the same tree, FILL ONLY (event-time order, no stragglers): AAPL every
// second, MSFT every 10 s (odd seconds). Prints how many MSFT buckets reach the
// output.
TEST(ZZReview1851, ByNoneOverGroupSplitFillAlone) {
  const std::string json = R"({"key":1,"streamKey":"AAPL","field":"px","emit":"onBucketClose",
    "node":{"type":"Pack","by":"none","fields":{"p":{"type":"Chain","stages":[
      {"type":"Listener","streamKey":"AAPL","field":"px"},
      {"type":"Listener","streamKey":"MSFT","field":"px"},
      {"type":"GroupSplit","child":{"type":"Chain","stages":[
         {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"last"}]}}]}}}})";
  std::vector<T> ticks;
  for (int s = 0; s <= 200; ++s) {
    ticks.push_back({"AAPL", s * 1000LL + 200, 0.0});
    if (s % 10 == 5) ticks.push_back({"MSFT", s * 1000LL + 500, 1000.0 + s});
  }
  auto f = run(json, ticks);
  ASSERT_TRUE(f);
  int msft = 0;
  for (auto& [k, v] : *f) for (auto& x : v) if (x.find("p=10") != std::string::npos) ++msft;
  std::cout << "MSFT buckets joined in the fill: " << msft << " of 19\n";
  EXPECT_EQ(msft, 19);
}

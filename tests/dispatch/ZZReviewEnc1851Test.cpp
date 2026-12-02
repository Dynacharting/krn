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

// ENC-1882 (chart-fill SPEC M6, D-g history = live; "refuse, never
// approximate"). Follows ENC-1842.
//
// A BUILTIN ON ONE KEY SHARED BY TWO FIELDS. Under the flat key namespace
// (`atomicKeyNamespaceByField` off) every listened field of a symbol writes
// the same `<fn>` slot: in the fill, which replays in event-time order, the
// value of `mean` as of a time is the one the LAST field written at that time
// computed (map order inside a tick, arrival order across ticks at one time).
// ENC-1842 recomputed a straggler's later versions over the straggler's own
// field only, so a version another field had written last was replaced with
// the wrong field's value: live was only approximately the fill.
//
// Each test runs the same ticks twice through a real Dispatcher → BucketTime
// → AtomicAccessor(<key>) → Responder: once as live delivers them (with
// stragglers) and once in event-time order (the fill). The consumer keeps one
// value per bucket key, the higher watermark winning (DynaCharting's merge).
// Live must equal the fill, bit for bit.
//
// The census runs that comparison for EVERY plain function in the registry,
// under both key namespaces, so a builtin added later is covered with no edit
// here.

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
#include <atomic>
#include <stdexcept>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight

struct Bar {
  std::int64_t watermarkNs;
  double       value;
  bool         isDouble;
};

using Tick  = std::pair<std::int64_t, std::map<std::string, double>>;
using Bars  = std::map<std::int64_t, Bar>;

// `bars`: a BucketTime clocked by `px` whose child reads `key` from the store.
// `listen`: plain Listeners — each a field that drives the builtins, or the
// builtin itself (a builtin is computed only while something subscribes to
// it, ENC-792/M10).
Bars run(const std::string& key, const std::vector<std::string>& listen,
         const std::vector<Tick>& ticks, const util::Config& cfg) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Bars bars;
  std::vector<tree::BuiltChain> chains;
  auto build = [&](const std::string& json, Bars* out) {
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
                         (*out)[sv.bucketStartMs] =
                             Bar{sv.watermarkNs, v ? *v : 0.0, v != nullptr};
                     },
                     server::RequestKey{static_cast<int>(chains.size() + 1)})));
  };
  build(R"({"key":1,"streamKey":"BTC","field":"px",
            "node":{"type":"BucketTime","ms":60000,"latenessMs":240000,
                    "child":{"type":"AtomicAccessor","streamKey":"BTC","field":")" +
            key + R"("}}})",
        &bars);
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
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& c : chains) {
    for (auto& n : c.keepAlive) if (n) n->shutdown();
    if (c.head) c.head->shutdown();
  }
  return bars;
}

std::vector<Tick> fillOrder(std::vector<Tick> t) {
  std::stable_sort(t.begin(), t.end(),
                   [](const Tick& a, const Tick& b) { return a.first < b.first; });
  return t;
}

// Bit for bit: the fill and live run the same function over the same window.
bool same(const Bar& a, const Bar& b) {
  if (a.isDouble != b.isDouble) return false;
  if (std::isnan(a.value) && std::isnan(b.value)) return true;
  return a.value == b.value;
}

// Returns the first disagreement, or "" when live equals the fill.
std::string compare(const Bars& live, const Bars& fill) {
  if (live.size() != fill.size())
    return "live has " + std::to_string(live.size()) + " bars, the fill " +
           std::to_string(fill.size());
  for (const auto& [bucket, f] : fill) {
    auto it = live.find(bucket);
    if (it == live.end()) return "live lacks bucket +" + std::to_string(bucket - kT0Ms);
    if (!same(it->second, f))
      return "bucket +" + std::to_string(bucket - kT0Ms) + "ms: live " +
             std::to_string(it->second.value) + ", fill " + std::to_string(f.value);
  }
  return {};
}

// Two fields, px (the clock) and qty. Stragglers of qty alone (the clock
// never sees it: ENC-1869's path), of both, a later arrival at an existing
// time that hands that time to qty, and LAST a px straggler, so no later qty
// write can paper over what it did to qty's versions.
const std::vector<Tick>& sharedTicks() {
  static const std::vector<Tick> t = {
    {0,       {{"px", 10}, {"qty", 1}}},
    {30'000,  {{"px", 20}}},
    {60'000,  {{"px", 30}, {"qty", 3}}},   // qty is written last at 60s
    {75'000,  {{"qty", 4}}},
    {100'000, {{"px", 35}, {"qty", 7}}},   // qty last at 100s (minute 1's bar)
    {130'000, {{"px", 40}}},
    {45'000,  {{"qty", 50}}},              // qty straggler, no clock field
    {65'000,  {{"px", 33}, {"qty", 9}}},   // both
    {190'000, {{"px", 50}}},
    {130'000, {{"qty", 11}}},              // a later arrival at 130s: qty's now
    {20'000,  {{"px", 100}}},              // px straggler: 60s, 100s, 130s stay qty's
    {250'000, {{"px", 60}}},
  };
  return t;
}

} // namespace

// The acceptance case. Minute 1's bar is read as of 100s, where qty was
// written last; a px straggler at 20s must not replace that version with
// px's mean.
TEST(AsOfSharedBuiltin, ATwoFieldMeanOnTheFlatKeyEqualsTheFill) {
  util::Config cfg;   // flat keys: px and qty both write `mean`
  const std::vector<std::string> listen = {"qty", "mean"};
  const Bars live = run("mean", listen, sharedTicks(), cfg);
  const Bars fill = run("mean", listen, fillOrder(sharedTicks()), cfg);

  // The fill's minute-1 bar is qty's mean as of 100s: 1, 50, 3, 9, 4, 7.
  ASSERT_TRUE(fill.count(kT0Ms + 60'000));
  EXPECT_EQ(fill.at(kT0Ms + 60'000).value, (1.0 + 50 + 3 + 9 + 4 + 7) / 6.0);
  // Minute 2's bar is read as of 130s, which the later qty arrival owns.
  ASSERT_TRUE(fill.count(kT0Ms + 120'000));
  EXPECT_EQ(fill.at(kT0Ms + 120'000).value, (1.0 + 50 + 3 + 9 + 4 + 7 + 11) / 7.0);

  EXPECT_EQ(compare(live, fill), "");
}

// The smallest shape: one clock straggler whose recompute reaches a time the
// other field wrote last. Minute 1's bar is read as of 60s, where qty's sum
// (1 + 3) is the fill's answer; px's straggler at 45s must leave it.
TEST(AsOfSharedBuiltin, AClockStragglerLeavesTheOtherFieldsVersionAlone) {
  util::Config cfg;
  const std::vector<Tick> ticks = {
    {0,       {{"px", 10}, {"qty", 1}}},
    {60'000,  {{"px", 30}, {"qty", 3}}},   // qty last at 60s
    {130'000, {{"px", 40}}},
    {45'000,  {{"px", 50}}},
    {190'000, {{"px", 50}}},
  };
  const Bars live = run("sum", {"qty", "sum"}, ticks, cfg);
  const Bars fill = run("sum", {"qty", "sum"}, fillOrder(ticks), cfg);
  ASSERT_TRUE(fill.count(kT0Ms + 60'000));
  EXPECT_EQ(fill.at(kT0Ms + 60'000).value, 1.0 + 3);
  // Minute 2's bar, as of 130s (px's own): px's sum over 10, 50, 30, 40.
  ASSERT_TRUE(fill.count(kT0Ms + 120'000));
  EXPECT_EQ(fill.at(kT0Ms + 120'000).value, 10.0 + 50 + 30 + 40);
  EXPECT_EQ(compare(live, fill), "");
}

// The census (the ticket's "check every builtin"): every plain function in
// the registry, read from the flat key two fields share, from a namespaced
// key, and from a flat key only one field drives.
TEST(AsOfSharedBuiltin, EveryRegisteredFunctionEqualsTheFillAfterALateTick) {
  std::vector<std::string> names;
  FunctionMap::instance().forEach(
      [&names](const std::string& n, const Func& f) { if (f) names.push_back(n); });
  std::sort(names.begin(), names.end());
  ASSERT_GE(names.size(), 50u) << "the builtins are not registered";

  util::Config flat;
  util::Config byField;
  byField.atomicKeyNamespaceByField = true;
  util::Config flatShort;          // windows shorter than the history
  flatShort.taHistoryMax = 3;
  std::vector<Tick> pxOnly;
  for (const auto& [ms, f] : sharedTicks()) {
    auto it = f.find("px");
    if (it != f.end()) pxOnly.push_back({ms, {{"px", it->second}}});
  }

  std::size_t checked = 0;
  for (const auto& fn : names) {
    struct Case { const char* what; std::string key; std::vector<std::string> listen;
                  const std::vector<Tick>* ticks; const util::Config* cfg; };
    const Case cases[] = {
      {"flat key, two fields", fn, {"qty", fn}, &sharedTicks(), &flat},
      {"flat key, two fields, taHistoryMax 3", fn, {"qty", fn}, &sharedTicks(), &flatShort},
      {"namespaced, qty's key", "qty." + fn, {"qty", fn}, &sharedTicks(), &byField},
      {"namespaced, px's key", "px." + fn, {"qty", fn}, &sharedTicks(), &byField},
      {"flat key, one field", fn, {fn}, &pxOnly, &flat},
    };
    for (const Case& c : cases) {
      const Bars live = run(c.key, c.listen, *c.ticks, *c.cfg);
      const Bars fill = run(c.key, c.listen, fillOrder(*c.ticks), *c.cfg);
      EXPECT_FALSE(fill.empty()) << fn << " (" << c.what << "): the fill made no bars";
      EXPECT_EQ(compare(live, fill), "") << fn << " (" << c.what << ")";
      ++checked;
    }
  }
  EXPECT_EQ(checked, names.size() * 5);
}

// Review: a function that throws on some windows. In the fill a write that
// throws leaves the time's earlier write in force — this field's own earlier
// tick at that time, or another field's — so a recompute must fall back to
// the newest write there that does not throw, never erase it.
TEST(AsOfSharedBuiltin, AWriteThatThrowsLeavesTheTimesEarlierWriteAsInTheFill) {
  static std::atomic<int> n{0};
  const std::string fn = "enc1882_throws999_" + std::to_string(n++);   // ENC-1102
  FunctionMap::instance().registerFunction(fn, [](const std::vector<double>& w) {
    if (!w.empty() && w.back() == 999) throw std::runtime_error("999");
    double s = 0;
    for (double x : w) s += x;
    return s;
  });
  util::Config flat;
  util::Config byField;
  byField.atomicKeyNamespaceByField = true;
  struct Case { const char* what; std::vector<Tick> ticks; std::string key;
                const util::Config* cfg; double minute1; };
  const Case cases[] = {
    // qty arrives last at 60s but throws: px's own write at 60s stands, and
    // px's straggler at 45s changes it.
    {"the other field's later write threw",
     {{0, {{"px", 10}, {"qty", 1}}}, {60'000, {{"px", 20}}}, {60'000, {{"qty", 999}}},
      {130'000, {{"px", 40}}}, {45'000, {{"px", 5}}}, {190'000, {{"px", 50}}}},
     fn, &flat, 10.0 + 5 + 20},
    // px's own later write at 60s threw: qty's earlier write stands.
    {"this field's later write threw, another field's stands",
     {{0, {{"px", 10}, {"qty", 1}}}, {60'000, {{"qty", 3}}}, {60'000, {{"px", 999}}},
      {130'000, {{"px", 40}}}, {45'000, {{"px", 5}}}, {190'000, {{"px", 50}}}},
     fn, &flat, 1.0 + 3},
    // One field: the earlier tick at 60s stands.
    {"one field, its later write threw",
     {{0, {{"px", 10}}}, {60'000, {{"px", 20}}}, {60'000, {{"px", 999}}},
      {130'000, {{"px", 40}}}, {45'000, {{"px", 5}}}, {190'000, {{"px", 50}}}},
     "px." + fn, &byField, 10.0 + 5 + 20},
  };
  for (const Case& c : cases) {
    const Bars live = run(c.key, {"qty", fn}, c.ticks, *c.cfg);
    const Bars fill = run(c.key, {"qty", fn}, fillOrder(c.ticks), *c.cfg);
    ASSERT_TRUE(fill.count(kT0Ms + 60'000)) << c.what;
    EXPECT_EQ(fill.at(kT0Ms + 60'000).value, c.minute1) << c.what;
    EXPECT_EQ(compare(live, fill), "") << c.what;
  }
}

// Review: every write at a straggler's own time throws, so the recompute
// leaves that time with no value (as the fill does) — but the windows of the
// later times did change, and the bars after it must still re-sample. The
// store remembers the emptied time (`noValueAt`) for `asOfChangedUntil`.
TEST(AsOfSharedBuiltin, AStragglerWhoseOwnTimeThrowsStillReFiresTheBarsAfterIt) {
  static std::atomic<int> n{0};
  const std::string fn = "enc1882_throwsLast999_" + std::to_string(n++);   // ENC-1102
  FunctionMap::instance().registerFunction(fn, [](const std::vector<double>& w) {
    if (!w.empty() && w.back() == 999) throw std::runtime_error("999");
    double s = 0;
    for (double x : w) s += x;
    return s;
  });
  util::Config cfg;
  cfg.taHistoryMax = 4;
  const std::vector<Tick> ticks = {
    {20'000,  {{"z", 3}}},
    {80'000,  {{"z", 5}}},
    {90'000,  {{"z", 999}}},
    {120'000, {{"px", 1}, {"z", 999}}},
    {120'000, {{"z", 5}}},                 // minute 2's bar: z's sum as of 120s
    {230'000, {{"px", 3}, {"z", 11}}},
    {90'000,  {{"z", 999}}},               // a straggler whose own write throws
    {670'000, {{"px", 1}}},
  };
  const Bars live = run(fn, {"z", fn}, ticks, cfg);
  const Bars fill = run(fn, {"z", fn}, fillOrder(ticks), cfg);
  ASSERT_TRUE(fill.count(kT0Ms + 120'000));
  EXPECT_EQ(fill.at(kT0Ms + 120'000).value, 999.0 + 999 + 999 + 5);
  EXPECT_EQ(compare(live, fill), "");
}

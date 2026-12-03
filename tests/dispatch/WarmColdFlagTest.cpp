// ENC-1839 (chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-p, M4).
//
// THE PER-BUCKET WARM/COLD FLAG. Every value carries `StreamValue::warm`: raw
// values are warm, a window's first bucket is cold, a history node emits cold
// until its whole declared history was built from warm inputs, a join is warm
// only when every value it joined is, and a pass-through keeps its input's bit.
//
// Each shape below is run twice through a real pool-less Dispatcher:
//   * LIVE: from the first tick (a run started long before the region);
//   * FILL: from the region's lower edge x0 minus the walk's planned span,
//     WIDENED BACKWARD by whole windows while any output at or after x0 is
//     cold or the warm-up ledger is not satisfied at x0 — the region
//     evaluator's loop (krn-data ENC-1774 / ENC-1901), driven here directly.
// The fill's warm outputs at or after x0 must be byte-identical to live's
// (doubles compared by their exact bits), every live output there must be
// warm, and the fill must emit no cold output there. The NEGATIVE CONTROL is
// the unwidened first attempt: for every chained-history shape it holds a
// cold output at or after x0 whose value differs from live, so the flag is
// what made the widened fill exact, not luck.
//
// These are the shapes ENC-1764 refused as chained history (its interim M4
// rule): Worker→Worker, window→Worker, Worker→window, and the window→Pack
// trees ENC-1792 found every manifest view to be (the default 1-minute OHLC
// tree, and the minimal keyed Pack of one field over a window).

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/Expr.hpp"
#include "krn/nodes/Aggregate.hpp"
#include "krn/nodes/Filter.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Switch.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <cstdio>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

// The event type the ticks carry: the default, or the test computer's.
std::string gEventType = Event{}.type;

// An event computer that needs history: the mean of the last kAvgN `px`
// values, delivered through `notifyListeners` as `avgN` on every tick — a
// partial-history mean before kAvgN ticks, like a market SMA. It declares
// that count, as a plugin's computer does.
constexpr std::size_t kAvgN = 50;
constexpr const char* kAvgType = "warmcold.tick";
class AvgComputer final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kAvgType; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    win_.push_back(px);
    if (win_.size() > kAvgN) win_.pop_front();
    double s = 0;
    for (double x : win_) s += x;
    ctx.setAt(symbol, "avgN", s / static_cast<double>(win_.size()));
    if (ctx.dispatcher)
      ctx.dispatcher->notifyListeners(symbol, "avgN", s / static_cast<double>(win_.size()));
  }
private:
  std::deque<double> win_;
};

// Each test runs with no event computer registered (or only its own): the
// computers' declared warm-up gates every derived and pulled value.
class WarmColdFlag : public ::testing::Test {
protected:
  WarmColdFlag() : saved_(engine::EventComputerRegistry::exchangeForTest({})) {}
  ~WarmColdFlag() override {
    engine::EventComputerRegistry::exchangeForTest(std::move(saved_));
    gEventType = Event{}.type;
  }
  void registerAvg() {
    engine::HistoryDepth d;
    d.count = kAvgN;
    engine::EventComputerRegistry::registerFactory(
        kAvgType, "warmcold.avg",
        engine::EventComputerRegistry::Factory{
            [](const util::Config&) { return std::make_unique<AvgComputer>(); }},
        engine::ComponentFillFn{[d](const util::Config&) {
          return engine::FillDeclaration::replayableWith(d).writingAsOf();
        }});
    gEventType = kAvgType;
  }
private:
  engine::EventComputerRegistry::Table saved_;
};

// The exact bits of a value, so "equal" means byte-identical.
std::string bits(const ArgType& v) {
  char buf[64];
  if (const double* d = std::get_if<double>(&v)) {
    std::snprintf(buf, sizeof buf, "%a", *d);
    return buf;
  }
  if (const int* i = std::get_if<int>(&v)) return "i" + std::to_string(*i);
  if (const bool* b = std::get_if<bool>(&v)) return *b ? "true" : "false";
  if (const auto* vec = std::get_if<std::vector<double>>(&v)) {
    std::string s = "[";
    for (double x : *vec) {
      std::snprintf(buf, sizeof buf, "%a,", x);
      s += buf;
    }
    return s + "]";
  }
  if (const Record* r = std::get_if<Record>(&v)) {
    std::string s = "{";
    for (const auto& f : r->fields) s += f.name + "=" + bits(f.value.value) + ";";
    return s + "}";
  }
  return "?";
}

struct Out {
  std::int64_t bucketStartMs{0};
  std::int64_t eventTimeNs{0};
  std::string  value;
  bool         warm{false};
  // Where the output lies in the region: its bucket, or its event time when
  // it is unkeyed.
  std::int64_t at() const { return bucketStartMs != 0 ? bucketStartMs : eventTimeNs / kMsNs; }
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    out_.push_back(Out{sv.bucketStartMs, sv.eventTimeNs, bits(sv.value), sv.warm});
  }
  void shutdown() noexcept override {}
  std::vector<Out> out() const {
    std::lock_guard<std::mutex> lk(mx_);
    return out_;
  }
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

// A deterministic, non-monotone price, distinct per tick.
double priceAt(std::int64_t i) {
  return 100.0 + static_cast<double>((i * 37) % 101) + 0.25 * static_cast<double>(i % 7);
}

struct Run {
  std::vector<Out> outs;
  bool ledgerSatisfiedAtX0{false};
  bool ledgerSatisfiedAtEnd{false};   // ENC-1902: read after the last record
};

// The fields of tick `i` (by default `px` = priceAt(i)).
using Payload = std::function<void(rapidjson::Document&, std::size_t i)>;
void defaultPayload(rapidjson::Document& d, std::size_t i) {
  d.AddMember("px", priceAt(static_cast<std::int64_t>(i)), d.GetAllocator());
}

// One pool-less evaluation of `json` over the ticks at `ts` (ms offsets from
// kT0Ms) with offset >= `fromMs`. The warm-up ledger is read just before the
// first tick at or after `x0Ms`, and again after the last tick, as the region
// evaluator reads it (ENC-1902).
Run replay(const std::string& json, const std::vector<std::int64_t>& ts, std::int64_t fromMs,
           std::int64_t x0Ms, const Payload& fields = defaultPayload) {
  Run run;
  util::Config cfg;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  auto ledger = std::make_shared<engine::WarmupLedger>(cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  deps.warmup     = ledger;

  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain = tree::buildForRequest(d, deps, sink);

  bool checked = false;
  for (std::size_t i = 0; i < ts.size(); ++i) {
    const std::int64_t t = ts[i];
    if (t < fromMs) continue;
    if (!checked && t >= x0Ms) {
      run.ledgerSatisfiedAtX0 = ledger->status().satisfied();
      checked = true;
    }
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    fields(*payload, i);
    Event ev;
    ev.symbol      = "BTC";
    ev.type        = gEventType;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * kMsNs;
    disp.onTick(ev);
  }
  if (!checked) run.ledgerSatisfiedAtX0 = ledger->status().satisfied();
  run.ledgerSatisfiedAtEnd = ledger->status().satisfied();
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  run.outs = sink->out();
  return run;
}

bool warmFrom(const Run& r, std::int64_t x0Ms) {
  if (!r.ledgerSatisfiedAtX0 || !r.ledgerSatisfiedAtEnd) return false;
  for (const Out& o : r.outs)
    if (o.at() >= kT0Ms + x0Ms && !o.warm) return false;
  return true;
}

// Per output position at or after x0: the newest view (a re-sent bucket
// replaces), or for unkeyed outputs the whole sequence.
std::map<std::int64_t, std::vector<std::string>> view(const std::vector<Out>& outs,
                                                      std::int64_t x0Ms, bool warmOnly) {
  std::map<std::int64_t, std::vector<std::string>> m;
  for (const Out& o : outs) {
    if (o.at() < kT0Ms + x0Ms) continue;
    if (warmOnly && !o.warm) continue;
    const std::string s = std::to_string(o.eventTimeNs) + ":" + o.value;
    if (o.bucketStartMs != 0) m[o.at()] = {s};
    else m[o.at()].push_back(s);
  }
  return m;
}

struct Verdict {
  int widenings{0};
  Run first;   // the unwidened attempt (the negative control)
  Run fill;    // the widened one
  Run live;
};

// The region evaluator's loop, driven directly: start at x0 minus the walk's
// planned span, widen back by `windowMs` while anything at x0 or later is cold.
Verdict fillAndLive(const std::string& json, const std::vector<std::int64_t>& ts,
                    std::int64_t x0Ms, std::int64_t windowMs,
                    const Payload& fields = defaultPayload) {
  Verdict v;
  rapidjson::Document d;
  d.Parse(json.c_str());
  const auto fa = engine::analyzeFill(d, util::Config{});
  EXPECT_TRUE(fa.fillable()) << json << "\n" << (fa.refusals.empty() ? "" : fa.refusals[0].reason);
  std::int64_t start = x0Ms - fa.warmup.spanNs / kMsNs;
  v.first = replay(json, ts, start, x0Ms, fields);
  v.fill = v.first;
  while (!warmFrom(v.fill, x0Ms) && start > ts.front()) {
    start -= windowMs;
    ++v.widenings;
    v.fill = replay(json, ts, start, x0Ms, fields);
  }
  v.live = replay(json, ts, ts.front(), x0Ms, fields);
  return v;
}

void expectExact(const Verdict& v, std::int64_t x0Ms) {
  ASSERT_TRUE(warmFrom(v.fill, x0Ms)) << "the data ran out before the tree warmed";
  for (const Out& o : v.live.outs)
    if (o.at() >= kT0Ms + x0Ms) {
      ASSERT_TRUE(o.warm) << "a live output at or after x0 is cold: " << o.value;
    }
  const auto live = view(v.live.outs, x0Ms, /*warmOnly=*/false);
  const auto fill = view(v.fill.outs, x0Ms, /*warmOnly=*/true);
  ASSERT_GE(live.size(), 3u);
  EXPECT_EQ(fill, live);
}

// The negative control: the unwidened fill is cold at or after x0, and a cold
// value there differs from live's.
void expectFirstAttemptColdAndWrong(const Verdict& v, std::int64_t x0Ms) {
  EXPECT_FALSE(warmFrom(v.first, x0Ms));
  EXPECT_GE(v.widenings, 1);
  // The bit itself, not only the ledger, marks it: some output at or after x0
  // is cold.
  bool coldOutput = false;
  for (const Out& o : v.first.outs)
    if (o.at() >= kT0Ms + x0Ms && !o.warm) coldOutput = true;
  EXPECT_TRUE(coldOutput) << "only the ledger saw the cold start";
  const auto live = view(v.live.outs, x0Ms, false);
  const auto first = view(v.first.outs, x0Ms, false);
  EXPECT_NE(first, live) << "the cold outputs equal live: this shape proves nothing";
}

std::vector<std::int64_t> every(std::int64_t stepMs, std::int64_t n) {
  std::vector<std::int64_t> ts;
  for (std::int64_t i = 0; i < n; ++i) ts.push_back(i * stepMs);
  return ts;
}

std::string req(const std::string& pipeline, const char* emit = nullptr) {
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px",)") +
         (emit ? std::string(R"("emit":")") + emit + "\"," : std::string()) +
         R"("pipeline":)" + pipeline + "}";
}

const std::string kWorker = R"({"type":"Worker","fn":"mean"})";
const std::string kWin    = R"({"type":"TumblingWindow","periodMs":60000})";
const std::string kLast   = R"({"type":"VectorReducer","fn":"last"})";
const std::string kMean   = R"({"type":"VectorReducer","fn":"mean"})";

} // namespace

// Worker after Worker: the second Worker's window holds the first's cold
// partial-window means until they age out, so it warms only after ~2000 values.
TEST_F(WarmColdFlag, WorkerThenWorkerFillsExactly) {
  const auto ts = every(1'000, 6'000);           // a tick a second
  const std::int64_t x0 = 4'000 * 1'000;
  const auto v = fillAndLive(req("[" + kWorker + "," + kWorker + "]"), ts, x0, 500'000);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// Window then Worker: the window's first bucket may be partial, so the Worker
// counts it cold until it leaves its 1000-bucket window.
TEST_F(WarmColdFlag, WindowThenWorkerFillsExactly) {
  const auto ts = every(20'000, 3 * 1'400);      // three ticks a minute
  const std::int64_t x0 = 1'200 * kMinMs;
  const auto v = fillAndLive(req("[" + kWin + "," + kLast + "," + kWorker + "]"), ts, x0,
                             100 * kMinMs);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// Worker then window: the window's buckets are cold while the Worker is.
TEST_F(WarmColdFlag, WorkerThenWindowFillsExactly) {
  const auto ts = every(1'000, 3'000);
  const std::int64_t x0 = 2'000 * 1'000;
  const auto v = fillAndLive(req("[" + kWorker + "," + kWin + "," + kMean + "]"), ts, x0,
                             300'000);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// ENC-1792's default 1-minute OHLC tree: a window, then a Pack of four fields,
// onBucketClose. Fillable now, exact, and warm at the first attempt: its span
// plans the warm-up whole, so no widening is needed.
TEST_F(WarmColdFlag, DefaultOhlcTreeFillsExactlyWithoutWidening) {
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px","emit":"onBucketClose",
    "pipeline":[{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":60000}},
    "body":{"type":"Pack","fields":{
      "o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},
      "h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},
      "l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},
      "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}]})";
  const auto ts = every(7'000, 2'000);
  const std::int64_t x0 = 100 * kMinMs;
  const auto v = fillAndLive(tree, ts, x0, 60 * kMinMs);
  expectExact(v, x0);
  EXPECT_EQ(v.widenings, 0);
  // The first bucket the fill replayed is cold; it lies before x0.
  ASSERT_FALSE(v.first.outs.empty());
  EXPECT_FALSE(v.first.outs.front().warm);
  EXPECT_LT(v.first.outs.front().at(), kT0Ms + x0);
}

// ENC-1792's minimal keyed record tree: a Pack of one field over a window.
TEST_F(WarmColdFlag, PackOfOneFieldOverAWindowFillsExactly) {
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px","emit":"onBucketClose",
    "pipeline":[{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":300000}},
    "body":{"type":"Pack","fields":{
      "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}]})";
  const auto ts = every(13'000, 3'000);
  const std::int64_t x0 = 300 * kMinMs;
  const auto v = fillAndLive(tree, ts, x0, 60 * kMinMs);
  expectExact(v, x0);
  EXPECT_EQ(v.widenings, 0);
}

// A region that starts right after a gap: the first bucket the fill sees is
// the region's own, and a window cannot tell it is whole, so it is cold and
// the fill widens past the gap. Conservative, never wrong.
TEST_F(WarmColdFlag, FirstBucketAfterAGapIsColdAndTheFillWidens) {
  std::vector<std::int64_t> ts;
  for (std::int64_t t = 0; t < 60 * kMinMs; t += 7'000) ts.push_back(t);
  for (std::int64_t t = 180 * kMinMs; t < 240 * kMinMs; t += 7'000) ts.push_back(t);
  const std::string tree = req("[" + kWin + "," + kLast + "]");
  const std::int64_t x0 = 180 * kMinMs;
  const auto v = fillAndLive(tree, ts, x0, 60 * kMinMs);
  expectExact(v, x0);
  EXPECT_GE(v.widenings, 1);
}

// The walk: the shapes ENC-1764 refused as chained history are fillable now,
// because every history node carries the flag (GroupSplit over history,
// Aggregate and Filter/Switch beside history too since ENC-1902, below).
TEST_F(WarmColdFlag, WalkAcceptsChainedHistoryThatCarriesTheFlag) {
  for (const std::string& p :
       {"[" + kWorker + "," + kWorker + "]", "[" + kWin + "," + kLast + "," + kWorker + "]",
        "[" + kWorker + "," + kWin + "," + kMean + "]"}) {
    rapidjson::Document d;
    d.Parse(req(p).c_str());
    const auto fa = engine::analyzeFill(d, util::Config{});
    EXPECT_TRUE(fa.fillable()) << p;
  }
}

// A replay that starts part-way through a bucket: that bucket holds only part
// of live's values, so it is cold, and its value differs from live's. The
// next bucket lies wholly after the start and is warm and exact.
TEST_F(WarmColdFlag, AWindowsPartialFirstBucketIsColdAndDiffers) {
  const auto ts = every(5'000, 200);
  const std::string tree = req("[" + kWin + "," + kMean + "]");
  const std::int64_t mid = 2 * kMinMs + 30'000;   // half-way through bucket 2
  const auto live = replay(tree, ts, 0, 0);
  const auto fill = replay(tree, ts, mid, 0);
  ASSERT_GE(fill.outs.size(), 3u);
  EXPECT_FALSE(fill.outs[0].warm);
  EXPECT_EQ(fill.outs[0].bucketStartMs, kT0Ms + 2 * kMinMs);
  const auto liveAll = view(live.outs, 0, false);
  ASSERT_TRUE(liveAll.count(fill.outs[0].at()));
  EXPECT_NE(liveAll.at(fill.outs[0].at()).front(),
            std::to_string(fill.outs[0].eventTimeNs) + ":" + fill.outs[0].value)
      << "the partial bucket happens to equal live's: this case proves nothing";
  EXPECT_TRUE(fill.outs[1].warm);
  EXPECT_EQ(view(fill.outs, 3 * kMinMs, true), view(live.outs, 3 * kMinMs, false));
}

// A BucketTime clock with a pulled sample: the pulse carries the bucket's bit
// (its first bucket cold), and the AtomicAccessor carries the pulse's.
TEST_F(WarmColdFlag, BucketTimeWithAPulledSampleFillsExactly) {
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":0,
              "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})";
  const auto ts = every(7'000, 2'000);
  const std::int64_t x0 = 100 * kMinMs;
  const auto v = fillAndLive(tree, ts, x0, 60 * kMinMs);
  expectExact(v, x0);
  ASSERT_FALSE(v.first.outs.empty());
  EXPECT_FALSE(v.first.outs.front().warm);
}

// An event computer's partial-history values (a mean of fewer than its
// declared kAvgN ticks) are cold, so a Worker fed by them is not filled from
// them: live and the widened fill agree, and the unwidened fill is cold.
TEST_F(WarmColdFlag, AComputersWarmUpValuesAreColdDownstream) {
  registerAvg();
  const std::string tree =
      R"({"key":1,"streamKey":"BTC","field":"avgN","pipeline":[{"type":"Worker","fn":"mean"}]})";
  const auto ts = every(1'000, 2'500);
  const std::int64_t x0 = 1'500 * 1'000;
  const auto v = fillAndLive(tree, ts, x0, 200'000);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// The same for a pulled read of a computer's key under a clock.
TEST_F(WarmColdFlag, APulledComputerKeyIsColdUntilTheComputerIsWarm) {
  registerAvg();
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":0,
              "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"avgN"}}})";
  const auto ts = every(20'000, 600);   // three a minute: kAvgN ticks is ~17 min
  const std::int64_t x0 = 60 * kMinMs;  // the fill starts one minute before
  const auto v = fillAndLive(tree, ts, x0, 30 * kMinMs);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// ---------------------------------------------------------------------------
// ENC-1902 — the second slice: the three shapes ENC-1839 still refused.

namespace {

// Ticks a second apart. Tick `i`'s px: 10 before `p`, 0 from `p` to `q`, 10
// from `q` on. A Worker's mean over it is positive while its window still
// reaches before `p`, zero for a while, positive again from `q`.
Payload stepPx(std::int64_t p, std::int64_t q) {
  return [p, q](rapidjson::Document& d, std::size_t i) {
    const auto s = static_cast<std::int64_t>(i);
    d.AddMember("px", (s < p || s >= q) ? 10.0 : 0.0, d.GetAllocator());
  };
}

const std::string kPositive = R"({"op":"gt","args":[{"ref":"value"},0]})";

} // namespace

// SHAPE 3, Filter in a tree that holds history: Worker → Filter(value > 0)
// → 1-minute window → mean. The unwidened fill's Worker is cold and its
// values are dropped where live's pass; widened past its warm-up, exact.
TEST_F(WarmColdFlag, FilterBetweenAWorkerAndAWindowFillsExactly) {
  const std::int64_t x0s = 33 * 60;   // a minute boundary
  const std::int64_t p = x0s - 60, q = x0s + 940;
  const auto ts = every(1'000, 3'600);
  const std::string tree = req("[" + kWorker + R"(,{"type":"Filter","when":)" + kPositive +
                               "}," + kWin + "," + kMean + "]");
  const auto v = fillAndLive(tree, ts, x0s * 1'000, 300'000, stepPx(p, q));
  expectExact(v, x0s * 1'000);
  expectFirstAttemptColdAndWrong(v, x0s * 1'000);
}

// The same for a Switch: one case (value > 0 → case 0); a value <= 0 selects
// index 1, which has no case and no default: dropped.
TEST_F(WarmColdFlag, SwitchBetweenAWorkerAndAWindowFillsExactly) {
  const std::int64_t x0s = 33 * 60;
  const std::int64_t p = x0s - 60, q = x0s + 940;
  const auto ts = every(1'000, 3'600);
  const std::string sw = R"({"type":"Switch","select":{"op":"lte","args":[{"ref":"value"},0]},
      "cases":[{"type":"Chain","stages":[)" + kWin + "," + kMean + "]}]}";
  const std::string tree = req("[" + kWorker + "," + sw + "]");
  const auto v = fillAndLive(tree, ts, x0s * 1'000, 300'000, stepPx(p, q));
  expectExact(v, x0s * 1'000);
  expectFirstAttemptColdAndWrong(v, x0s * 1'000);
}

namespace {
// Tee{raw value, Chain[Worker, <dropper>]} → Worker(mean): the last Worker
// takes the raw values (always warm) and whatever the dropper passes.
std::string teeIntoWorker(const std::string& dropper) {
  return req(R"([{"type":"Tee","outputs":[{"type":"Expr","expr":{"ref":"value"}},
      {"type":"Chain","stages":[)" + kWorker + "," + dropper + "]}]}," + kWorker + "]");
}
const std::string kSwitchPositive =
    R"({"type":"Switch","select":{"op":"lte","args":[{"ref":"value"},0]},
        "cases":[{"type":"Expr","expr":{"ref":"value"}}]})";

// THE SILENCE ONLY THE MARK CAN SHOW. A replay started at p: the first
// Worker's 1000 cold means are 0 and dropped, where live's (reaching back
// before p) are positive and pass; it warms with mean 0 (dropped by both) and
// from q = p + 1000 both pass the same warm values. Meanwhile the last Worker
// took 1000 raw values — all warm — so without a mark it is full and warm by
// q, while live's window holds the first Worker's values that the replay
// dropped. At x0 = q + 10 the ledger has nothing pending (q passed), so the
// value passed at q, marked cold, is the only thing that keeps the last
// Worker cold. Returns the replay from p.
Run silenceOnlyTheMarkShows(const std::string& dropper, Verdict* v) {
  const std::int64_t p = 2'000, q = p + 1'000, x0s = q + 10;
  const auto ts = every(1'000, x0s + 2'000);
  const std::string tree = teeIntoWorker(dropper);
  *v = fillAndLive(tree, ts, x0s * 1'000, (x0s - p) * 1'000, stepPx(p, q));
  return replay(tree, ts, p * 1'000, x0s * 1'000, stepPx(p, q));
}
} // namespace

// Filter, with a Tee merging another branch downstream: the case the review
// of ENC-1839 found (wrong-but-warm), now cold until widened, then exact.
TEST_F(WarmColdFlag, FilterSilenceBesideAMergedBranchIsMarkedCold) {
  Verdict v;
  const ::Run fromP =
      silenceOnlyTheMarkShows(R"({"type":"Filter","when":)" + kPositive + "}", &v);
  const std::int64_t x0 = 3'010 * 1'000;
  EXPECT_FALSE(warmFrom(fromP, x0)) << "a dropped cold value left the merge warm";
  EXPECT_NE(view(fromP.outs, x0, false), view(v.live.outs, x0, false))
      << "the replay from p equals live: this shape proves nothing";
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

TEST_F(WarmColdFlag, SwitchSilenceBesideAMergedBranchIsMarkedCold) {
  Verdict v;
  const ::Run fromP = silenceOnlyTheMarkShows(kSwitchPositive, &v);
  const std::int64_t x0 = 3'010 * 1'000;
  EXPECT_FALSE(warmFrom(fromP, x0)) << "a routed-away cold value left the merge warm";
  EXPECT_NE(view(fromP.outs, x0, false), view(v.live.outs, x0, false));
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// After the ledger has read a dropper as satisfied, a later cold drop holds
// it unsatisfied for the rest of the replay, even once a value passes (the
// mark may land after warm outputs of a merged branch; only the end read can
// catch those). Before any satisfied read, a pass clears it.
TEST_F(WarmColdFlag, ADropperHoldsTheLedgerOnceReadSatisfied) {
  rapidjson::Document pred;
  pred.Parse(kPositive.c_str());
  auto sink = std::make_shared<Sink>();
  const StreamValue coldZero{"BTC", 0.0, 0, 1 * kMsNs, 0, {}, false};
  const StreamValue warmOne{"BTC", 1.0, 0, 2 * kMsNs, 0, {}, true};
  {
    Filter f(expr::compile(pred), sink);
    f.onValue(coldZero);                       // dropped cold: pending
    EXPECT_EQ(f.warmupSatisfied(), std::optional<bool>(false));
    f.onValue(warmOne);                        // passed, marked cold
    EXPECT_EQ(f.warmupSatisfied(), std::optional<bool>(true));
    ASSERT_EQ(sink->out().size(), 1u);
    EXPECT_FALSE(sink->out()[0].warm);
  }
  {
    Filter f(expr::compile(pred), sink);
    EXPECT_EQ(f.warmupSatisfied(), std::optional<bool>(true));   // the read
    f.onValue(coldZero);
    f.onValue(warmOne);
    EXPECT_EQ(f.warmupSatisfied(), std::optional<bool>(false));
  }
  {
    rapidjson::Document sel;
    sel.Parse(R"({"op":"lte","args":[{"ref":"value"},0]})");
    Switch s(expr::compile(sel), {sink}, nullptr);
    EXPECT_EQ(s.warmupSatisfied(), std::optional<bool>(true));   // the read
    s.onValue(coldZero);                       // index 1: no case, dropped
    s.onValue(warmOne);                        // case 0, marked cold
    EXPECT_EQ(s.warmupSatisfied(), std::optional<bool>(false));
  }
}

// A cold value dropped with nothing passed after it can mark nothing: only
// the ledger, read after the replay's last record, sees it.
TEST_F(WarmColdFlag, AnUnmarkedSilenceHoldsTheLedgerAtTheEnd) {
  const auto ts = every(1'000, 400);
  // Every value is 10: a Worker's partial means are 10 too, but cold. The
  // filter drops everything (value > 100 never holds).
  const std::string tree = req("[" + kWorker +
      R"(,{"type":"Filter","when":{"op":"gt","args":[{"ref":"value"},100]}}])");
  const auto r = replay(tree, ts, 0, 10 * 1'000, stepPx(-1, 0));
  EXPECT_TRUE(r.outs.empty());
  EXPECT_FALSE(r.ledgerSatisfiedAtEnd) << "a dropped cold value left no trace";
}

// SHAPE 1, Aggregate with alternating inputs. Ticks alternate `pa`, `pb`,
// with an extra `pa` every 41 ticks. Live pairs each pa with the pb after
// it; a replay that starts on a pb pairs it with the NEXT pa — out of phase,
// and it stays so until a repeated pa leaves "pa filled" whatever the start.
// The join proves that from the data and emits cold until then.
TEST_F(WarmColdFlag, AggregateWithAlternatingInputsFillsExactly) {
  const auto alt = [](rapidjson::Document& d, std::size_t i) {
    const bool a = (i % 41 == 39) || (i % 2 == 0);
    d.AddMember(rapidjson::StringRef(a ? "pa" : "pb"), priceAt(static_cast<std::int64_t>(i)),
                d.GetAllocator());
  };
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"pa",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Listener","field":"pa"},{"type":"Listener","field":"pb"}]}})";
  const auto ts = every(1'000, 3'000);
  const std::int64_t x0 = 2'001 * 1'000;   // a pb tick, out of phase
  const auto v = fillAndLive(tree, ts, x0, 300'000, alt);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// Strictly alternating inputs never prove the phase: a replay cannot tell
// which pa live paired a pb with, so it never emits warm (answered as no
// data), whatever it starts from — never a guess.
TEST_F(WarmColdFlag, AggregateThatNeverProvesItsPhaseStaysCold) {
  const auto alt = [](rapidjson::Document& d, std::size_t i) {
    d.AddMember(rapidjson::StringRef(i % 2 == 0 ? "pa" : "pb"),
                priceAt(static_cast<std::int64_t>(i)), d.GetAllocator());
  };
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"pa",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Listener","field":"pa"},{"type":"Listener","field":"pb"}]}})";
  const auto ts = every(1'000, 400);
  const auto r = replay(tree, ts, 101 * 1'000, 200 * 1'000, alt);
  ASSERT_FALSE(r.outs.empty());
  for (const Out& o : r.outs) EXPECT_FALSE(o.warm);
  EXPECT_FALSE(r.ledgerSatisfiedAtX0);
}

namespace {
// The independent review's counterexamples (ENC-1902): a Filter on one
// Aggregate input, behind a warming Worker. Before S the inputs strictly
// alternate; S and S+1 are both `pa`, which proves the barrier's phase;
// after that they alternate again. `paAt(i)` gives the `pa` value.
std::string filteredJoin() {
  return R"({"key":1,"streamKey":"BTC","field":"pa",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Chain","stages":[{"type":"Listener","field":"pa"},{"type":"Worker","fn":"mean"},
        {"type":"Filter","when":{"op":"gt","args":[{"ref":"value"},5]}}]},
      {"type":"Listener","field":"pb"}]}})";
}
Payload alternatingAround(std::int64_t S, std::function<double(std::int64_t)> paAt) {
  return [S, paAt](rapidjson::Document& d, std::size_t ui) {
    const auto i = static_cast<std::int64_t>(ui);
    const bool a = i < S ? (i % 2 == 0) : (i == S || (i - S) % 2 == 1);
    if (a) d.AddMember("pa", paAt(i), d.GetAllocator());
    else   d.AddMember("pb", priceAt(i), d.GetAllocator());
  };
}
// Never warm-and-wrong: every warm fill output at or after x0 is live's, and
// here, where the phase can never be proven again after the cold values,
// there is none — the region is answered as no data.
void expectNoWarmGuess(const Verdict& v, std::int64_t x0Ms) {
  EXPECT_FALSE(warmFrom(v.fill, x0Ms));
  const auto live = view(v.live.outs, x0Ms, false);
  for (const auto& [at, vals] : view(v.fill.outs, x0Ms, true)) {
    ASSERT_TRUE(live.count(at)) << "a warm output live does not have, at " << at;
    EXPECT_EQ(vals, live.at(at)) << "a warm output that differs from live, at " << at;
  }
}
} // namespace

// A cold value that PASSES the Filter where live's warm one is dropped is an
// extra value at the join: the barrier must not stay "proven".
TEST_F(WarmColdFlag, AColdValuePassedIntoAnAggregateForgetsItsPhase) {
  const std::int64_t S = 1'200;
  const auto v = fillAndLive(filteredJoin(), every(1'000, S + 3'000), (S + 2'400) * 1'000,
                             1'200'000,
                             alternatingAround(S, [S](std::int64_t i) { return i >= S ? 10.0 : 0.0; }));
  expectNoWarmGuess(v, (S + 2'400) * 1'000);
}

// A cold value DROPPED where live passes it: its silence mark reaches the
// join as a cold value, and the join must prove its phase again.
TEST_F(WarmColdFlag, AColdValueDroppedBeforeAnAggregateForgetsItsPhase) {
  const std::int64_t S = 1'200;
  const auto v = fillAndLive(
      filteredJoin(), every(1'000, S + 3'000), (S + 2'400) * 1'000, 1'200'000,
      alternatingAround(S, [S](std::int64_t i) {
        return (i == S + 3 || i == S + 5 || i == S + 7) ? 0.0 : 10.0;
      }));
  expectNoWarmGuess(v, (S + 2'400) * 1'000);
}

// The barrier's rules, on the node itself. From an unknown start: B is a
// silence (live, had it A filled, completed here); B again proves the phase
// ("B filled"); A completes — on warm values, every candidate completing, but
// it carries the silence, so it goes out cold. The next tuple is warm. Before
// the phase is proven nothing is warm, and the ledger answers accordingly.
TEST_F(WarmColdFlag, AggregateMarksASilenceOnTheNextCompletion) {
  auto sink = std::make_shared<Sink>();
  Aggregate agg(2, sink);
  auto val = [](double x, std::int64_t ms) {
    return StreamValue{"BTC", x, 0, ms * kMsNs, 0, {}, true};
  };
  agg.onPortValue(1, val(1, 1));   // B: a possible completion missed
  EXPECT_EQ(agg.warmupSatisfied(), std::optional<bool>(false));
  agg.onPortValue(1, val(2, 2));   // B: the phase is proven
  EXPECT_EQ(agg.warmupSatisfied(), std::optional<bool>(false));   // the silence
  agg.onPortValue(0, val(3, 3));   // A: completes, carrying the silence
  agg.onPortValue(1, val(4, 4));
  agg.onPortValue(0, val(5, 5));   // completes, warm
  EXPECT_EQ(agg.warmupSatisfied(), std::optional<bool>(true));
  const auto outs = sink->out();
  ASSERT_EQ(outs.size(), 4u);   // two tuples, two members each
  EXPECT_FALSE(outs[0].warm);
  EXPECT_FALSE(outs[1].warm);
  EXPECT_TRUE(outs[2].warm);
  EXPECT_TRUE(outs[3].warm);

  // The same values after the ledger read the join as satisfied (nothing
  // held yet): the silence holds the ledger for the rest of the replay.
  Aggregate read(2, std::make_shared<Sink>());
  EXPECT_EQ(read.warmupSatisfied(), std::optional<bool>(true));
  for (auto [port, x] : {std::pair{1, 1}, {1, 2}, {0, 3}, {1, 4}, {0, 5}})
    read.onPortValue(static_cast<std::size_t>(port), val(x, x));
  EXPECT_EQ(read.warmupSatisfied(), std::optional<bool>(false));
}

// SHAPE 2, GroupSplit over a Worker (the ticket's named shape): the child is
// built inside the replay and warms on its own flag.
TEST_F(WarmColdFlag, GroupSplitOverAWorkerFillsExactly) {
  const auto ts = every(1'000, 6'000);
  const std::int64_t x0 = 4'000 * 1'000;
  const std::string gs = R"({"type":"GroupSplit","child":{"type":"Worker","fn":"mean"}})";
  const auto v = fillAndLive(req("[" + kWorker + "," + gs + "]"), ts, x0, 500'000);
  expectExact(v, x0);
  expectFirstAttemptColdAndWrong(v, x0);
}

// SHAPE 2, the silence no output can flag: a child built inside the region
// pull-reads a key written every 50 ticks. Live's child was built long ago
// and samples on every tick; the replay's child, built at the region's lower
// edge, emits nothing until the key is next written. Every value it does emit
// is warm and right — only the ledger can see the gap, and it does: the child
// was built after the ledger was read, so the split reports unsatisfied at
// the end. Widened, the child is built (and its key written) before the edge.
TEST_F(WarmColdFlag, GroupSplitChildBuiltInsideTheRegionHoldsTheLedger) {
  const auto rare = [](rapidjson::Document& d, std::size_t i) {
    d.AddMember("px", priceAt(static_cast<std::int64_t>(i)), d.GetAllocator());
    if (i % 50 == 0)
      d.AddMember("q", priceAt(static_cast<std::int64_t>(i) + 1), d.GetAllocator());
  };
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"q"}}]})";
  const auto ts = every(1'000, 1'000);
  const std::int64_t x0 = 525 * 1'000;   // 25 ticks after q was last written
  const auto v = fillAndLive(tree, ts, x0, 100'000, rare);
  expectExact(v, x0);
  EXPECT_GE(v.widenings, 1);
  // The negative control: the unwidened fill's outputs are all warm, yet it
  // lacks live's first 25 — and the ledger, read at the end, says so.
  for (const Out& o : v.first.outs) EXPECT_TRUE(o.warm);
  EXPECT_TRUE(v.first.ledgerSatisfiedAtX0);
  EXPECT_FALSE(v.first.ledgerSatisfiedAtEnd);
  EXPECT_NE(view(v.first.outs, x0, true), view(v.live.outs, x0, false));
}

// The walk accepts all three shapes beside history now.
TEST_F(WarmColdFlag, WalkAcceptsTheSecondSliceShapes) {
  const std::string filter = R"({"type":"Filter","when":)" + kPositive + "}";
  for (const std::string& json :
       {req("[" + kWorker + "," + filter + "," + kWin + "," + kLast + "]"),
        req("[" + kWorker + R"(,{"type":"Switch","select":0,"cases":[)" + kWin + "]}]"),
        req("[" + kWorker + R"(,{"type":"GroupSplit","child":)" + kWorker + "}]"),
        std::string(R"({"key":1,"streamKey":"BTC","field":"pa","node":{"type":"Aggregate",
          "arity":2,"inputs":[{"type":"Listener","field":"pa"},{"type":"Listener","field":"pb"}]}})")}) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    const auto fa = engine::analyzeFill(d, util::Config{});
    EXPECT_TRUE(fa.fillable()) << json << "\n"
                               << (fa.refusals.empty() ? "" : fa.refusals[0].reason);
  }
}

namespace {
// Feeds ticks of the given event types (one px each) to a Listener on
// "avgN"; returns each delivered value's warm bit. `afterFirst` runs after
// the first tick (to register a computer late).
std::vector<bool> avgWarmBits(const std::vector<std::string>& types,
                              const std::function<void()>& afterFirst = {}) {
  util::Config cfg;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"key":1,"streamKey":"BTC","field":"avgN"})");
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain = tree::buildForRequest(d, deps, sink);
  for (std::size_t i = 0; i < types.size(); ++i) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", priceAt(static_cast<std::int64_t>(i)), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.type        = types[i];
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + static_cast<std::int64_t>(i) * 1'000) * kMsNs;
    disp.onTick(ev);
    if (i == 0 && afterFirst) afterFirst();
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  std::vector<bool> bits;
  for (const Out& o : sink->out()) bits.push_back(o.warm);
  return bits;
}
} // namespace

// The review's case 1: a computer counts ITS OWN event type. On a stream that
// interleaves another type, its k-th value (k from 0) had k ticks of its own
// before it, whatever the stream's total: warm iff k >= kAvgN.
TEST_F(WarmColdFlag, AComputersWarmUpCountsOnlyItsOwnEventType) {
  registerAvg();
  std::vector<std::string> types;
  for (int i = 0; i < 300; ++i) types.push_back(i % 2 ? std::string(kAvgType) : "other");
  const auto bits = avgWarmBits(types);
  ASSERT_EQ(bits.size(), 150u);
  for (std::size_t k = 0; k < bits.size(); ++k)
    EXPECT_EQ(bits[k], k >= kAvgN) << "value " << k;
}

// The review's case 2: a computer registered after the Dispatcher's first
// ingest is gated by its own declaration from its first value.
TEST_F(WarmColdFlag, AComputerRegisteredLateIsGatedFromItsFirstValue) {
  std::vector<std::string> types{"other"};
  for (int i = 0; i < 120; ++i) types.push_back(kAvgType);
  const auto bits = avgWarmBits(types, [this] { registerAvg(); });
  ASSERT_EQ(bits.size(), 120u);
  for (std::size_t k = 0; k < bits.size(); ++k)
    EXPECT_EQ(bits[k], k >= kAvgN) << "value " << k;
}

// A computer that is never warm (it declares "all of it") gates only the keys
// it writes: a pulled raw key still fills exactly.
TEST_F(WarmColdFlag, ANeverWarmComputerDoesNotGateRawKeys) {
  engine::HistoryDepth all{0, std::numeric_limits<std::uint64_t>::max()};
  engine::EventComputerRegistry::registerFactory(
      kAvgType, "warmcold.forever",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<AvgComputer>(); }},
      engine::ComponentFillFn{[all](const util::Config&) {
        return engine::FillDeclaration::replayableWith(all).writingAsOf();
      }});
  gEventType = kAvgType;
  const std::string tree = R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":0,
              "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})";
  const auto ts = every(7'000, 2'000);
  const std::int64_t x0 = 100 * kMinMs;
  // The pulled raw key is warm though the computer never is.
  const auto live = replay(tree, ts, ts.front(), x0);
  const auto fill = replay(tree, ts, x0 - kMinMs, x0);
  EXPECT_TRUE(warmFrom(fill, x0));
  EXPECT_EQ(view(fill.outs, x0, true), view(live.outs, x0, false));
}

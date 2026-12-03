// ENC-1761 / SPEC specs/2026-12-01-chart-fill D-f, §2.4 — the window drivers
// on EVENT time, end to end, on a POOL-LESS Dispatcher (the fill evaluator's
// replay shape: every node runs inline on the ingress thread).
//
// The ticket's acceptance, each pinned here through `buildForRequest` and a
// real Dispatcher rather than on a bare node:
//   * a day of replayed data through a 1-minute window yields one bucket per
//     minute of event time, not one bucket — for TumblingWindow, BucketTime
//     and Interval alike;
//   * the `pollMs` path in `buildSimple` (an AtomicAccessor wrapped in an
//     Interval) runs on event time;
//   * a tree with these nodes builds on a pool-less Dispatcher.
// Plus the property D-f exists for: the output depends on the data alone, so
// a replay that starts later (a fill's warm-up point) reproduces the full
// run's buckets exactly from its first closed bucket on.
//
// Nothing here reads a clock or sleeps; a day of data runs in well under a
// second.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs    = 1'000'000;
constexpr std::int64_t kT0Ms    = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kDayMs   = 86'400'000;
constexpr std::int64_t kMinMs   = 60'000;
constexpr std::int64_t kStepMs  = 15'000;                // 4 ticks a minute

struct Out {
  double       value;
  std::int64_t bucketStartMs;
  std::int64_t eventTimeNs;
  bool operator==(const Out& o) const {
    return value == o.value && bucketStartMs == o.bucketStartMs &&
           eventTimeNs == o.eventTimeNs;
  }
};

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    const double* d = std::get_if<double>(&sv.value);
    out_.push_back(Out{d ? *d : -1.0, sv.bucketStartMs, sv.eventTimeNs});
  }
  void shutdown() noexcept override {}
  std::vector<Out> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

// Price at offset `t` ms: distinct per tick, so a value names its tick.
double priceAt(std::int64_t t) { return 100.0 + static_cast<double>(t / kStepMs); }

// One pool-less evaluation: build `json`, replay ticks for offsets
// [fromMs, toMs] every kStepMs, return what the terminal saw.
std::vector<Out> replay(const char* json, std::int64_t fromMs, std::int64_t toMs) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  // deps.pool deliberately null: the chart-fill §2.4 replay shape.

  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    ADD_FAILURE() << "did not build on a pool-less Dispatcher: " << ex.what();
    return {};
  }

  for (std::int64_t t = fromMs; t <= toMs; t += kStepMs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", priceAt(t), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * kMsNs;
    disp.onTick(ev);
  }

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return sink->out();
}

constexpr const char* kTumbling = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "pipeline":[{"type":"TumblingWindow","periodMs":60000},
              {"type":"VectorReducer","fn":"max"}]
})";

constexpr const char* kBucketTime = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}
})";

constexpr const char* kInterval = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Interval","ms":60000,
          "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}
})";

} // namespace

// ─── One bucket per minute of event time ────────────────────────────────────

TEST(EventTimeWindowReplay, TumblingWindowGivesOneBucketPerMinuteOfADay) {
  // The day plus the first tick of the next day, which closes the last minute.
  const auto out = replay(kTumbling, 0, kDayMs);
  ASSERT_EQ(out.size(), 1440u) << "one bucket per minute of event time";
  for (std::size_t i = 0; i < out.size(); ++i) {
    const std::int64_t start = static_cast<std::int64_t>(i) * kMinMs;
    EXPECT_EQ(out[i].bucketStartMs, kT0Ms + start) << "bucket " << i;
    // max of the minute's four ticks is its last one
    EXPECT_DOUBLE_EQ(out[i].value, priceAt(start + kMinMs - kStepMs)) << "bucket " << i;
    EXPECT_EQ(out[i].eventTimeNs, (kT0Ms + start + kMinMs - kStepMs) * kMsNs);
  }
}

TEST(EventTimeWindowReplay, BucketTimeGivesOnePulsePerMinuteOfADay) {
  const auto out = replay(kBucketTime, 0, kDayMs);
  ASSERT_EQ(out.size(), 1440u);
  for (std::size_t i = 0; i < out.size(); ++i) {
    const std::int64_t start = static_cast<std::int64_t>(i) * kMinMs;
    EXPECT_EQ(out[i].bucketStartMs, kT0Ms + start) << "pulse " << i;
    // Sampled as of the minute's own last tick and dated by it — the same
    // close and time TumblingWindow+max reports above. Not the next minute's
    // first tick, though that tick is what proves the minute over and is
    // already in the store when it arrives (no look-ahead; Nick, 2026-12-01).
    EXPECT_EQ(out[i].eventTimeNs, (kT0Ms + start + kMinMs - kStepMs) * kMsNs);
    EXPECT_DOUBLE_EQ(out[i].value, priceAt(start + kMinMs - kStepMs));
  }
}

TEST(EventTimeWindowReplay, IntervalFiresOncePerMinuteOfEventTime) {
  const auto out = replay(kInterval, 0, kDayMs);
  ASSERT_EQ(out.size(), 1440u);
  for (std::size_t i = 0; i < out.size(); ++i) {
    EXPECT_EQ(out[i].bucketStartMs, 0) << "an Interval pulse names no bucket";
    const std::int64_t last = static_cast<std::int64_t>(i + 1) * kMinMs - kStepMs;
    EXPECT_EQ(out[i].eventTimeNs, (kT0Ms + last) * kMsNs);
    EXPECT_DOUBLE_EQ(out[i].value, priceAt(last)) << "no look-ahead";
  }
}

// ─── The buildSimple pollMs path ────────────────────────────────────────────

TEST(EventTimeWindowReplay, BuildSimplePollRunsOnEventTime) {
  AtomicStore store;
  tree::Deps deps;
  deps.store = &store;   // no pool, no dispatcher: buildSimple needs neither
  auto sink = std::make_shared<Sink>();
  auto head = tree::buildSimple("BTC", "px", /*pollMs=*/60000, deps, sink);
  ASSERT_NE(head, nullptr);

  for (std::int64_t t = 0; t <= kDayMs; t += kStepMs) {
    store.set("BTC", "px", priceAt(t));
    head->onValue(StreamValue{"BTC", priceAt(t), 0, (kT0Ms + t) * kMsNs});
  }
  const auto out = sink->out();
  ASSERT_EQ(out.size(), 1440u) << "one poll per minute of event time";
  // each minute's poll reads the store as of that minute's last tick
  EXPECT_DOUBLE_EQ(out.front().value, priceAt(kMinMs - kStepMs));
  EXPECT_DOUBLE_EQ(out.back().value, priceAt(kDayMs - kStepMs));
  EXPECT_GE(store.lookbackNs("BTC", "px"), 0) << "ENC-1883: the poll reads as of";
  head->shutdown();
  EXPECT_EQ(store.lookbackNs("BTC", "px"), -1)
      << "ENC-1883: the head's shutdown withdraws the accessor's declaration";
}

// ─── Deterministic and fillable ─────────────────────────────────────────────

// The same data twice gives the same output, bit for bit.
TEST(EventTimeWindowReplay, ReplayIsDeterministic) {
  for (const char* json : {kTumbling, kBucketTime, kInterval}) {
    const auto a = replay(json, 0, 6 * 3'600'000);
    const auto b = replay(json, 0, 6 * 3'600'000);
    ASSERT_FALSE(a.empty());
    EXPECT_EQ(a, b) << json;
  }
}

// A replay that begins later — a fill whose warm-up starts mid-day, at an
// instant off the minute grid — emits exactly the full run's outputs from its
// first closed bucket on. That is what the epoch-aligned grid buys: the
// boundaries do not move with where the evaluation began.
TEST(EventTimeWindowReplay, ALaterStartReproducesTheFullRunsBuckets) {
  const std::int64_t warmup = 9 * 3'600'000 + 7 * kStepMs;   // 09:01:45
  for (const char* json : {kTumbling, kBucketTime, kInterval}) {
    const auto full = replay(json, 0, 12 * 3'600'000);
    const auto part = replay(json, warmup, 12 * 3'600'000);
    ASSERT_FALSE(part.empty()) << json;
    // The late start's FIRST bucket is partial for TumblingWindow (it holds
    // only the ticks from 09:01:45), so compare from its second output on —
    // for the pulse sources every output matches.
    const std::size_t skip = (json == kTumbling) ? 1 : 0;
    ASSERT_GT(part.size(), skip);
    const std::size_t off = full.size() - part.size();
    for (std::size_t i = skip; i < part.size(); ++i)
      ASSERT_EQ(part[i], full[off + i]) << json << " output " << i;
  }
}

// ─── A timer on a timer's bind path is refused, not silently dead ───────────
//
// ENC-1761 review finding. A timer re-binds its pull child on every value and
// keeps only the latest bind — right for a sample, wrong for a clock. A child
// that is itself a timer (directly, as the next pipeline stage, or through a
// join's input) would lose every pulse it fired: measured 0 outputs where one
// timer gives 9. The build now fails loudly, and leaves nothing subscribed.
TEST(EventTimeWindowReplay, ATimerOnATimersBindPathIsRefused) {
  const char* kShapes[] = {
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Interval","ms":60000,
          "child":{"type":"BucketTime","ms":60000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "pipeline":[{"type":"Interval","ms":60000},
                    {"type":"BucketTime","ms":60000,
                     "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Interval","ms":60000,
          "child":{"type":"Aggregate","arity":2,"inputs":[
            {"type":"BucketTime","ms":60000,
             "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
            {"type":"Listener","streamKey":"BTC","field":"qty"}]}}})",
    // A Listener under the INNER timer: refusing must still unsubscribe it.
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Interval","ms":60000,
          "child":{"type":"BucketTime","ms":60000,
            "child":{"type":"Aggregate","arity":2,"inputs":[
              {"type":"Listener","streamKey":"BTC","field":"qty"},
              {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}}})",
    R"({"key":1,"streamKey":"BTC","field":"px",
        "node":{"type":"Interval","ms":60000,
          "child":{"type":"Aggregate","arity":2,"inputs":[
            {"type":"BucketTime","ms":60000,
             "child":{"type":"Aggregate","arity":2,"inputs":[
               {"type":"Listener","streamKey":"BTC","field":"qty"},
               {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}},
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})",
  };
  for (const char* json : kShapes) {
    AtomicStore store;
    Dispatcher disp(/*threadPool=*/nullptr, &store);
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    rapidjson::Document d;
    d.Parse(json);
    ASSERT_FALSE(d.HasParseError()) << json;
    const std::size_t before = disp.subscriptionCount();
    std::string why;
    try {
      tree::buildForRequest(d, deps, std::make_shared<Sink>());
    } catch (const std::exception& ex) {
      why = ex.what();
    }
    EXPECT_NE(why.find("event-time timer"), std::string::npos)
        << "refused for the wrong reason (or not at all): '" << why << "' " << json;
    EXPECT_EQ(disp.subscriptionCount(), before)
        << "a refused build left a Listener subscribed: " << json;
  }
}

// A single timer per bind path still builds and runs, including one behind a
// join — the refusal is exactly the nested shape, nothing wider.
TEST(EventTimeWindowReplay, OneTimerBehindAJoinStillBuilds) {
  constexpr const char* kJoin = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Interval","ms":60000,
      "child":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})";
  const auto out = replay(kJoin, 0, 60 * kMinMs);
  EXPECT_FALSE(out.empty());
}

// A timer shuts down the subtree it was built with: a Listener under its
// "child" is unsubscribed on teardown (before, it stayed registered with the
// Dispatcher — walked on every tick — after the request was gone).
//
// ENC-1854: a bare Listener beside the pulse's sample in the child's join is
// refused (it pairs the bar with later values), and moving it behind a window
// of its own meets ENC-1853's merge rule, so the Listener is the timer's child
// itself — no join — which is all this pins.
TEST(EventTimeWindowReplay, TeardownUnsubscribesAListenerUnderATimer) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,
      "child":{"type":"Listener","streamKey":"BTC","field":"qty"}}})");
  ASSERT_FALSE(d.HasParseError());
  const std::size_t before = disp.subscriptionCount();
  auto chain = tree::buildForRequest(d, deps, std::make_shared<Sink>());
  ASSERT_GT(disp.subscriptionCount(), before);
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  EXPECT_EQ(disp.subscriptionCount(), before);
}

// ENC-1761 review finding: a timer inside a nested join, beside a Listener,
// must still be clocked by the data. The clock walk used to see the sibling
// Listener, call the whole input self-clocked and leave the timer dead (0
// outputs; on master its wall-clock thread drove it).
//
// ENC-1854: a bare Listener beside the timer is now refused (it pairs a bar
// with a value from after it), so each sibling is a Listener feeding a timer
// of its own — it still holds the Listener the clock walk used to trip on.
TEST(EventTimeWindowReplay, ATimerBesideAListenerInANestedJoinIsClocked) {
  constexpr const char* kNested = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Aggregate","arity":2,"inputs":[
        {"type":"BucketTime","ms":60000,
         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
        {"type":"Chain","stages":[
          {"type":"Listener","streamKey":"BTC","field":"px"},
          {"type":"BucketTime","ms":60000,
           "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]}]},
      {"type":"Chain","stages":[
        {"type":"Listener","streamKey":"BTC","field":"px"},
        {"type":"BucketTime","ms":60000,
         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]}]}})";
  const auto out = replay(kNested, 0, 60 * kMinMs);
  EXPECT_FALSE(out.empty()) << "the nested BucketTime was never clocked";
}

// Second-round review: the clock rule must not push the clock through a push
// fan-out. `Let{body: Tee[Listener(qty), BucketTime(px)]}` used to deliver the
// clock's px values down the Listener's branch, unstamped, as if they were qty.
// Every qty here is negative and every px positive, so a non-negative unstamped
// output can only be a leaked clock value.
TEST(EventTimeWindowReplay, TheClockIsNotPushedThroughATee) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Let","bindings":{},
      "body":{"type":"Tee","outputs":[
        {"type":"Listener","streamKey":"BTC","field":"qty"},
        {"type":"BucketTime","ms":60000,
         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}]}}})");
  ASSERT_FALSE(d.HasParseError());
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    GTEST_SKIP() << "shape not buildable here: " << ex.what();
  }
  for (std::int64_t t = 0; t <= 20 * kMinMs; t += kStepMs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", priceAt(t), payload->GetAllocator());
    payload->AddMember("qty", -1.0 - static_cast<double>(t / kStepMs),
                       payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  const auto out = sink->out();
  ASSERT_FALSE(out.empty()) << "the Listener branch delivered nothing";
  for (const auto& o : out)
    EXPECT_FALSE(o.bucketStartMs == 0 && o.value >= 0.0)
        << "a clock value leaked down the Listener's branch: " << o.value << " et=" << o.eventTimeNs;
}

// ---------------------------------------------------------------------------
// ENC-1823 / chart-fill D-g — A LATE VALUE UPDATES ITS OWN BUCKET.
//
// Live and a fill must converge on the same bucket for a straggler: live sees
// it after its bucket closed, a fill replaying L1 in event-time order sees it
// in place. Each run goes through a real Dispatcher and ends in a Responder,
// and the consumer side is DynaCharting's per-key merge (ENC-1784): per
// bucket key, the record with the HIGHER watermark wins. The live run's final
// view must equal the fill's, key for key — values included, in order.
namespace {

struct Tick { std::int64_t ms; double px; };

struct Merged {
  std::int64_t watermarkNs;
  ArgType      value;
};

// Every emission the Responder sent, and the per-key merge of them.
struct WireLog {
  std::vector<std::pair<std::int64_t, std::int64_t>> sent;   // (bucket, wm)
  std::map<std::int64_t, Merged> merged;
};

WireLog runThroughResponder(const char* json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  WireLog log;
  auto responder = std::make_shared<nodes::Responder>(
      [&log](const server::RequestKey&, const StreamValue& sv) {
        log.sent.emplace_back(sv.bucketStartMs, sv.watermarkNs);
        auto it = log.merged.find(sv.bucketStartMs);
        if (it == log.merged.end() || sv.watermarkNs > it->second.watermarkNs)
          log.merged[sv.bucketStartMs] = Merged{sv.watermarkNs, sv.value};
      },
      server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto chain = tree::buildForRequest(d, deps, responder);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return log;
}

// Minute 0: 7 @5s, 10 @10s, 11 @20s, 12 @40s. Minute 1: 20 @60s, 21 @62s.
// Minute 2: 30 @120s (closes minute 1). The 5s tick is minute 0's EARLIEST,
// so it changes the minute's open. Live delivers it after 60s closed minute
// 0, when the data is at 62s: 57s late, inside the default one-minute bound.
const std::vector<Tick> kLive = {
  {10'000, 10}, {20'000, 11}, {40'000, 12},
  {60'000, 20}, {62'000, 21}, {5'000, 7},   // straggler: minute 0 has closed
  {120'000, 30}};

// The fill sees the same ticks in event-time order (L1 replay).
std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

} // namespace

// The window reduced by `fn`. ENC-1470: a raw window's array is refused as a
// terminal value (no nesting on the wire), so the window's contents are
// pinned through its `count` and `sum` (and its order through `first`, below).
std::string windowThen(const char* fn, const char* windowExtra = "") {
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000)") + windowExtra +
         R"(},{"type":"VectorReducer","fn":")" + fn + R"("}]})";
}

TEST(EventTimeWindowReplay, ALateValueThroughTumblingWindowConvergesWithTheFill) {
  const auto fill = inEventTimeOrder(kLive);

  // minute 0 = {7, 10, 11, 12}, minute 1 = {20, 21}
  for (const auto& [fn, m0, m1] : {std::tuple{"count", 4.0, 2.0},
                                   std::tuple{"sum", 40.0, 41.0},
                                   // in event-time order the straggler is FIRST, so
                                   // the last value is 12, not the late 7
                                   std::tuple{"last", 12.0, 21.0}}) {
    const std::string json = windowThen(fn);
    const auto live   = runThroughResponder(json.c_str(), kLive);
    const auto replay = runThroughResponder(json.c_str(), fill);

    ASSERT_EQ(live.merged.size(), 2u) << fn << ": minutes 0 and 1 closed; minute 2 is open";
    ASSERT_EQ(replay.merged.size(), live.merged.size()) << fn;
    for (const auto& [bucket, m] : replay.merged) {
      auto it = live.merged.find(bucket);
      ASSERT_NE(it, live.merged.end()) << fn << " bucket " << bucket;
      EXPECT_EQ(std::get<double>(it->second.value), std::get<double>(m.value))
          << fn << ": live and fill disagree on bucket " << bucket;
    }
    EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms).value), m0)
        << fn << ": the straggler sits in ITS minute";
    EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms + kMinMs).value), m1)
        << fn << ": the straggler was NOT counted in the open minute";

    // Live sent minute 0 twice; the second carries a strictly higher
    // watermark, so the per-key merge took it.
    std::vector<std::int64_t> wm0;
    for (const auto& [b, wm] : live.sent) if (b == kT0Ms) wm0.push_back(wm);
    ASSERT_EQ(wm0.size(), 2u) << fn;
    EXPECT_GT(wm0[1], wm0[0]) << fn;
  }
}

// The same through a reducer that sees order (`first` is a candle's open):
// live's merged open equals the fill's, the straggler's own price.
TEST(EventTimeWindowReplay, ALateValueFixesTheOpenOfItsOwnCandle) {
  const auto fill = inEventTimeOrder(kLive);
  constexpr const char* kOpen = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"TumblingWindow","periodMs":60000},
                {"type":"VectorReducer","fn":"first"}]})";
  const auto live   = runThroughResponder(kOpen, kLive);
  const auto replay = runThroughResponder(kOpen, fill);
  ASSERT_EQ(live.merged.size(), replay.merged.size());
  for (const auto& [bucket, m] : replay.merged)
    EXPECT_EQ(std::get<double>(live.merged.at(bucket).value), std::get<double>(m.value))
        << "bucket " << bucket;
  EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms).value), 7.0)
      << "the straggler is minute 0's open";
  EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms + kMinMs).value), 20.0)
      << "minute 1's open is its own first tick, not the straggler";
}

// BucketTime: a late value that is its bucket's latest event re-fires that
// bucket under its own key; the open bucket's sample is untouched.
TEST(EventTimeWindowReplay, ALateValueThroughBucketTimeConvergesWithTheFill) {
  // Minute 0's LAST tick arrives late (55s, after 60s and 65s).
  const std::vector<Tick> live = {
    {0, 10}, {20'000, 11}, {60'000, 20}, {65'000, 21}, {55'000, 15},
    {120'000, 30}};
  const auto fill = inEventTimeOrder(live);
  const auto l = runThroughResponder(kBucketTime, live);
  const auto r = runThroughResponder(kBucketTime, fill);
  ASSERT_EQ(r.merged.size(), 2u);
  ASSERT_EQ(l.merged.size(), r.merged.size());
  for (const auto& [bucket, m] : r.merged)
    EXPECT_EQ(std::get<double>(l.merged.at(bucket).value), std::get<double>(m.value))
        << "bucket " << bucket;
  EXPECT_EQ(std::get<double>(l.merged.at(kT0Ms).value), 15.0);
  EXPECT_EQ(std::get<double>(l.merged.at(kT0Ms + kMinMs).value), 21.0)
      << "the straggler leaked into the open minute's sample";
}

// Older than the declared lateness: dropped, and counted in no bucket.
TEST(EventTimeWindowReplay, AValuePastTheDeclaredLatenessIsDroppedNotMiscounted) {
  // The straggler @5s arrives once the data is at 62s: 57s late, bound 2s.
  // minute 0 = {10, 11, 12} (no 7), minute 1 = {20, 21}
  for (const auto& [fn, m0, m1] : {std::tuple{"count", 3.0, 2.0},
                                   std::tuple{"sum", 33.0, 41.0},
                                   std::tuple{"last", 12.0, 21.0}}) {
    const std::string kTight = windowThen(fn, R"(,"latenessMs":2000)");
    const auto live = runThroughResponder(kTight.c_str(), kLive);
    ASSERT_EQ(live.merged.size(), 2u) << fn;
    EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms).value), m0) << fn;
    EXPECT_EQ(std::get<double>(live.merged.at(kT0Ms + kMinMs).value), m1) << fn;
  }
}

// A bad bound is refused at build, never silently defaulted.
TEST(EventTimeWindowReplay, AMalformedLatenessIsRefusedAtBuild) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  for (const char* json : {
         R"({"key":1,"streamKey":"BTC","field":"px",
             "pipeline":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":-1}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "pipeline":[{"type":"TumblingWindow","periodMs":60000,"latenessMs":"5s"}]})",
         R"({"key":1,"streamKey":"BTC","field":"px",
             "node":{"type":"BucketTime","ms":60000,"latenessMs":1.5,
                     "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})"}) {
    rapidjson::Document d;
    d.Parse(json);
    ASSERT_FALSE(d.HasParseError()) << json;
    EXPECT_ANY_THROW(tree::buildForRequest(d, deps, std::make_shared<Sink>())) << json;
  }
}

// A rollup (1m window -> max -> 5m window) counts a re-emitted minute ONCE:
// the minute's re-emission replaces its earlier view in the 5m bucket.
TEST(EventTimeWindowReplay, ARollupCountsAReEmittedBucketOnce) {
  std::vector<Tick> live = kLive;
  live.push_back({300'000, 40});   // closes minute 2, then the 5m bucket
  live.push_back({360'000, 41});
  // The 5m bucket = {12, 21, 30}: counted twice, minute 0 would make it 4.
  // ENC-1470: reduced before the terminal (a raw array is refused).
  for (const auto& [fn, want] : {std::pair{"count", 3.0}, std::pair{"sum", 63.0},
                                  std::pair{"first", 12.0}, std::pair{"last", 30.0}}) {
    const std::string kRollup = std::string(R"({
      "key":1,"streamKey":"BTC","field":"px",
      "pipeline":[{"type":"TumblingWindow","periodMs":60000},
                  {"type":"VectorReducer","fn":"max"},
                  {"type":"TumblingWindow","periodMs":300000},
                  {"type":"VectorReducer","fn":")") + fn + R"("}]})";
    const auto l = runThroughResponder(kRollup.c_str(), live);
    const auto r = runThroughResponder(kRollup.c_str(), inEventTimeOrder(live));
    ASSERT_EQ(r.merged.size(), 1u) << fn;
    ASSERT_EQ(l.merged.size(), 1u) << fn;
    EXPECT_EQ(std::get<double>(l.merged.at(kT0Ms).value),
              std::get<double>(r.merged.at(kT0Ms).value)) << fn;
    EXPECT_EQ(std::get<double>(l.merged.at(kT0Ms).value), want) << fn;
  }
}

TEST(EventTimeWindowReplay, LatenessOnAnIntervalIsRefused) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"key":1,"streamKey":"BTC","field":"px",
              "node":{"type":"Interval","ms":60000,"latenessMs":1000,
                      "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}}})");
  ASSERT_FALSE(d.HasParseError());
  EXPECT_ANY_THROW(tree::buildForRequest(d, deps, std::make_shared<Sink>()));
}

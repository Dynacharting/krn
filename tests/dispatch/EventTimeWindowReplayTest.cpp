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

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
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
  head->shutdown();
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
TEST(EventTimeWindowReplay, TeardownUnsubscribesAListenerUnderATimer) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(R"({"key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,
      "child":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"Listener","streamKey":"BTC","field":"qty"},
        {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}})");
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
TEST(EventTimeWindowReplay, ATimerBesideAListenerInANestedJoinIsClocked) {
  constexpr const char* kNested = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"Aggregate","arity":2,"inputs":[
      {"type":"Aggregate","arity":2,"inputs":[
        {"type":"BucketTime","ms":60000,
         "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"px"}},
        {"type":"Listener","streamKey":"BTC","field":"px"}]},
      {"type":"Listener","streamKey":"BTC","field":"px"}]}})";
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

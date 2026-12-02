// ENC-1848 / SPEC specs/2026-12-01-chart-fill D-f (no look-ahead), D-g
// (history = live) — an event-time timer whose child is a `Tee`.
//
// `BucketTime` / `Interval` sample a pull child (an `AtomicAccessor`) AT THE
// CLOCK: each value of the open bucket re-binds the child, on the ingress
// thread, where the store holds exactly that value; the bucket's pulse is
// handed out only when a later value proves the bucket over (ENC-1761). That
// works because the child answers `samplesAtClock()`.
//
// A `Tee` used not to. It answered false, so the timer deferred the Tee's
// `onValue` instead — and the Tee forwarded the pulse to its accessors only
// when the bucket was handed out, i.e. while the Dispatcher was delivering the
// NEXT bucket's first tick, which it had already written into the store. Every
// bar read a price from after its own bucket: look-ahead, and a bar that no
// fill (which samples at the bucket's last tick) would reproduce.
//
// The fix makes `Tee` a clock hop like `CompositeRoot`: it is a pure fan-out —
// it computes, buffers and drops nothing — so "sample as of this clock" means
// the same on either side of it, and it forwards the bind to every output that
// samples at the clock and defers `onValue` for the rest.
//
// Pool-less Dispatcher (the fill's replay shape), so nothing here races; the
// look-ahead was deterministic, not a timing effect.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/AtomicAccessor.hpp"
#include "krn/nodes/BucketTime.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/nodes/Tee.hpp"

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

constexpr std::int64_t kMsNs   = 1'000'000;
constexpr std::int64_t kT0Ms   = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs  = 60'000;
constexpr std::int64_t kStepMs = 15'000;                // 4 ticks a minute
constexpr std::int64_t kSpanMs = 10 * kMinMs;           // ten minutes

struct Out {
  double       value;
  std::int64_t bucketStartMs;
  std::int64_t eventTimeNs;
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

// Distinct per tick, so a value names the tick it came from.
double pxAt(std::int64_t t)  { return 100.0 + static_cast<double>(t / kStepMs); }
double qtyAt(std::int64_t t) { return 5000.0 + static_cast<double>(t / kStepMs); }

std::vector<Out> replay(const char* json) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    ADD_FAILURE() << "did not build: " << ex.what();
    return {};
  }

  // [0, kSpanMs]: the last tick opens minute 10 and so closes minute 9.
  for (std::int64_t t = 0; t <= kSpanMs; t += kStepMs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px",  pxAt(t),  payload->GetAllocator());
    payload->AddMember("qty", qtyAt(t), payload->GetAllocator());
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

// Each minute's bar must read `field` as of the minute's own last tick — never
// the next minute's first tick, which is what closes it.
void expectNoLookAhead(const std::vector<Out>& out, std::size_t perBar,
                       const std::vector<double (*)(std::int64_t)>& expectedOf,
                       bool stampsBucket) {
  const std::size_t bars = static_cast<std::size_t>(kSpanMs / kMinMs);
  ASSERT_EQ(out.size(), bars * perBar) << "one pulse per output per minute";
  for (std::size_t i = 0; i < out.size(); ++i) {
    const std::size_t bar = i / perBar;
    const std::int64_t start = static_cast<std::int64_t>(bar) * kMinMs;
    const std::int64_t last  = start + kMinMs - kStepMs;
    EXPECT_EQ(out[i].bucketStartMs, stampsBucket ? kT0Ms + start : 0) << "out " << i;
    EXPECT_EQ(out[i].eventTimeNs, (kT0Ms + last) * kMsNs) << "out " << i;
    // The look-ahead value would be expectedOf(start + kMinMs).
    EXPECT_DOUBLE_EQ(out[i].value, expectedOf[i % perBar](last))
      << "bar " << bar << " (out " << i << ") read a value from after its bucket";
  }
}

// The minimal tree: a bucket over a Tee over one accessor.
constexpr const char* kBucketTee = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Tee","outputs":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// The shape the ticket names: one bar, two fields, through a Tee.
constexpr const char* kBucketTeeTwoFields = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Tee","outputs":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"},
            {"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}]}}
})";

// The same driver without the bucket stamp.
constexpr const char* kIntervalTee = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"Interval","ms":60000,
          "child":{"type":"Tee","outputs":[
            {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}}
})";

// A Tee two deep, and an accessor at the head of a Chain under it: each hop
// is a pure forward, so the bind must reach the accessor through both.
constexpr const char* kBucketNestedTee = R"({
  "key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":60000,
          "child":{"type":"Tee","outputs":[
            {"type":"Tee","outputs":[
              {"type":"Chain","stages":[
                {"type":"AtomicAccessor","streamKey":"BTC","field":"px"}]}]}]}}
})";

} // namespace

// ─── The reproduction ───────────────────────────────────────────────────────

TEST(TimerThroughTee, BucketTimeThroughATeeReadsItsOwnBucket) {
  expectNoLookAhead(replay(kBucketTee), 1, {pxAt}, /*stampsBucket=*/true);
}

TEST(TimerThroughTee, EveryFieldOfABarThroughATeeReadsItsOwnBucket) {
  expectNoLookAhead(replay(kBucketTeeTwoFields), 2, {pxAt, qtyAt}, true);
}

TEST(TimerThroughTee, IntervalThroughATeeReadsItsOwnBucket) {
  expectNoLookAhead(replay(kIntervalTee), 1, {pxAt}, /*stampsBucket=*/false);
}

TEST(TimerThroughTee, NestedTeeAndChainHeadReadTheirOwnBucket) {
  expectNoLookAhead(replay(kBucketNestedTee), 1, {pxAt}, true);
}

// ─── The Tee's clock-hop contract, on bare nodes ────────────────────────────

namespace {

// A push node: counts its deliveries, samples nothing.
class Push final : public INode {
public:
  void onValue(const StreamValue& sv) override { seen.push_back(sv); }
  void shutdown() noexcept override {}
  std::vector<StreamValue> seen;
};

} // namespace

TEST(TimerThroughTee, ATeeOfPushOutputsIsNotAClockHop) {
  // Nothing under it samples at the clock, so a timer keeps deferring the
  // Tee's onValue, exactly as before.
  auto tee = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{
    std::make_shared<Push>(), std::make_shared<Push>()});
  EXPECT_FALSE(tee->samplesAtClock());
  EXPECT_FALSE(tee->bindAdvancesClock());
}

TEST(TimerThroughTee, ATeeBindsItsPullOutputsNowAndDefersItsPushOutputs) {
  AtomicStore store;
  auto sink = std::make_shared<Sink>();
  auto acc  = std::make_shared<AtomicAccessor>("BTC", "px", &store, sink);
  auto push = std::make_shared<Push>();
  auto tee  = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{acc, push});
  ASSERT_TRUE(tee->samplesAtClock());

  store.set("BTC", "px", 1.0);
  auto deliver = tee->bindAtClock(StreamValue{"", 0.0, 42, 7});
  ASSERT_TRUE(deliver);
  store.set("BTC", "px", 2.0);           // a later tick, written before delivery
  EXPECT_TRUE(push->seen.empty()) << "a push output is deferred, not run at bind";
  deliver();

  const auto out = sink->out();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_DOUBLE_EQ(out[0].value, 1.0) << "the pull output was sampled at the bind";
  ASSERT_EQ(push->seen.size(), 1u);
  EXPECT_EQ(push->seen[0].bucketStartMs, 42);
  EXPECT_EQ(push->seen[0].eventTimeNs, 7);
}

TEST(TimerThroughTee, ATeeBindsNothingAfterShutdown) {
  AtomicStore store;
  store.set("BTC", "px", 1.0);
  auto sink = std::make_shared<Sink>();
  auto tee  = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{
    std::make_shared<AtomicAccessor>("BTC", "px", &store, sink)});
  tee->shutdown();
  EXPECT_FALSE(tee->bindAtClock(StreamValue{"", 0.0, 0, 7}));
  EXPECT_TRUE(sink->out().empty());
}

TEST(TimerThroughTee, ATimerUnderATeeOnATimersBindPathIsRefused) {
  // A Tee that binds a timer moves a clock on bind; the enclosing timer must
  // refuse it at build time (ENC-1761), as it does through a join's hop.
  AtomicStore store;
  auto inner = std::make_shared<BucketTime>(
    std::chrono::milliseconds(60000),
    std::make_shared<AtomicAccessor>("BTC", "px", &store, std::make_shared<Sink>()));
  auto tee = std::make_shared<Tee>(std::vector<std::shared_ptr<INode>>{inner});
  EXPECT_TRUE(tee->samplesAtClock());
  EXPECT_TRUE(tee->bindAdvancesClock());
  EXPECT_THROW(BucketTime(std::chrono::milliseconds(60000), tee), std::invalid_argument);
}

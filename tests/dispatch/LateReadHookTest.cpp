// ENC-1920 — the engine's late-read hook (chart-fill SPEC
// specs/2026-12-01-chart-fill/SPEC.md D-g: history = live; refuse, never
// approximate). Found by ENC-1913.
//
// A computer that computes only the outputs something reads (ENC-1900's
// read selection) has not computed a key nobody read. A GroupSplit child that
// pulls such a key is built synchronously inside the push that first reaches
// it — after the tick's computers ran — so its first read found nothing
// unless some OTHER request happened to read the same key: output that
// depends on co-tenancy (measured by ENC-1913: 117 values vs 118).
//
// These tests pin:
//
//   1. the hook fires before the reader's first read, once per new read, and
//      the child's output then equals the co-tenant run's, value and warm bit
//      alike; with a computer that does not implement it, the defect is
//      reproduced (the negative control);
//   2. the call says how far back the reader can look: latest only for a
//      plain pull read, the retention's cutoff for a lookback (a real
//      BucketTime over a split, and a direct declaration);
//   3. what the answer cannot cover is cold, never guessed: before the time
//      it says it is exact from, before the computer's own warm-up is met,
//      and everywhere when the answer throws;
//   4. it does not fire before the stream's data flows, and a notify from
//      inside an answer is dropped;
//   5. the fill walk refuses a computer that does not declare
//      `answersLateReads` when a lazily built child reads one of its keys,
//      and only then.
//
// Every registration is undone by the fixture (ENC-1102, ENC-1843).

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/FieldSource.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::size_t  kSmaN  = 3;                     // the computer's warm-up
constexpr const char*  kType  = "lateread.tick";
constexpr std::int64_t kMinNs = std::numeric_limits<std::int64_t>::min();

std::int64_t tAt(std::size_t i, std::int64_t stepMs = 1'000) {
  return (kT0Ms + static_cast<std::int64_t>(i) * stepMs) * kMsNs;
}
double pxAt(std::size_t i) { return 100.0 + static_cast<double>((i * 37) % 11); }

// How the stub answers a late read.
enum class Answer { None, Exact, ExactFromLater, Throw, Notify };

struct Call {
  std::string   field;
  bool          retentionDeclared;
  std::int64_t  fromNs;
  std::int64_t  newestNs;
  std::int64_t  ctxTimeNs;
  bool          storeHadValue;
  std::size_t   sinkSizeAtCall;
};

// Shared by the test and the instance the Dispatcher builds from the registry.
struct Probe {
  std::mutex        mx;
  std::vector<Call> calls;
  Answer            answer { Answer::Exact };
  std::int64_t      exactFromNs { kMinNs };   // for ExactFromLater
  std::function<std::size_t()> sinkSize;
};
Probe* gProbe = nullptr;

// Like a market computer with read selection: `sma` (the mean of the last
// kSmaN prices) is computed and written only while something reads it.
class SelectiveSma final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kType; }

  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    std::lock_guard<std::mutex> lk(mx_);
    hist_.push_back({ctx.eventTimeNs, px});
    if (ctx.isRead(symbol, "sma")) ctx.setAt(symbol, "sma", smaAt(hist_.size() - 1));
  }

  std::optional<std::int64_t> onLateRead(const engine::LateRead& read,
                                         engine::ComputeContext& ctx) override {
    Probe& p = *gProbe;
    {
      std::lock_guard<std::mutex> lk(p.mx);
      p.calls.push_back(Call{read.field, read.retention.declared(), read.fromNs(),
                             read.newestNs, ctx.eventTimeNs,
                             ctx.store && ctx.store->get(read.streamKey, "sma").has_value(),
                             p.sinkSize ? p.sinkSize() : 0});
      if (read.field != "sma") return std::nullopt;   // not its key
      if (p.answer == Answer::None) return std::nullopt;
      if (p.answer == Answer::Throw) throw std::runtime_error("cannot answer");
    }
    std::lock_guard<std::mutex> lk(mx_);
    if (hist_.empty()) return std::nullopt;
    if (p.answer == Answer::Notify && ctx.dispatcher)
      ctx.dispatcher->notifyListeners(read.streamKey, "sma", 1.0);
    // The latest value, and every version the reader can look back to.
    std::vector<std::pair<std::int64_t, std::optional<ArgType>>> versions;
    const std::int64_t from = read.fromNs();
    for (std::size_t i = 0; i < hist_.size(); ++i)
      if (hist_[i].first >= from) versions.emplace_back(hist_[i].first, ArgType{smaAt(i)});
    if (versions.empty()) versions.emplace_back(hist_.back().first, ArgType{smaAt(hist_.size() - 1)});
    ctx.setVersions(read.streamKey, "sma", versions);
    if (p.answer == Answer::ExactFromLater) return p.exactFromNs;
    return kMinNs;   // exact as far back as the reader can ask
  }

private:
  double smaAt(std::size_t i) const {
    const std::size_t lo = i + 1 >= kSmaN ? i + 1 - kSmaN : 0;
    double s = 0;
    for (std::size_t k = lo; k <= i; ++k) s += hist_[k].second;
    return s / static_cast<double>(i + 1 - lo);
  }
  std::mutex mx_;
  std::vector<std::pair<std::int64_t, double>> hist_;
};

struct Out { double v; std::int64_t t; bool warm; };
bool operator==(const Out& a, const Out& b) {
  return a.v == b.v && a.t == b.t && a.warm == b.warm;
}

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    outs_.push_back(Out{std::get<double>(sv.value), sv.eventTimeNs, sv.warm});
  }
  void shutdown() noexcept override {}
  std::vector<Out> outs() const {
    std::lock_guard<std::mutex> lk(mx_);
    return outs_;
  }
  std::size_t size() const {
    std::lock_guard<std::mutex> lk(mx_);
    return outs_.size();
  }
private:
  mutable std::mutex mx_;
  std::vector<Out> outs_;
};

void tick(Dispatcher& d, const std::string& sym, std::size_t i, std::int64_t stepMs = 1'000) {
  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px", pxAt(i), payload->GetAllocator());
  Event ev;
  ev.symbol      = sym;
  ev.type        = kType;
  ev.payload     = payload;
  ev.eventTimeNs = tAt(i, stepMs);
  d.onTick(ev);
}

engine::HistoryDepth countOf(std::uint64_t n) {
  engine::HistoryDepth d;
  d.count = n;
  return d;
}

class LateReadHook : public ::testing::Test {
protected:
  LateReadHook() : saved_(engine::EventComputerRegistry::exchangeForTest({})) {
    gProbe = &probe;
  }
  ~LateReadHook() override {
    gProbe = nullptr;
    engine::EventComputerRegistry::exchangeForTest(std::move(saved_));
  }
  // `answers`: whether the declaration says it answers late reads.
  // `perField`: declare `sma` (kSmaN) as its only output.
  void registerComputer(bool answers = true, bool perField = false) {
    engine::EventComputerRegistry::registerFactory(
        kType, "lateread.sma",
        engine::EventComputerRegistry::Factory{
            [](const util::Config&) { return std::make_unique<SelectiveSma>(); }},
        engine::ComponentFillFn{[answers, perField](const util::Config&) {
          auto d = engine::FillDeclaration::replayableWith(countOf(kSmaN)).writingAsOf();
          if (perField) d = d.withOutput("sma", countOf(kSmaN));
          if (answers) d = d.answeringLateReads();
          return d;
        }});
  }

  // A pool-less live session: `json` built before the first tick, `n` ticks.
  // `coTenant`: another request pull-reads `sma` from the start.
  std::vector<Out> run(const std::string& json, std::size_t n, bool coTenant = false,
                       std::int64_t stepMs = 1'000) {
    util::Config cfg;
    AtomicStore store;
    Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
    if (coTenant) EXPECT_TRUE(store.declareRead("BTC", "sma"));
    tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    rapidjson::Document d;
    d.Parse(json.c_str());
    EXPECT_FALSE(d.HasParseError()) << json;
    auto sink = std::make_shared<Sink>();
    probe.sinkSize = [sink] { return sink->size(); };
    tree::BuiltChain chain = tree::buildForRequest(d, deps, sink);
    for (std::size_t i = 0; i < n; ++i) tick(disp, "BTC", i, stepMs);
    for (auto& nd : chain.keepAlive) if (nd) nd->shutdown();
    if (chain.head) chain.head->shutdown();
    probe.sinkSize = nullptr;
    return sink->outs();
  }

  std::vector<Call> calls() {
    std::lock_guard<std::mutex> lk(probe.mx);
    return probe.calls;
  }

  Probe probe;

private:
  engine::EventComputerRegistry::Table saved_;
};

// The ticket's shape: a split whose child pull-reads the computer's key.
const std::string kSplitPull = R"({"key":1,"streamKey":"BTC","field":"px",
  "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"sma"}}]})";
// The same child, clocked by a bucketing clock above the split (a lookback).
const std::string kClockedSplitPull = R"({"key":1,"streamKey":"BTC","field":"px",
  "node":{"type":"BucketTime","ms":1000,"child":{"type":"GroupSplit","child":
    {"type":"AtomicAccessor","streamKey":"BTC","field":"sma"}}}})";

constexpr std::size_t kTicks = 20;

engine::FillAnalysis walk(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  return engine::analyzeFill(d, util::Config{});
}

} // namespace

// ---------- 1. before the first read; live equals the co-tenant run ----------

TEST_F(LateReadHook, FiresBeforeTheSplitChildsFirstReadAndRemovesTheCoTenancyDependence) {
  registerComputer();
  const auto alone = run(kSplitPull, kTicks);

  // Exactly one call: the child's pull read, declared inside the first tick,
  // before anything was emitted and while the key was still unwritten.
  const auto cs = calls();
  ASSERT_EQ(cs.size(), 1u);
  EXPECT_EQ(cs[0].field, "sma");
  EXPECT_FALSE(cs[0].storeHadValue);
  EXPECT_EQ(cs[0].sinkSizeAtCall, 0u);
  EXPECT_EQ(cs[0].newestNs, tAt(0));
  EXPECT_EQ(cs[0].ctxTimeNs, tAt(0));
  // A plain pull read looks back no further than the latest value.
  EXPECT_FALSE(cs[0].retentionDeclared);
  EXPECT_EQ(cs[0].fromNs, tAt(0));

  // The child reads on the first tick, and its output is exactly what it is
  // when another request reads the key all along: values and warm bits.
  ASSERT_EQ(alone.size(), kTicks);
  EXPECT_EQ(alone.front().t, tAt(0));
  EXPECT_DOUBLE_EQ(alone.front().v, pxAt(0));
  const auto coTenant = run(kSplitPull, kTicks, /*coTenant=*/true);
  EXPECT_EQ(alone, coTenant);
  // Cold for exactly the computer's declared warm-up (judged at the answer
  // and then by each compute), never warm early.
  for (std::size_t k = 0; k < alone.size(); ++k)
    EXPECT_EQ(alone[k].warm, k >= kSmaN) << "output " << k;
}

// The negative control: a computer that does not implement the hook leaves
// the defect exactly as ENC-1913 measured it — one value short alone.
TEST_F(LateReadHook, WithoutAnAnswerTheFirstReadDependsOnCoTenancy) {
  registerComputer(/*answers=*/false);
  probe.answer = Answer::None;
  const auto alone    = run(kSplitPull, kTicks);
  const auto coTenant = run(kSplitPull, kTicks, /*coTenant=*/true);
  EXPECT_EQ(alone.size(), kTicks - 1);
  EXPECT_EQ(coTenant.size(), kTicks);
}

// ---------- 2. how far back ----------

TEST_F(LateReadHook, AClockedSplitChildIsToldItsLookback) {
  registerComputer();
  const auto outs = run(kClockedSplitPull, kTicks, false, /*stepMs=*/300);
  EXPECT_FALSE(outs.empty());
  const auto cs = calls();
  // The pull read first (latest only), then the clock's lookback, both
  // before the child's first sample.
  ASSERT_GE(cs.size(), 2u);
  EXPECT_FALSE(cs[0].retentionDeclared);
  const auto lb = std::find_if(cs.begin(), cs.end(),
                               [](const Call& c) { return c.retentionDeclared; });
  ASSERT_NE(lb, cs.end());
  EXPECT_EQ(lb->sinkSizeAtCall, 0u);
  EXPECT_LE(lb->fromNs, lb->newestNs);
  // A clocked co-tenant run emits the same bars.
  EXPECT_EQ(outs, run(kClockedSplitPull, kTicks, /*coTenant=*/true, 300));
}

TEST_F(LateReadHook, ADirectLookbackIsToldItsCutoffAndTheVersionsAreRead) {
  registerComputer();
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  for (std::size_t i = 0; i < 10; ++i) tick(disp, "BTC", i);
  constexpr std::int64_t kBackNs = 4'000 * kMsNs;
  store.declareLookback("BTC", "sma", kBackNs);
  const auto cs = calls();
  ASSERT_EQ(cs.size(), 1u);
  EXPECT_TRUE(cs[0].retentionDeclared);
  EXPECT_EQ(cs[0].newestNs, tAt(9));
  EXPECT_EQ(cs[0].fromNs, tAt(9) - kBackNs);
  // The answer's versions are what a reader reads as of each kept time.
  const auto v6 = store.getAsOf("BTC", "sma", tAt(6));
  ASSERT_TRUE(v6.has_value());
  EXPECT_DOUBLE_EQ(std::get<double>(*v6), (pxAt(4) + pxAt(5) + pxAt(6)) / 3.0);
  EXPECT_TRUE(disp.derivedWarmAt("BTC", "sma", tAt(6)));
}

// ---------- 3. cold, never guessed ----------

TEST_F(LateReadHook, BeforeTheTimeTheAnswerIsExactFromTheKeyIsCold) {
  registerComputer();
  probe.answer      = Answer::ExactFromLater;
  probe.exactFromNs = tAt(7);
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  for (std::size_t i = 0; i < 10; ++i) tick(disp, "BTC", i);
  store.declareLookback("BTC", "sma", 9'000 * kMsNs);
  ASSERT_EQ(calls().size(), 1u);
  EXPECT_FALSE(disp.derivedWarmAt("BTC", "sma", tAt(6)));
  EXPECT_TRUE(disp.derivedWarmAt("BTC", "sma", tAt(7)));
  EXPECT_TRUE(disp.derivedWarmAt("BTC", "sma", tAt(9)));
}

TEST_F(LateReadHook, BeforeTheComputersWarmUpIsMetTheKeyIsCold) {
  registerComputer();
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  for (std::size_t i = 0; i < kSmaN - 1; ++i) tick(disp, "BTC", i);
  store.declareLookback("BTC", "sma", 9'000 * kMsNs);
  ASSERT_EQ(calls().size(), 1u);
  for (std::size_t i = 0; i < kSmaN - 1; ++i)
    EXPECT_FALSE(disp.derivedWarmAt("BTC", "sma", tAt(i))) << i;
}

TEST_F(LateReadHook, AnAnswerThatThrowsLeavesTheKeyCold) {
  registerComputer();
  probe.answer = Answer::Throw;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  for (std::size_t i = 0; i < 10; ++i) tick(disp, "BTC", i);
  EXPECT_NO_THROW(store.declareLookback("BTC", "sma", 9'000 * kMsNs));
  ASSERT_EQ(calls().size(), 1u);
  for (std::size_t i = 0; i < 10; ++i)
    EXPECT_FALSE(disp.derivedWarmAt("BTC", "sma", tAt(i))) << i;
}

// ---------- 4. when it fires, and what an answer may not do ----------

TEST_F(LateReadHook, DoesNotFireBeforeTheStreamsDataFlowsOrForARepeatedRead) {
  registerComputer();
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  ASSERT_TRUE(store.declareRead("BTC", "sma"));   // before any data
  EXPECT_TRUE(calls().empty());
  tick(disp, "BTC", 0);
  ASSERT_TRUE(store.declareRead("ETH", "sma"));   // a stream with no data
  EXPECT_TRUE(calls().empty());
  ASSERT_TRUE(store.declareRead("BTC", "sma"));   // already read: not new
  EXPECT_TRUE(calls().empty());
  ASSERT_TRUE(store.declareRead("BTC", "other")); // a key it does not produce
  ASSERT_EQ(calls().size(), 1u);                  // asked, answered nullopt
  EXPECT_FALSE(store.get("BTC", "other").has_value());
}

TEST_F(LateReadHook, ANotifyFromInsideAnAnswerIsDropped) {
  registerComputer();
  probe.answer = Answer::Notify;
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  auto sink = std::make_shared<Sink>();
  disp.registerListener("BTC", "sma", sink);
  tick(disp, "BTC", 0);   // sma is read (the Listener): computed, not notified
  const std::size_t before = sink->size();
  ASSERT_TRUE(store.declareRead("BTC", "sma"));
  ASSERT_EQ(calls().size(), 1u);
  EXPECT_EQ(sink->size(), before);
}

// ---------- 5. the fill walk ----------

TEST_F(LateReadHook, TheWalkRefusesAComputerThatDoesNotAnswerUnderASplit) {
  registerComputer(/*answers=*/false);
  const auto fa = walk(kSplitPull);
  ASSERT_FALSE(fa.fillable());
  ASSERT_EQ(fa.refusals.size(), 1u);
  EXPECT_NE(fa.refusals[0].culprit.find("lateread.sma"), std::string::npos);
  EXPECT_NE(fa.refusals[0].reason.find("answersLateReads"), std::string::npos);
  EXPECT_NE(fa.refusals[0].path.find("pipeline[0].child"), std::string::npos)
      << fa.refusals[0].path;
  EXPECT_FALSE(walk(kClockedSplitPull).fillable());
}

TEST_F(LateReadHook, TheWalkAcceptsTheSameTreeWhenTheComputerAnswers) {
  registerComputer(/*answers=*/true);
  for (const auto& json : {kSplitPull, kClockedSplitPull}) {
    const auto fa = walk(json);
    EXPECT_TRUE(fa.fillable()) << json << "\n"
                               << (fa.refusals.empty() ? "" : fa.refusals[0].reason);
  }
}

TEST_F(LateReadHook, TheWalkRefusesOnlyAReadUnderASplitOfOneOfItsKeys) {
  // Not under a split: the reader exists before the data.
  registerComputer(/*answers=*/false, /*perField=*/true);
  EXPECT_TRUE(walk(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"AtomicAccessor","field":"sma"}]})").fillable());
  // Under a split, but a key it does not list (a raw field).
  EXPECT_TRUE(walk(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"px"}}]})")
                  .fillable());
  // Under a split, a key it lists.
  EXPECT_FALSE(walk(kSplitPull).fillable());
}

TEST_F(LateReadHook, TheWalkTreatsAnyKeyAsAnUndeclaredComputersUnderASplit) {
  registerComputer(/*answers=*/false, /*perField=*/false);
  EXPECT_FALSE(walk(R"({"key":1,"streamKey":"BTC","field":"px",
    "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"px"}}]})")
                   .fillable());
}

// ---------- found by the review ----------

namespace {
std::atomic<int> gInCompute{0};
std::atomic<int> gReentered{0};
std::atomic<int> gLockBusy{0};
std::atomic<int> gAnswered{0};

// Holds one plain lock across its compute AND its push of `sig`, as a
// naturally synchronised computer does.
class NotifyingSma final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kType; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    std::unique_lock<std::timed_mutex> lk(mx_);
    gInCompute = 1;
    hist_.push_back(px);
    if (ctx.isRead(symbol, "sma")) ctx.setAt(symbol, "sma", px);
    if (ctx.dispatcher) ctx.dispatcher->notifyListeners(symbol, "sig", px, ctx.eventTimeNs);
    gInCompute = 0;
  }
  std::optional<std::int64_t> onLateRead(const engine::LateRead& read,
                                         engine::ComputeContext& ctx) override {
    if (read.field != "sma") return std::nullopt;
    if (gInCompute) ++gReentered;
    std::unique_lock<std::timed_mutex> lk(mx_, std::defer_lock);
    if (!lk.try_lock_for(std::chrono::milliseconds(200))) {
      ++gLockBusy;
      throw std::runtime_error("would deadlock");
    }
    ++gAnswered;
    ctx.setAt(read.streamKey, "sma", hist_.back());
    return kMinNs;
  }
private:
  std::timed_mutex mx_;
  std::vector<double> hist_;
};
} // namespace

// A reader built by the computer's own push, inline, from inside its compute:
// answered after the computer loops, never by re-entering it mid-compute.
TEST_F(LateReadHook, AReaderBuiltFromInsideAComputeIsAnsweredAfterItNotReentrantly) {
  gInCompute = 0; gReentered = 0; gLockBusy = 0; gAnswered = 0;
  engine::EventComputerRegistry::registerFactory(
      kType, "lateread.notify",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<NotifyingSma>(); }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith(countOf(1)).writingAsOf()
            .answeringLateReads();
      }});
  (void)run(R"({"key":1,"streamKey":"BTC","field":"sig",
    "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"sma"}}]})", 5);
  EXPECT_EQ(gReentered.load(), 0);
  EXPECT_EQ(gLockBusy.load(), 0);
  EXPECT_EQ(gAnswered.load(), 1);
}

// ---------- ENC-1931: a reader built by the computer's own push ----------

namespace {
// SelectiveSma's twin that also pushes the price as `sig` from inside its
// compute (after writing `sma` when read): a split headed on `sig` builds its
// child inside this computer's own push. It records, per answer, whether it
// was entered while computing, and per compute whether `sma` was read.
std::atomic<int> gPushReentered{0};
std::atomic<int> gPushAnswers{0};
std::atomic<int> gPushInCompute{0};

class PushingSma final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kType; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    // One plain lock across the compute AND the push, as a naturally
    // synchronised computer holds it: a re-entrant answer would deadlock.
    std::unique_lock<std::timed_mutex> lk(mx_);
    gPushInCompute = 1;
    hist_.push_back({ctx.eventTimeNs, px});
    if (ctx.isRead(symbol, "sma")) ctx.setAt(symbol, "sma", smaAt(hist_.size() - 1));
    if (ctx.dispatcher) ctx.dispatcher->notifyListeners(symbol, "sig", px);
    gPushInCompute = 0;
  }
  std::optional<std::int64_t> onLateRead(const engine::LateRead& read,
                                         engine::ComputeContext& ctx) override {
    if (read.field != "sma") return std::nullopt;
    if (gPushInCompute) ++gPushReentered;
    std::unique_lock<std::timed_mutex> lk(mx_, std::defer_lock);
    if (!lk.try_lock_for(std::chrono::milliseconds(200)))
      throw std::runtime_error("would deadlock");
    if (hist_.empty()) return std::nullopt;
    ++gPushAnswers;
    if (gProbe) {
      std::lock_guard<std::mutex> plk(gProbe->mx);
      gProbe->calls.push_back(Call{read.field, read.retention.declared(), read.fromNs(),
                                   read.newestNs, ctx.eventTimeNs,
                                   ctx.store && ctx.store->get(read.streamKey, "sma").has_value(),
                                   gProbe->sinkSize ? gProbe->sinkSize() : 0});
    }
    ctx.setAt(read.streamKey, "sma", smaAt(hist_.size() - 1));
    return kMinNs;
  }
private:
  double smaAt(std::size_t i) const {
    const std::size_t lo = i + 1 >= kSmaN ? i + 1 - kSmaN : 0;
    double s = 0;
    for (std::size_t k = lo; k <= i; ++k) s += hist_[k].second;
    return s / static_cast<double>(i + 1 - lo);
  }
  std::timed_mutex mx_;
  std::vector<std::pair<std::int64_t, double>> hist_;
};

void registerPushingSma() {
  engine::EventComputerRegistry::registerFactory(
      kType, "lateread.push",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<PushingSma>(); }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith(countOf(kSmaN)).writingAsOf()
            .answeringLateReads();
      }});
}

// The ticket's shape: a split headed on the computer's own pushed key, whose
// child pull-reads another of its keys that nothing else reads.
const std::string kPushSplitPull = R"({"key":1,"streamKey":"BTC","field":"sig",
  "pipeline":[{"type":"GroupSplit","child":{"type":"AtomicAccessor","field":"sma"}}]})";
} // namespace

// The hook fires before the first read of a reader the computer's own push
// built, without re-entering the computer, and the output alone is the output
// beside a co-tenant that read the key all along: values, times and warm bits.
TEST_F(LateReadHook, AReaderBuiltByTheComputersOwnPushIsAnsweredBeforeItsFirstRead) {
  gPushReentered = 0; gPushAnswers = 0; gPushInCompute = 0;
  registerPushingSma();
  const auto alone = run(kPushSplitPull, kTicks);

  const auto cs = calls();
  ASSERT_EQ(cs.size(), 1u);
  EXPECT_EQ(cs[0].field, "sma");
  EXPECT_FALSE(cs[0].storeHadValue);     // nobody had computed it
  EXPECT_EQ(cs[0].sinkSizeAtCall, 0u);   // before the child's first read
  EXPECT_EQ(cs[0].newestNs, tAt(0));
  EXPECT_EQ(gPushReentered.load(), 0);
  EXPECT_EQ(gPushAnswers.load(), 1);

  ASSERT_EQ(alone.size(), kTicks);       // the first tick is not lost
  EXPECT_EQ(alone.front().t, tAt(0));
  EXPECT_DOUBLE_EQ(alone.front().v, pxAt(0));
  const auto coTenant = run(kPushSplitPull, kTicks, /*coTenant=*/true);
  EXPECT_EQ(alone, coTenant);
  for (std::size_t k = 0; k < alone.size(); ++k)
    EXPECT_EQ(alone[k].warm, k >= kSmaN) << "output " << k;
  EXPECT_EQ(gPushReentered.load(), 0);
}

// A push made inside the loops reaches the listeners registered when it was
// made: a Listener built by a push hears the next tick's pushes, alone or not
// (the raw fan-out's rule). The pushes keep their order and their times.
TEST_F(LateReadHook, AListenerBuiltByAPushHearsFromTheNextTickAloneOrNot) {
  registerPushingSma();
  const std::string json = R"({"key":1,"streamKey":"BTC","field":"sig",
    "pipeline":[{"type":"GroupSplit","child":{"type":"Listener","field":"sig"}}]})";
  const auto alone    = run(json, kTicks);
  const auto coTenant = run(json, kTicks, /*coTenant=*/true);
  ASSERT_EQ(alone.size(), kTicks - 1);
  for (std::size_t k = 0; k < alone.size(); ++k) {
    EXPECT_EQ(alone[k].t, tAt(k + 1)) << k;
    EXPECT_DOUBLE_EQ(alone[k].v, pxAt(k + 1)) << k;
  }
  EXPECT_EQ(alone, coTenant);
}

// Outside the computer loops a push is delivered at once, as before.
TEST_F(LateReadHook, APushOutsideTheComputerLoopsIsDeliveredAtOnce) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  auto sink = std::make_shared<Sink>();
  disp.registerListener("BTC", "sig", sink);
  disp.notifyListeners("BTC", "sig", 7.0, tAt(3));
  ASSERT_EQ(sink->size(), 1u);
  EXPECT_EQ(sink->outs()[0].t, tAt(3));
}

// A key another request read all along keeps its warmth when a late reader's
// answer is exact only from a later time: one request never changes what
// another reads.
TEST_F(LateReadHook, ALateReaderNeverChangesACoTenantsWarmth) {
  registerComputer();
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  ASSERT_TRUE(store.declareRead("BTC", "sma"));   // the co-tenant
  for (std::size_t i = 0; i < 10; ++i) tick(disp, "BTC", i);
  std::vector<bool> before;
  for (std::size_t i = 0; i < 10; ++i) before.push_back(disp.derivedWarmAt("BTC", "sma", tAt(i)));
  probe.answer      = Answer::ExactFromLater;
  probe.exactFromNs = tAt(7);
  store.declareLookback("BTC", "sma", 2'000 * kMsNs);
  ASSERT_EQ(calls().size(), 1u);
  for (std::size_t i = 0; i < 10; ++i)
    EXPECT_EQ(disp.derivedWarmAt("BTC", "sma", tAt(i)), before[i]) << i;
  EXPECT_TRUE(before[5]);
}


// ===================== REVIEW PROBES (temporary) =====================
#include "krn/rt/ThreadPool.hpp"
#include <thread>
namespace {
std::atomic<int> gOutReentered{0};
std::atomic<int> gOutAnswers{0};
class OutsidePusher;
OutsidePusher* gOutInst = nullptr;
class OutsidePusher final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kType; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    std::lock_guard<std::mutex> lk(mx_);
    disp_ = ctx.dispatcher; lastT_ = ctx.eventTimeNs; lastPx_ = px;
    if (ctx.isRead(symbol, "sma")) ctx.setAt(symbol, "sma", px);
  }
  // "A computer delivering after compute() returned" (Dispatcher.hpp), under its lock.
  void pushLater(const std::string& sym) {
    std::lock_guard<std::mutex> lk(mx_);
    owner_ = std::this_thread::get_id();
    disp_->notifyListeners(sym, "sig", lastPx_, lastT_);
    owner_ = std::thread::id{};
  }
  std::optional<std::int64_t> onLateRead(const engine::LateRead& read,
                                         engine::ComputeContext& ctx) override {
    if (read.field != "sma") return std::nullopt;
    if (owner_ == std::this_thread::get_id()) { ++gOutReentered; return std::nullopt; }  // would self-deadlock
    std::lock_guard<std::mutex> lk(mx_);
    ++gOutAnswers;
    ctx.setAt(read.streamKey, "sma", lastPx_);
    return kMinNs;
  }
private:
  std::mutex mx_;
  Dispatcher* disp_ = nullptr;
  std::int64_t lastT_ = 0; double lastPx_ = 0;
  std::thread::id owner_{};
};

struct PushA final : engine::IEventComputer {
  std::string_view eventType() const override { return kType; }
  void compute(const std::string& s, const engine::FieldSource&, engine::ComputeContext& ctx) override {
    ctx.dispatcher->notifyListeners(s, "a", 1.0);
  }
};
struct Thrower final : engine::IEventComputer {
  std::string_view eventType() const override { return kType; }
  void compute(const std::string&, const engine::FieldSource&, engine::ComputeContext&) override {
    throw std::runtime_error("boom");
  }
};
} // namespace

TEST_F(LateReadHook, PROBE_OutsideLoopsPushReentersOnLateReadUnderComputersLock) {
  gOutReentered = 0; gOutAnswers = 0;
  engine::EventComputerRegistry::registerFactory(
      kType, "probe.outside",
      engine::EventComputerRegistry::Factory{[](const util::Config&) {
        auto p = std::make_unique<OutsidePusher>(); gOutInst = p.get(); return p; }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith(countOf(1)).writingAsOf().answeringLateReads(); }});
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  tree::Deps deps; deps.store = &store; deps.dispatcher = &disp;
  rapidjson::Document d; d.Parse(kPushSplitPull.c_str());
  auto sink = std::make_shared<Sink>();
  auto chain = tree::buildForRequest(d, deps, sink);
  tick(disp, "BTC", 0);
  ASSERT_NE(gOutInst, nullptr);
  gOutInst->pushLater("BTC");
  EXPECT_EQ(gOutReentered.load(), 0) << "onLateRead was called synchronously from inside the "
                                        "computer's own (outside-the-loops) push, under its lock";
  for (auto& nd : chain.keepAlive) if (nd) nd->shutdown();
  if (chain.head) chain.head->shutdown();
}

TEST_F(LateReadHook, PROBE_AThrowingComputerDropsAnEarlierComputersPush) {
  AtomicStore store;
  Dispatcher disp(nullptr, &store, util::Config{});
  disp.addComputer(std::make_unique<PushA>());
  disp.addComputer(std::make_unique<Thrower>());
  auto sink = std::make_shared<Sink>();
  disp.registerListener("BTC", "a", sink);
  EXPECT_ANY_THROW(tick(disp, "BTC", 0));
  EXPECT_EQ(sink->size(), 1u) << "pre-ENC-1931 the earlier computer's push was delivered";
}

TEST_F(LateReadHook, PROBE_ClockedSplitOnOwnPushAloneEqualsCoTenant) {
  registerPushingSma();
  const std::string json = R"({"key":1,"streamKey":"BTC","field":"sig",
    "pipeline":[{"type":"GroupSplit","child":{"type":"BucketTime","ms":1000,"child":
      {"type":"AtomicAccessor","streamKey":"BTC","field":"sma"}}}]})";
  const auto alone = run(json, kTicks, false, 300);
  const auto co    = run(json, kTicks, true, 300);
  EXPECT_FALSE(alone.empty());
  EXPECT_EQ(alone.size(), co.size());
  EXPECT_EQ(alone, co);
}

TEST_F(LateReadHook, PROBE_InlineDagDriveWithPoolSplitOnOwnPush) {
  registerPushingSma();
  auto go = [&](bool co) {
    util::Config cfg; cfg.inlineDagDrive = true;
    auto pool = std::make_shared<rt::ThreadPool>(4);
    AtomicStore store;
    Dispatcher disp(pool.get(), &store, cfg);
    if (co) EXPECT_TRUE(store.declareRead("BTC", "sma"));
    tree::Deps deps; deps.store = &store; deps.dispatcher = &disp; deps.pool = pool.get();
    rapidjson::Document d; d.Parse(kPushSplitPull.c_str());
    auto sink = std::make_shared<Sink>();
    auto chain = tree::buildForRequest(d, deps, sink);
    for (std::size_t i = 0; i < kTicks; ++i) tick(disp, "BTC", i);
    pool->drain();
    for (auto& nd : chain.keepAlive) if (nd) nd->shutdown();
    if (chain.head) chain.head->shutdown();
    pool->drain();
    return sink->outs();
  };
  const auto a = go(false), c = go(true);
  EXPECT_EQ(a.size(), kTicks);
  EXPECT_EQ(a, c);
}

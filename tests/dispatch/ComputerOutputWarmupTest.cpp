// ENC-1904 (chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-p).
//
// A COMPUTER'S WARM-UP, DECLARED PER OUTPUT FIELD. A computer that writes both
// a raw-price pass-through (no history) and a moving average (kAvgN records)
// declares each output's own warm-up beside its registration. Then:
//
//   * the fill walk plans, for that computer, only the warm-up of the fields a
//     tree reads — a raw-only tree plans none, so it fills from the session's
//     first record (on the first stored morning that is the first trade, not
//     the trade after the TA warm-up);
//   * a tree reading the average still plans exactly its declared count;
//   * the warm/cold bit of each value follows its own field's warm-up, pushed
//     and pulled alike;
//   * a computer that lists none is judged by the single per-computer depth —
//     the fallback, unchanged; a field missing from a declared list is never
//     warm.
//
// Negative control: with the walk and the Dispatcher reverted to the
// per-computer depth (the headers kept), the raw-only cases go red.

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

#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::uint64_t kAvgN = 40;
constexpr const char* kType = "outwarm.tick";

// Like a market tick computer: on each tick it writes and notifies the
// tick's price as `lastPrice` (a pass-through, no history), the mean of the
// last kAvgN prices as `avgN` (a partial-history mean before kAvgN ticks),
// and `extra`, which no declaration below lists.
class TwoOutputComputer final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return kType; }
  void compute(const std::string& symbol, const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override {
    double px = 0;
    if (!fields.tryGetNumber("px", px)) return;
    std::lock_guard<std::mutex> lk(mx_);
    win_.push_back(px);
    if (win_.size() > kAvgN) win_.pop_front();
    double s = 0;
    for (double x : win_) s += x;
    const double avg = s / static_cast<double>(win_.size());
    for (const auto& [field, v] : {std::pair<const char*, double>{"lastPrice", px},
                                   {"avgN", avg}, {"extra", px * 2}}) {
      ctx.setAt(symbol, field, v);
      if (ctx.dispatcher) ctx.dispatcher->notifyListeners(symbol, field, v);
    }
  }
private:
  std::mutex mx_;
  std::deque<double> win_;
};

engine::HistoryDepth countOf(std::uint64_t n) {
  engine::HistoryDepth d;
  d.count = n;
  return d;
}

class ComputerOutputWarmup : public ::testing::Test {
protected:
  ComputerOutputWarmup() : saved_(engine::EventComputerRegistry::exchangeForTest({})) {}
  ~ComputerOutputWarmup() override {
    engine::EventComputerRegistry::exchangeForTest(std::move(saved_));
  }
  // `perField`: declare lastPrice (none) and avgN (kAvgN) per output field,
  // with the per-computer kAvgN as the fallback. Otherwise only the fallback.
  void registerComputer(bool perField) {
    engine::EventComputerRegistry::registerFactory(
        kType, "outwarm.computer",
        engine::EventComputerRegistry::Factory{
            [](const util::Config&) { return std::make_unique<TwoOutputComputer>(); }},
        engine::ComponentFillFn{[perField](const util::Config&) {
          auto d = engine::FillDeclaration::replayableWith(countOf(kAvgN)).writingAsOf();
          if (perField)
            d = d.withOutput("lastPrice").withOutput("avgN", countOf(kAvgN));
          return d;
        }});
  }
private:
  engine::EventComputerRegistry::Table saved_;
};

engine::FillAnalysis walk(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  return engine::analyzeFill(d, util::Config{});
}

std::string head(const char* field) {
  return std::string(R"({"key":1,"streamKey":"BTC","field":")") + field + "\"}";
}
// A pulled read of `field`, clocked by the raw price.
std::string pulled(const char* field) {
  return std::string(R"({"key":1,"streamKey":"BTC","field":"px",)"
                     R"("pipeline":[{"type":"AtomicAccessor","streamKey":"BTC","field":")") +
         field + "\"}]}";
}

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    warm_.push_back(sv.warm);
  }
  void shutdown() noexcept override {}
  std::vector<bool> warm() const {
    std::lock_guard<std::mutex> lk(mx_);
    return warm_;
  }
private:
  mutable std::mutex mx_;
  std::vector<bool> warm_;
};

// A replay from the session's first record: `n` ticks of kType into a
// pool-less Dispatcher with `json` built on it; each output's warm bit.
std::vector<bool> replayFromFirstTick(const std::string& json, int n) {
  util::Config cfg;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(json.c_str());
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain = tree::buildForRequest(d, deps, sink);
  for (int i = 0; i < n; ++i) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", 100.0 + (i * 37) % 11, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.type        = kType;
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + static_cast<std::int64_t>(i) * 1'000) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& nd : chain.keepAlive) if (nd) nd->shutdown();
  if (chain.head) chain.head->shutdown();
  return sink->warm();
}

// Warm exactly from output index `from` on.
void expectWarmFrom(const std::vector<bool>& bits, std::size_t from, std::size_t n) {
  ASSERT_EQ(bits.size(), n);
  for (std::size_t k = 0; k < bits.size(); ++k)
    EXPECT_EQ(bits[k], k >= from) << "output " << k;
}

constexpr int kTicks = 100;

} // namespace

// ---------- the walk ----------

// The acceptance case: a raw-only tree plans no record warm-up when the
// computer declares per field, so the fill starts at the first record.
TEST_F(ComputerOutputWarmup, ARawOnlyTreePlansNoComputerWarmUp) {
  registerComputer(/*perField=*/true);
  for (const auto& json : {head("px"), pulled("px")}) {
    const auto fa = walk(json);
    ASSERT_TRUE(fa.fillable()) << json;
    EXPECT_EQ(fa.warmup, engine::HistoryDepth{}) << json;
  }
  // A listed output with no warm-up (the raw-price pass-through) is the same.
  const auto fa = walk(head("lastPrice"));
  ASSERT_TRUE(fa.fillable());
  EXPECT_EQ(fa.warmup, engine::HistoryDepth{});
}

// A tree reading the average waits exactly its declared count, pushed or
// pulled, and reading both outputs needs the larger, not the sum.
TEST_F(ComputerOutputWarmup, ATreeReadingATaFieldPlansExactlyThatFieldsWarmUp) {
  registerComputer(/*perField=*/true);
  for (const auto& json : {head("avgN"), pulled("avgN"),
                           std::string(R"({"key":1,"streamKey":"BTC","field":"lastPrice",)"
                                       R"("pipeline":[{"type":"AtomicAccessor","field":"avgN"}]})")}) {
    const auto fa = walk(json);
    ASSERT_TRUE(fa.fillable()) << json;
    EXPECT_EQ(fa.warmup, countOf(kAvgN)) << json;
  }
}

// The fallback: a computer that declares one per-computer depth warms every
// tree by it, raw-only included (ENC-1764's behaviour, unchanged).
TEST_F(ComputerOutputWarmup, APerComputerDeclarationStillAppliesToEveryTree) {
  registerComputer(/*perField=*/false);
  for (const auto& json : {head("px"), pulled("px"), head("avgN")}) {
    const auto fa = walk(json);
    ASSERT_TRUE(fa.fillable()) << json;
    EXPECT_EQ(fa.warmup, countOf(kAvgN)) << json;
  }
}

// An empty output field name is a declaration defect, refused and named.
TEST_F(ComputerOutputWarmup, AnEmptyOutputFieldNameIsRefused) {
  engine::EventComputerRegistry::registerFactory(
      kType, "outwarm.bad",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<TwoOutputComputer>(); }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith().writingAsOf().withOutput("");
      }});
  const auto fa = walk(head("px"));
  ASSERT_FALSE(fa.fillable());
  ASSERT_EQ(fa.refusals.size(), 1u);
  EXPECT_NE(fa.refusals[0].culprit.find("outwarm.bad"), std::string::npos);
  EXPECT_NE(fa.refusals[0].reason.find("empty output field"), std::string::npos);
}

// ---------- the warm/cold bit ----------

// The raw-price pass-through is warm from the session's first tick, pushed
// and pulled; the raw field itself always was.
TEST_F(ComputerOutputWarmup, AWarmUpFreeOutputIsWarmFromTheFirstTick) {
  registerComputer(/*perField=*/true);
  expectWarmFrom(replayFromFirstTick(head("lastPrice"), kTicks), 0, kTicks);
  expectWarmFrom(replayFromFirstTick(pulled("lastPrice"), kTicks), 0, kTicks);
  expectWarmFrom(replayFromFirstTick(pulled("px"), kTicks), 0, kTicks);
}

// The average is cold for exactly its declared kAvgN records, pushed and
// pulled.
TEST_F(ComputerOutputWarmup, ATaOutputIsColdForExactlyItsDeclaredWarmUp) {
  registerComputer(/*perField=*/true);
  expectWarmFrom(replayFromFirstTick(head("avgN"), kTicks), kAvgN, kTicks);
  expectWarmFrom(replayFromFirstTick(pulled("avgN"), kTicks), kAvgN, kTicks);
}

// A field the computer writes but did not list is a declaration defect: never
// warm, whatever the per-computer depth (the review's probe: a list naming
// only lastPrice, with depth left at zero, while avgN is also written).
TEST_F(ComputerOutputWarmup, AnUnlistedOutputIsNeverWarm) {
  registerComputer(/*perField=*/true);
  expectWarmFrom(replayFromFirstTick(head("extra"), kTicks), kTicks, kTicks);
  expectWarmFrom(replayFromFirstTick(pulled("extra"), kTicks), kTicks, kTicks);
}

TEST_F(ComputerOutputWarmup, AnUnlistedOutputIsNeverWarmWithAZeroFallback) {
  engine::EventComputerRegistry::registerFactory(
      kType, "outwarm.partial",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<TwoOutputComputer>(); }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith().writingAsOf().withOutput("lastPrice");
      }});
  expectWarmFrom(replayFromFirstTick(head("avgN"), kTicks), kTicks, kTicks);
  expectWarmFrom(replayFromFirstTick(pulled("avgN"), kTicks), kTicks, kTicks);
  expectWarmFrom(replayFromFirstTick(head("lastPrice"), kTicks), 0, kTicks);
}

// With only the per-computer depth, every output waits for it (unchanged).
TEST_F(ComputerOutputWarmup, WithoutPerFieldOutputsEveryOutputWaitsForTheComputer) {
  registerComputer(/*perField=*/false);
  for (const char* f : {"lastPrice", "avgN", "extra"}) {
    expectWarmFrom(replayFromFirstTick(head(f), kTicks), kAvgN, kTicks);
    expectWarmFrom(replayFromFirstTick(pulled(f), kTicks), kAvgN, kTicks);
  }
  // The raw field itself is warm regardless.
  expectWarmFrom(replayFromFirstTick(pulled("px"), kTicks), 0, kTicks);
}

// A field listed twice takes the larger depth.
TEST_F(ComputerOutputWarmup, AFieldListedTwiceTakesTheLargerDepth) {
  engine::EventComputerRegistry::registerFactory(
      kType, "outwarm.twice",
      engine::EventComputerRegistry::Factory{
          [](const util::Config&) { return std::make_unique<TwoOutputComputer>(); }},
      engine::ComponentFillFn{[](const util::Config&) {
        return engine::FillDeclaration::replayableWith().writingAsOf()
            .withOutput("avgN", countOf(5)).withOutput("avgN", countOf(kAvgN))
            .withOutput("lastPrice").withOutput("extra");
      }});
  EXPECT_EQ(walk(head("avgN")).warmup, countOf(kAvgN));
  expectWarmFrom(replayFromFirstTick(head("avgN"), kTicks), kAvgN, kTicks);
}

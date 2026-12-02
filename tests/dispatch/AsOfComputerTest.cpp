// ENC-1843 (chart-fill SPEC M6, slice 3; D-g history = live, D-f no look-ahead).
//
// COMPUTER WRITES AS OF EVENT TIME. ENC-1841 and ENC-1842 made a bar read raw
// fields and builtins as of its own last event time. An `IEventComputer`'s
// writes were still untimed (`ctx.store->set`): on a key a clock reader
// declared, an untimed write collapses the key to one value in force at every
// time, so a late tick's computer-written atomic became what every bar read.
// And a computer whose value depends on earlier ticks (the reference plugin's
// running sums) summed in ARRIVAL order, so even a timed write would leave the
// bars after a late tick different from the fill.
//
// The acceptance runs drive the REFERENCE PLUGIN's own computer — registered
// through `ReferenceConnector::registerWith`, so with its real declaration —
// through a real Dispatcher -> BucketTime -> AtomicAccessor(reference.sum) ->
// Responder twice: once as live delivers the ticks (with a straggler) and
// once in event-time order (the fill). The consumer keeps one value per bucket
// key, the higher watermark winning (DynaCharting's merge, ENC-1784). Live
// must equal the fill, key for key.
//
// The gate cases pin the other half of the ruling (manager, option A): a
// computer that does not declare `FillDeclaration::asOfWrites` is REFUSED for a
// live tree whose clock re-reads bars, never approximated.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/reference/ReferenceComputer.hpp"
#include "krn/reference/ReferenceConnector.hpp"
#include "krn/reference/SyntheticConnector.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"
#include "../support/ScopedComputerRegistrations.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;
using krn::synthetic::ReferenceComputer;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

struct Tick {
  std::int64_t ms;
  double       v;
};

std::vector<Tick> inEventTimeOrder(std::vector<Tick> ticks) {
  std::stable_sort(ticks.begin(), ticks.end(),
                   [](const Tick& a, const Tick& b) { return a.ms < b.ms; });
  return ticks;
}

struct Merged {
  std::int64_t watermarkNs;
  double       value;
};
using Bars = std::map<std::int64_t, Merged>;   // per bucket key, the newest view

engine::EngineRegistries buildRegs(util::Config& cfg, AtomicStore& store,
                                   Dispatcher& dispatcher,
                                   rt::ShutdownCoordinator& shutdown,
                                   boost::asio::io_context& ioc) {
  return engine::EngineRegistries{
    &cfg, nullptr, &store, &dispatcher, &shutdown, &ioc,
    &engine::EventTypeRegistry::singleton(),
    &engine::EventComputerRegistry::singleton(),
    &engine::NodeTypeRegistry::singleton(),
    &engine::IngressRegistry::singleton(),
    &engine::ConfigNamespaceRegistry::singleton(),
    &AtomicProviderRegistry::singleton(),
    &FunctionMap::instance(),
    &util::logger(),
    &engine::ProtocolIngressRegistry::singleton(),
  };
}

// `ReferenceConnector::registerWith` marks the `reference` namespace
// pipeline-only in a process-global registry; put it back as found so a later
// test (ListenerTest.ReferencePluginDeclaresItsNamespacePipelineOnly) sees the
// state it expects.
class RestorePipelineOnly {
public:
  RestorePipelineOnly()
    : wasMarked_(AtomicProviderRegistry::isPipelineOnlyKey(ns() + ".x")) {}
  ~RestorePipelineOnly() {
    if (!wasMarked_) AtomicProviderRegistry::unmarkPipelineOnly(ns());
  }
private:
  static std::string ns() {
    return std::string(synthetic::ReferenceConnector::kPipelineOnlyNamespace);
  }
  bool wasMarked_;
};

std::string barsRequest(const std::string& clockField, const std::string& readKey,
                        std::int64_t latenessMs) {
  return R"({"key":1,"streamKey":"REF","field":")" + clockField +
         R"(","node":{"type":"BucketTime","ms":60000,"latenessMs":)" +
         std::to_string(latenessMs) +
         R"(,"child":{"type":"AtomicAccessor","streamKey":"REF","field":")" + readKey +
         R"("}}})";
}

// Registers the plugin computer(s) the way a host does (`registerWith`), for
// this run only, then feeds `ticks` as events of `eventType` carrying
// `inputField`, clocking the bars on `inputField` and reading `readKey`.
template <class Connector>
Bars run(const char* eventType, const std::string& inputField,
         const std::string& readKey, const std::vector<Tick>& ticks,
         std::int64_t latenessMs = 60'000) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  boost::asio::io_context ioc;
  util::Config cfg;
  rt::ShutdownCoordinator shutdown;
  auto regs = buildRegs(cfg, store, disp, shutdown, ioc);
  Connector connector;
  connector.registerWith(regs);   // never started: the test feeds the events

  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  Bars bars;
  auto responder = std::make_shared<nodes::Responder>(
      [&bars](const server::RequestKey&, const StreamValue& sv) {
        const double* d = std::get_if<double>(&sv.value);
        auto it = bars.find(sv.bucketStartMs);
        if (it == bars.end() || sv.watermarkNs > it->second.watermarkNs)
          bars[sv.bucketStartMs] = Merged{sv.watermarkNs, d ? *d : -1.0};
      },
      server::RequestKey{1});
  const std::string json = barsRequest(inputField, readKey, latenessMs);
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto built = tree::buildForRequest(d, deps, responder);

  for (const Tick& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember(rapidjson::Value(inputField.c_str(), payload->GetAllocator()),
                       rapidjson::Value(t.v), payload->GetAllocator());
    Event ev;
    ev.type        = eventType;
    ev.symbol      = "REF";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : built.keepAlive) if (n) n->shutdown();
  if (built.head) built.head->shutdown();
  connector.stop();
  return bars;
}

Bars runReference(const std::vector<Tick>& ticks, std::int64_t latenessMs = 60'000) {
  return run<synthetic::ReferenceConnector>(
      ReferenceComputer::kEventType.data(),
      std::string(ReferenceComputer::kInputField),
      std::string(ReferenceComputer::kSumKey), ticks, latenessMs);
}

void expectLiveEqualsFill(const Bars& live, const Bars& fill) {
  ASSERT_EQ(live.size(), fill.size());
  for (const auto& [bucket, m] : fill) {
    auto it = live.find(bucket);
    ASSERT_NE(it, live.end()) << "bucket +" << (bucket - kT0Ms) << "ms";
    EXPECT_DOUBLE_EQ(it->second.value, m.value)
        << "live and fill disagree on bucket +" << (bucket - kT0Ms) << "ms";
  }
}

// Minute 0 holds six samples, so the sums are past the warm-up (n > 3) by its
// end. Every sample > 1, so each running sum is distinct.
const std::vector<Tick> kMinute0 = {
  {0, 2}, {5'000, 3}, {10'000, 5}, {20'000, 7}, {30'000, 11}, {40'000, 13}};

std::vector<Tick> concat(std::vector<Tick> a, const std::vector<Tick>& b) {
  a.insert(a.end(), b.begin(), b.end());
  return a;
}

} // namespace

// THE ACCEPTANCE CASE. Minute 1 opens at 60s (17); a straggler at 25s (19)
// lands in the closed minute 0; then 65s (23) and 120s closes minute 1. The
// fill: minute 0 as of 40s is the sum of its seven samples (60), minute 1 as
// of 65s is 60 + 17 + 23 = 100. Before ENC-1843 the straggler's sum (the
// arrival-order total, 77) was written untimed and collapsed the key, so the
// re-fired minute 0 read 77.
TEST(AsOfComputer, AReferenceSumWithALateTickEqualsTheFill) {
  const auto live = concat(kMinute0, {{60'000, 17},
                                      {25'000, 19},   // straggler: minute 0 has closed
                                      {65'000, 23},
                                      {120'000, 29}});
  const auto l = runReference(live);
  const auto f = runReference(inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 2u);
  EXPECT_DOUBLE_EQ(f.at(kT0Ms).value, 60.0);
  EXPECT_DOUBLE_EQ(f.at(kT0Ms + kMinMs).value, 100.0);
  EXPECT_DOUBLE_EQ(l.at(kT0Ms).value, 60.0)
      << "minute 0 did not read its sum as of its own last event";
  expectLiveEqualsFill(l, f);
}

// A running sum carries a late tick forward: it changes every LATER bar, not
// only its own. Here the straggler (minute 0) arrives after minutes 1, 2 and 3
// have each had data, inside a four-minute lateness. A computer that only
// timed its writes (and kept summing in arrival order) leaves minutes 1-3 at
// sums without the straggler; the fill has it in all of them.
TEST(AsOfComputer, ALateTickChangesEveryLaterReferenceBar) {
  const auto live = concat(kMinute0, {{70'000, 17}, {125'000, 19}, {185'000, 23},
                                      {20'500, 1000},   // minute 0, three minutes late
                                      {245'000, 29}});
  const auto l = runReference(live, /*latenessMs=*/240'000);
  const auto f = runReference(inEventTimeOrder(live), 240'000);
  ASSERT_EQ(f.size(), 4u);
  EXPECT_DOUBLE_EQ(f.at(kT0Ms + 3 * kMinMs).value, 41.0 + 17 + 19 + 23 + 1000);
  expectLiveEqualsFill(l, f);
}

// A late tick that becomes the stream's FIRST event moves every later event's
// position, so the warm-up (absent, then NaN, then the sum) shifts: the
// event-time-ordered recompute is the fill's, warm-up included.
TEST(AsOfComputer, ALateFirstTickShiftsTheWarmUpAsInTheFill) {
  const std::vector<Tick> live = {
    {10'000, 2}, {20'000, 3}, {30'000, 5}, {40'000, 7},
    {60'000, 11},
    {1'000, 13},                                // straggler: now the first event
    {70'000, 17}, {120'000, 19}};
  const auto l = runReference(live);
  const auto f = runReference(inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 2u);
  // As of 40s the fill has five events (n = 4): past the warm-up.
  EXPECT_DOUBLE_EQ(f.at(kT0Ms).value, 13.0 + 2 + 3 + 5 + 7);
  expectLiveEqualsFill(l, f);
}

// A computer whose value depends on its own tick alone needs only the timed
// write: the synthetic plugin's sin(counter) for the open bar is its own last
// tick's, never a straggler's that arrived after it.
TEST(AsOfComputer, ASyntheticValueWithALateTickEqualsTheFill) {
  const std::vector<Tick> live = {
    {0, 1}, {30'000, 2},
    {60'000, 3},
    {10'000, 40},                               // straggler: minute 0 has closed
    {120'000, 5}};
  const auto l = run<synthetic::SyntheticConnector>("synthetic.tick", "counter",
                                                    "synthetic.sin", live);
  const auto f = run<synthetic::SyntheticConnector>("synthetic.tick", "counter",
                                                    "synthetic.sin",
                                                    inEventTimeOrder(live));
  ASSERT_EQ(f.size(), 2u);
  EXPECT_DOUBLE_EQ(f.at(kT0Ms + kMinMs).value, std::sin(3 * 0.1));
  EXPECT_DOUBLE_EQ(f.at(kT0Ms).value, std::sin(2 * 0.1));
  expectLiveEqualsFill(l, f);
}

// ---------- The gate: refused, never approximated ----------

namespace {

class UntimedComputer final : public engine::IEventComputer {
public:
  std::string_view eventType() const override { return "asof.gate.test"; }
  void compute(const std::string& symbol, const engine::FieldSource&,
               engine::ComputeContext& ctx) override {
    if (ctx.store) ctx.store->set(symbol, "untimed", 1.0);
  }
};

struct BuildResult {
  std::string error;   // empty when it built
};

BuildResult buildBars(Dispatcher& disp, AtomicStore& store, const std::string& json) {
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  try {
    auto built = tree::buildForRequest(d, deps, sink);
    for (auto& n : built.keepAlive) if (n) n->shutdown();
    if (built.head) built.head->shutdown();
    return {};
  } catch (const std::exception& e) {
    return {e.what()};
  }
}

} // namespace

// A registered computer that does not declare `asOfWrites` refuses a clock's
// as-of read, naming the computer; the same tree builds once it declares.
TEST(AsOfComputerGate, AnUndeclaredRegistryComputerRefusesAnAsOfRead) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", "gate.untimed",
      [] { return std::make_unique<UntimedComputer>(); },
      engine::FillDeclaration::replayableWith());   // replayable, but not asOfWrites
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  const auto r = buildBars(disp, store, barsRequest("px", "px", 60'000));
  ASSERT_FALSE(r.error.empty());
  EXPECT_NE(r.error.find("event computer 'gate.untimed' for event type 'asof.gate.test'"),
            std::string::npos) << r.error;
  EXPECT_NE(r.error.find("asOfWrites"), std::string::npos) << r.error;
  EXPECT_EQ(store.lookbackNs("REF", "px"), -1) << "a refused read declared a lookback";
}

TEST(AsOfComputerGate, ADeclaredRegistryComputerBuilds) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", "gate.timed",
      [] { return std::make_unique<UntimedComputer>(); },
      engine::FillDeclaration::replayableWith().writingAsOf());
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  const auto r = buildBars(disp, store, barsRequest("px", "px", 60'000));
  EXPECT_TRUE(r.error.empty()) << r.error;
}

// Undeclared counts as not declared.
TEST(AsOfComputerGate, AnUnnamedUndeclaredComputerRefuses) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", [] { return std::make_unique<UntimedComputer>(); });
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  const auto r = buildBars(disp, store, barsRequest("px", "px", 60'000));
  EXPECT_NE(r.error.find("(undeclared)"), std::string::npos) << r.error;
}

// The control: a tree with no as-of clock (a plain Listener) is untouched by
// the gate, whatever is registered.
TEST(AsOfComputerGate, ATreeWithNoAsOfClockStillBuilds) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", [] { return std::make_unique<UntimedComputer>(); });
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  const auto r = buildBars(disp, store, R"({"key":1,"streamKey":"REF","field":"px"})");
  EXPECT_TRUE(r.error.empty()) << r.error;
}

// `addComputer` computers count too, by their own flag.
TEST(AsOfComputerGate, AnAddComputerComputerCountsByItsFlag) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  {
    AtomicStore store;
    Dispatcher disp(nullptr, &store);
    disp.addComputer(std::make_unique<UntimedComputer>());
    const auto r = buildBars(disp, store, barsRequest("px", "px", 60'000));
    EXPECT_NE(r.error.find("addComputer() computer for event type 'asof.gate.test'"),
              std::string::npos) << r.error;
  }
  {
    AtomicStore store;
    Dispatcher disp(nullptr, &store);
    disp.addComputer(std::make_unique<UntimedComputer>(), /*asOfWrites=*/true);
    const auto r = buildBars(disp, store, barsRequest("px", "px", 60'000));
    EXPECT_TRUE(r.error.empty()) << r.error;
  }
}

// A gate outlives its Dispatcher harmlessly: the store keeps working (and
// declares) once the Dispatcher that installed it is gone.
TEST(AsOfComputerGate, AGateOutlivingItsDispatcherDoesNothing) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", [] { return std::make_unique<UntimedComputer>(); });
  AtomicStore store;
  {
    Dispatcher disp(nullptr, &store);
    EXPECT_THROW(store.declareLookback("REF", "px", 1), std::runtime_error);
  }
  EXPECT_NO_THROW(store.declareLookback("REF", "px", 1));
  EXPECT_EQ(store.lookbackNs("REF", "px"), 1);
  store.withdrawLookback("REF", "px", 1);
}

// The reference plugin's computers declare it, so a host running them builds
// an as-of tree (the acceptance runs above depend on this too).
TEST(AsOfComputerGate, TheReferencePluginComputersAreDeclared) {
  testsupport::ScopedComputerRegistrations scope;
  RestorePipelineOnly restorePipelineOnly;
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  boost::asio::io_context ioc;
  util::Config cfg;
  rt::ShutdownCoordinator shutdown;
  auto regs = buildRegs(cfg, store, disp, shutdown, ioc);
  synthetic::ReferenceConnector ref;
  synthetic::SyntheticConnector syn;
  ref.registerWith(regs);
  syn.registerWith(regs);
  const auto r = buildBars(disp, store,
                           barsRequest("sample", std::string(ReferenceComputer::kSumKey), 0));
  EXPECT_TRUE(r.error.empty()) << r.error;
  ref.stop();
  syn.stop();
}

// ---------- From the independent review ----------

// A factory registered AFTER the as-of tree was built was never seen by the
// gate. It is refused when the Dispatcher would instantiate it: it does not
// run, so its untimed value never reaches a bar.
TEST(AsOfComputerGate, AFactoryRegisteredAfterTheBuildIsNotInstantiated) {
  testsupport::ScopedComputerRegistrations scope;
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  auto sink = std::make_shared<nodes::Responder>(
      [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
  rapidjson::Document d;
  const std::string json = barsRequest("px", "untimed", 60'000);
  d.Parse(json.c_str());
  auto built = tree::buildForRequest(d, deps, sink);
  ASSERT_TRUE(store.hasLookbacks());

  engine::EventComputerRegistry::registerFactory(
      "asof.gate.test", [] { return std::make_unique<UntimedComputer>(); });
  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px", 1.0, payload->GetAllocator());
  Event ev;
  ev.type        = "asof.gate.test";
  ev.symbol      = "REF";
  ev.payload     = payload;
  ev.eventTimeNs = kT0Ms * kMsNs;
  disp.onTick(ev);
  EXPECT_FALSE(store.get("REF", "untimed").has_value())
      << "a computer that does not write by event time ran under an as-of clock";

  for (auto& n : built.keepAlive) if (n) n->shutdown();
  if (built.head) built.head->shutdown();
  // With the clock gone the refusal is not sticky for a NEW Dispatcher.
  EXPECT_FALSE(store.hasLookbacks());
}

TEST(AsOfComputerGate, AnAddComputerAfterTheBuildIsRefused) {
  testsupport::ScopedComputerRegistrations scope;
  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  store.declareLookback("REF", "px", 1);
  EXPECT_THROW(disp.addComputer(std::make_unique<UntimedComputer>()), std::logic_error);
  EXPECT_NO_THROW(disp.addComputer(std::make_unique<UntimedComputer>(), true));
  store.withdrawLookback("REF", "px", 1);
  EXPECT_NO_THROW(disp.addComputer(std::make_unique<UntimedComputer>()));
}

// A reader declared mid-stream reaches further back than the computer kept
// (it kept only its newest event while nobody read versions). A late event
// below what was folded has totals that include folded events from AFTER it,
// so its own value is unknown: no version is written at its time (the review
// found 1017 written there, a value the sum held at no time). Every later
// version stays exact.
TEST(AsOfComputer, ALateEventBelowFoldedEventsWritesNoInventedVersion) {
  AtomicStore store;
  ReferenceComputer rc;
  const std::string sum(ReferenceComputer::kSumKey);
  auto feed = [&](std::int64_t ms, double x) {
    engine::ComputeContext ctx{&store, nullptr, nullptr, (kT0Ms + ms) * kMsNs};
    auto doc = std::make_shared<rapidjson::Document>();
    doc->SetObject();
    doc->AddMember("sample", x, doc->GetAllocator());
    Event e;
    e.symbol  = "REF";
    e.payload = doc;
    rc.computeEvent(e, ctx);
  };
  for (const Tick& t : kMinute0) feed(t.ms, t.v);            // 0s..40s, sum 41
  store.declareLookback("REF", sum, 60'000 * kMsNs);         // a reader arrives
  feed(65'000, 17);                                          // 58
  feed(25'000, 1000);                                        // below the folded 30s event
  const auto at = [&](std::int64_t ms) {
    auto v = store.getAsOf("REF", sum, (kT0Ms + ms) * kMsNs);
    return v ? std::get<double>(*v) : -1.0;
  };
  EXPECT_DOUBLE_EQ(at(40'000), 1041.0) << "the version in force at 40s";
  EXPECT_DOUBLE_EQ(at(65'000), 1058.0);
  EXPECT_EQ(store.versionCount("REF", sum), 2u)
      << "a version was written at the late event's own time, which is unknown";
  store.withdrawLookback("REF", sum, 60'000 * kMsNs);
}

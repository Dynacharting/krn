// ENC-1803 / SPEC specs/2026-12-01-chart-fill D-f — the reference plugin's
// generators stamp event time from their own logical clock.
//
// Each case drives the REAL connector (registerWith → start → its pacing timer
// on an io_context) into a real Dispatcher with a window tree built through
// buildForRequest, and checks what the terminal saw against the closed form
//
//     tick n:  value derived from n,  eventTimeNs = originNs + n * tickMs
//
// so a window over SYN or REF emits buckets, each bucket's start and event
// time are fixed by the tick counter alone, and two runs are identical even
// though the pacing timer's real timing differs between them. A window over a
// source with no event time would emit nothing (TumblingWindow drops untimed
// values), which is the regression this pins.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/reference/LogicalClock.hpp"
#include "krn/reference/ReferenceComputer.hpp"
#include "krn/reference/ReferenceConnector.hpp"
#include "krn/reference/SyntheticConnector.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs     = 1'000'000;
constexpr int          kTickMs   = 1;     // logical step AND pacing period
constexpr int          kTicks    = 250;
constexpr std::int64_t kWindowMs = 10;    // 10 ticks per bucket
// Buckets 0..23 close; bucket 24 (ticks 240..249) stays open — no later data.
constexpr int          kClosed   = kTicks / 10 - 1;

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

// A stream key unique per invocation, so --gtest_repeat never reuses one.
std::string uniqueStream(const char* base) {
  static std::atomic<int> n{0};
  return std::string(base) + "_" + std::to_string(n.fetch_add(1));
}

std::string windowRequest(const std::string& stream, const char* field) {
  return std::string(R"({"key":1,"streamKey":")") + stream + R"(","field":")" + field +
         R"(","pipeline":[{"type":"TumblingWindow","periodMs":)" +
         std::to_string(kWindowMs) + R"(},{"type":"VectorReducer","fn":"max"}]})";
}

// Build the window tree on a pool-less Dispatcher, run `connector` to
// completion (maxTicks bounds it, so io_context::run returns), and return what
// the terminal saw.
template <class Connector>
std::vector<Out> runWindow(Connector& connector, const std::string& stream,
                           const char* field) {
  AtomicStore store;
  Dispatcher dispatcher(/*threadPool=*/nullptr, &store);
  boost::asio::io_context ioc;
  util::Config cfg;
  rt::ShutdownCoordinator shutdown;
  auto regs = buildRegs(cfg, store, dispatcher, shutdown, ioc);

  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &dispatcher;
  rapidjson::Document d;
  const std::string json = windowRequest(stream, field);
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain = tree::buildForRequest(d, deps, sink);

  connector.registerWith(regs);
  connector.start();
  ioc.run();          // returns once the connector stops re-arming at maxTicks
  connector.stop();

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return sink->out();
}

std::vector<Out> runSynthetic(std::int64_t originNs) {
  synthetic::SyntheticConnector::Options o;
  o.streamKey = uniqueStream("SYN_ET");
  o.tickMs    = kTickMs;
  o.maxTicks  = kTicks;
  o.originNs  = originNs;
  synthetic::SyntheticConnector c(o);
  return runWindow(c, o.streamKey, "counter");
}

std::vector<Out> runReference(std::int64_t originNs) {
  synthetic::ReferenceConnector::Options o;
  o.streamKey = uniqueStream("REF_ET");
  o.tickMs    = kTickMs;
  o.maxTicks  = kTicks;
  o.originNs  = originNs;
  synthetic::ReferenceConnector c(o);
  const std::string field(synthetic::ReferenceComputer::kInputField);
  // registerWith() marks the `reference` namespace pipeline-only in a
  // process-global registry; put it back as found so a later test (e.g.
  // ListenerTest.ReferencePluginDeclaresItsNamespacePipelineOnly) sees the
  // state it expects.
  const std::string ns(synthetic::ReferenceConnector::kPipelineOnlyNamespace);
  const bool wasMarked = AtomicProviderRegistry::isPipelineOnlyKey(ns + ".x");
  auto out = runWindow(c, o.streamKey, field.c_str());
  if (!wasMarked) AtomicProviderRegistry::unmarkPipelineOnly(ns);
  return out;
}

// Bucket k holds ticks 10k..10k+9: its max input is valueOfTick(10k+9), its
// start is origin + 10k ms, and it is dated by its latest tick, 10k+9.
void expectClosedForm(const std::vector<Out>& got, std::int64_t originNs,
                      double base) {
  ASSERT_EQ(got.size(), static_cast<std::size_t>(kClosed))
      << "a window over the connector must close one bucket per 10 ticks";
  for (int k = 0; k < kClosed; ++k) {
    const std::int64_t last = 10LL * k + 9;
    SCOPED_TRACE("bucket " + std::to_string(k));
    EXPECT_EQ(got[k].value, base + static_cast<double>(last));
    EXPECT_EQ(got[k].bucketStartMs, originNs / kMsNs + 10LL * k);
    EXPECT_EQ(got[k].eventTimeNs, originNs + last * kTickMs * kMsNs);
  }
}

} // namespace

TEST(ConnectorEventTimeTest, LogicalClockIsOriginPlusTicks) {
  const auto c = synthetic::LogicalClock::make(5'000, 3, "t");
  EXPECT_EQ(c.at(0), 5'000);
  EXPECT_EQ(c.at(7), 5'000 + 7 * 3 * kMsNs);
  // tickMs <= 0 clamps to 1 ms, exactly as the pacing period does.
  EXPECT_EQ(synthetic::LogicalClock::make(1, 0, "t").stepNs, kMsNs);
  EXPECT_THROW(synthetic::LogicalClock::make(0, 1, "t"), std::invalid_argument);
  EXPECT_THROW(synthetic::LogicalClock::make(-1, 1, "t"), std::invalid_argument);

  // The overflow guard: the last tick that fits is exactly representable.
  const auto big = synthetic::LogicalClock::make(
      synthetic::LogicalClock::kDefaultOriginNs, 2'147'483'647, "t");
  const std::int64_t room = std::numeric_limits<std::int64_t>::max() - big.originNs;
  const std::uint64_t last = static_cast<std::uint64_t>(room / big.stepNs);
  EXPECT_TRUE(big.fits(last));
  EXPECT_FALSE(big.fits(last + 1));
  EXPECT_LE(big.at(last), std::numeric_limits<std::int64_t>::max());
  EXPECT_GT(big.at(last), big.at(last - 1));
}

TEST(ConnectorEventTimeTest, SyntheticWindowEmitsBucketsOnLogicalTime) {
  const std::int64_t origin = synthetic::LogicalClock::kDefaultOriginNs;
  expectClosedForm(runSynthetic(origin), origin, /*base=*/0.0);
}

TEST(ConnectorEventTimeTest, ReferenceWindowEmitsBucketsOnLogicalTime) {
  const std::int64_t origin = synthetic::LogicalClock::kDefaultOriginNs;
  expectClosedForm(runReference(origin), origin, /*base=*/100.0);
}

TEST(ConnectorEventTimeTest, TwoRunsAreIdentical) {
  const std::int64_t origin = synthetic::LogicalClock::kDefaultOriginNs;
  const auto a = runSynthetic(origin);
  const auto b = runSynthetic(origin);
  ASSERT_FALSE(a.empty());
  EXPECT_EQ(a, b) << "same options must give identical timestamps and outputs";
  const auto r1 = runReference(origin);
  const auto r2 = runReference(origin);
  ASSERT_FALSE(r1.empty());
  EXPECT_EQ(r1, r2);
}

TEST(ConnectorEventTimeTest, OriginMovesEveryTimestamp) {
  // Control: the timestamps come from the option, not from anything else.
  const std::int64_t origin = 1'800'000'000'000'000'000LL;   // a UTC 10-ms grid point
  expectClosedForm(runSynthetic(origin), origin, /*base=*/0.0);
}

TEST(ConnectorEventTimeTest, ZeroOriginIsRefusedAtRegistration) {
  AtomicStore store;
  Dispatcher dispatcher(nullptr, &store);
  boost::asio::io_context ioc;
  util::Config cfg;
  rt::ShutdownCoordinator shutdown;
  auto regs = buildRegs(cfg, store, dispatcher, shutdown, ioc);

  synthetic::SyntheticConnector::Options so;
  so.originNs = 0;
  synthetic::SyntheticConnector syn(so);
  EXPECT_THROW(syn.registerWith(regs), std::invalid_argument);

  synthetic::ReferenceConnector::Options ro;
  ro.originNs = 0;
  synthetic::ReferenceConnector ref(ro);
  EXPECT_THROW(ref.registerWith(regs), std::invalid_argument);
}

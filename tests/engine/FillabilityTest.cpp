// ENC-1764 — replayable and history-depth declarations, and the fill tree walk
// (chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md §2.4 item 1, D-o, D-p).
//
// The walk reads three process-wide registries. Event computers are swapped
// out for each test (`ScopedComputers`), because every other test in this
// binary leaves its own undeclared computers registered and any one of them
// makes every tree unfillable — which is the rule working, not noise. Node
// types and provider namespaces are named per invocation (ENC-1102), so
// `--gtest_repeat` never meets a name its own earlier iteration registered.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/nodes/Worker.hpp"
#include "krn/util/Config.hpp"

#include "../support/CorpusPath.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <rapidjson/istreamwrapper.h>

#include <atomic>
#include <cstdint>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

using krn::AtomicProviderRegistry;
using krn::engine::analyzeFill;
using krn::engine::EventComputerRegistry;
using krn::engine::FillAnalysis;
using krn::engine::FillDeclaration;
using krn::engine::HistoryDepth;
using krn::engine::NodeTypeRegistry;

namespace {

constexpr std::int64_t kSec = 1'000'000'000;

std::string uniqueName(const char* stem) {
  static std::atomic<int> n{0};
  return std::string(stem) + std::to_string(n.fetch_add(1));
}

rapidjson::Document parse(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  if (d.HasParseError()) throw std::runtime_error("bad test JSON: " + json);
  return d;
}

HistoryDepth depth(std::int64_t spanNs, std::uint64_t count) {
  HistoryDepth h;
  h.spanNs = spanNs;
  h.count  = count;
  return h;
}

std::string describe(const FillAnalysis& a) {
  std::string s;
  for (const auto& r : a.refusals)
    s += "\n  " + r.culprit + " @ " + r.path + ": " + r.reason;
  return s.empty() ? "(no refusals)" : s;
}

class NoopComputer final : public krn::engine::IEventComputer {
public:
  std::string_view eventType() const override { return "fill.test"; }
  void compute(const std::string&, const krn::engine::FieldSource&,
               krn::engine::ComputeContext&) override {}
};

// Gives one test an empty computer registry and restores the process's after.
class ScopedComputers {
public:
  ScopedComputers() : saved_(EventComputerRegistry::exchangeForTest({})) {}
  ~ScopedComputers() { EventComputerRegistry::exchangeForTest(std::move(saved_)); }
  ScopedComputers(const ScopedComputers&) = delete;
  ScopedComputers& operator=(const ScopedComputers&) = delete;

private:
  EventComputerRegistry::Table saved_;
};

// A provider namespace for one test, removed (with its declaration) after.
class ScopedProvider {
public:
  explicit ScopedProvider(std::string ns) : ns_(std::move(ns)) {
    AtomicProviderRegistry::registerNamespace(
        ns_, [](const std::string&, const std::string&) { return 1.0; });
  }
  ~ScopedProvider() { AtomicProviderRegistry::unregisterNamespace(ns_); }
  const std::string& ns() const { return ns_; }

private:
  std::string ns_;
};

void registerComputer(const std::string& name, FillDeclaration d) {
  EventComputerRegistry::registerFactory(
      "fill.test", name,
      [](const krn::util::Config&) { return std::make_unique<NoopComputer>(); },
      std::move(d));
}

// A plugin node type the engine has never heard of, with its sub-node under a
// member name no builtin uses. It is never built — the walk builds nothing.
std::string registerPluginNode() {
  const std::string type = uniqueName("FillTestPluginNode");
  NodeTypeRegistry::registerNodeType(type,
      [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
         std::shared_ptr<krn::INode>) -> std::shared_ptr<krn::INode> {
        throw std::runtime_error("never built");
      });
  return type;
}

// The all-declared request the acceptance tests share: a plugin node wrapping,
// under a member name no builtin uses, an AtomicAccessor that reads a provider
// key. It holds exactly one history node (the AtomicAccessor), so the interim
// chained-history refusal does not apply.
//
//   head Listener on 'price'              0
//   plugin node                           0 (declared below)
//   AtomicAccessor '<ns>.x'               reports; plus the provider: span 5 s, count 10
//   pipeline Expr                         0
//   computer 'test.counter'               count 20
//   computer 'test.ta'                    span 3 s, count 7
std::string acceptanceRequest(const std::string& pluginType, const std::string& ns) {
  return R"({"streamKey":"S","field":"price",
             "node":{"type":")" + pluginType + R"(","wrapped":{"inner":
               {"type":"AtomicAccessor","field":")" + ns + R"(.x"}}},
             "pipeline":[{"type":"Expr","expr":{"ref":"value"}}]})";
}

TEST(FillabilityTest, AllDeclaredTreeIsFillableWithTheSummedDepth) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"));
  AtomicProviderRegistry::declareFill(provider.ns(),
                                      FillDeclaration::replayableWith(depth(5 * kSec, 10)));
  registerComputer("test.counter", FillDeclaration::replayableWith(depth(0, 20)));
  registerComputer("test.ta", FillDeclaration::replayableWith(depth(3 * kSec, 7)));
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin, FillDeclaration::replayableWith());

  auto rq = parse(acceptanceRequest(plugin, provider.ns()));
  const auto a = analyzeFill(rq, krn::util::Config{});

  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.warmup, depth(5 * kSec + 3 * kSec, 10 + 20 + 7))
      << "span=" << a.warmup.spanNs << " count=" << a.warmup.count;
  EXPECT_TRUE(a.nodesReportWarmup);   // the AtomicAccessor
}

TEST(FillabilityTest, OneUndeclaredProviderIsUnfillableAndNamed) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"));   // registered, NOT declared
  registerComputer("test.counter", FillDeclaration::replayableWith(depth(0, 20)));
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin, FillDeclaration::replayableWith());

  auto rq = parse(acceptanceRequest(plugin, provider.ns()));
  const auto a = analyzeFill(rq, krn::util::Config{});

  ASSERT_FALSE(a.fillable());
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + provider.ns() + "'");
  EXPECT_EQ(a.refusals[0].path, "node.wrapped.inner");
  EXPECT_NE(a.refusals[0].reason.find("undeclared means unfillable"), std::string::npos)
      << a.refusals[0].reason;
}

// The control for the test above: declaring that one provider is the only
// difference between fillable and not.
TEST(FillabilityTest, DeclaringTheProviderIsTheOnlyDifference) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"));
  registerComputer("test.counter", FillDeclaration::replayableWith(depth(0, 20)));
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin, FillDeclaration::replayableWith());
  auto rq = parse(acceptanceRequest(plugin, provider.ns()));

  EXPECT_FALSE(analyzeFill(rq, krn::util::Config{}).fillable());
  AtomicProviderRegistry::declareFill(provider.ns(), FillDeclaration::replayableWith());
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());
  // unregisterNamespace drops the declaration with the provider, so a later
  // registration under the same name starts undeclared again.
  AtomicProviderRegistry::unregisterNamespace(provider.ns());
  AtomicProviderRegistry::registerNamespace(
      provider.ns(), [](const std::string&, const std::string&) { return 0.0; });
  EXPECT_FALSE(analyzeFill(rq, krn::util::Config{}).fillable());
}

TEST(FillabilityTest, UndeclaredPluginNodeTypeIsNamedWithItsPath) {
  ScopedComputers computers;
  const auto plugin = registerPluginNode();   // registered, NOT declared
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "pipeline":[{"type":"Expr","expr":{"ref":"value"}},
                                  {"type":")" + plugin + R"("}]})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "node type '" + plugin + "'");
  EXPECT_EQ(a.refusals[0].path, "pipeline[1]");
}

TEST(FillabilityTest, UndeclaredEventComputerIsNamed) {
  ScopedComputers computers;
  EventComputerRegistry::registerFactory(
      "fill.test", [] { return std::make_unique<NoopComputer>(); });   // undeclared
  registerComputer("test.declared", FillDeclaration::replayableWith());
  auto rq = parse(R"({"streamKey":"S","field":"price"})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit,
            "event computer #0 for event type 'fill.test' (unnamed)");
}

// D-o: a component that touches a wall clock declares itself not replayable,
// and the walk refuses it with the component's own reason.
TEST(FillabilityTest, WallClockDependenceIsRefusedWithItsReason) {
  ScopedComputers computers;
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin,
      FillDeclaration::notReplayable("samples the wall clock on each value"));
  registerComputer("test.clocky",
      FillDeclaration::notReplayable("stamps receive time"));
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "node":{"type":")" + plugin + R"("}})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 2u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "node type '" + plugin + "'");
  EXPECT_NE(a.refusals[0].reason.find("samples the wall clock"), std::string::npos);
  EXPECT_EQ(a.refusals[1].culprit, "event computer 'test.clocky' for event type 'fill.test'");
  EXPECT_NE(a.refusals[1].reason.find("stamps receive time"), std::string::npos);
}

// D-o: reading a second stream makes the output depend on interleaving.
TEST(FillabilityTest, MultiSymbolTreeIsRefused) {
  ScopedComputers computers;
  auto rq = parse(R"({"streamKey":"AAA","field":"price",
                      "node":{"type":"Pack","fields":{
                        "a":{"type":"Listener","field":"price"},
                        "b":{"type":"Listener","streamKey":"BBB","field":"price"}}}})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "request");
  EXPECT_NE(a.refusals[0].reason.find("'AAA', 'BBB'"), std::string::npos)
      << a.refusals[0].reason;

  // Naming the request's own stream explicitly is still one stream.
  auto same = parse(R"({"streamKey":"AAA","field":"price",
                        "node":{"type":"AtomicAccessor","streamKey":"AAA","field":"bid"}})");
  EXPECT_TRUE(analyzeFill(same, krn::util::Config{}).fillable());
}

TEST(FillabilityTest, UnknownTypeAndMalformedRequestAreRefusedNotThrown) {
  ScopedComputers computers;
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "node":{"type":"NoSuchNodeTypeEver"}})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "node type 'NoSuchNodeTypeEver'");

  auto bad = parse(R"({"field":"price"})");
  EXPECT_FALSE(analyzeFill(bad, krn::util::Config{}).fillable());
  auto arr = parse(R"([1,2])");
  EXPECT_FALSE(analyzeFill(arr, krn::util::Config{}).fillable());
}

// A Dispatcher builtin (`mean`, …) is computed only over raw fields some
// Listener in the PROCESS subscribes, so its value depends on other requests:
// refused, under its bare name in both key modes (namespacing moves only the
// store key; the bare name is still pushed) and as `<field>.<fn>` when on.
TEST(FillabilityTest, DispatcherBuiltinReadsAreRefused) {
  ScopedComputers computers;
  krn::util::Config cfg;
  auto mean   = parse(R"({"streamKey":"S","field":"mean"})");
  auto nsMean = parse(R"({"streamKey":"S","field":"price",
                          "node":{"type":"AtomicAccessor","field":"price.mean"}})");
  auto raw    = parse(R"({"streamKey":"S","field":"price"})");

  auto a = analyzeFill(mean, cfg);
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "Dispatcher builtin 'mean'");
  EXPECT_EQ(a.refusals[0].path, "(head)");
  EXPECT_TRUE(analyzeFill(nsMean, cfg).fillable());   // flat mode: a plain store key
  EXPECT_TRUE(analyzeFill(raw, cfg).fillable());

  cfg.atomicKeyNamespaceByField = true;
  EXPECT_FALSE(analyzeFill(mean, cfg).fillable());
  a = analyzeFill(nsMean, cfg);
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "Dispatcher builtin 'price.mean'");
  EXPECT_TRUE(analyzeFill(raw, cfg).fillable());
}

// Each window costs one period; `periodMs` is read when `ms` is absent; only
// the first of pipeline/stages is built, so only it is walked.
TEST(FillabilityTest, WindowDepthsAndTheFirstPipelineArray) {
  ScopedComputers computers;
  auto interval = parse(R"({"streamKey":"S","field":"price",
      "node":{"type":"Interval","ms":1000,"child":{"type":"Expr","expr":{"ref":"value"}}},
      "pipeline":[{"type":"Expr","expr":{"ref":"value"}}],
      "stages":[{"type":"NoSuchNodeTypeEver"}]})");
  auto a = analyzeFill(interval, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.warmup, depth(1 * kSec, 0));
  EXPECT_FALSE(a.nodesReportWarmup);

  auto tumbling = parse(R"({"streamKey":"S","field":"price",
      "pipeline":[{"type":"TumblingWindow","periodMs":3000},
                  {"type":"VectorReducer","fn":"mean"}]})");
  a = analyzeFill(tumbling, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.warmup, depth(3 * kSec, 0));

  auto stagesOnly = parse(R"({"streamKey":"S","field":"price",
      "stages":[{"type":"BucketTime","ms":2000}]})");
  a = analyzeFill(stagesOnly, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.warmup, depth(2 * kSec, 0));
}

// Replacing a provider replaces a component: its old declaration does not
// carry over to the new function.
TEST(FillabilityTest, ReplacingAProviderDropsItsDeclaration) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"));
  AtomicProviderRegistry::declareFill(provider.ns(), FillDeclaration::replayableWith());
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "node":{"type":"AtomicAccessor","field":")" + provider.ns() + R"(.x"}})");
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());
  AtomicProviderRegistry::registerNamespace(
      provider.ns(), [](const std::string&, const std::string&) { return 2.0; });
  EXPECT_FALSE(analyzeFill(rq, krn::util::Config{}).fillable());
}

// Decision A for D-p: a node count (Worker) and unbounded last-value state
// (AtomicAccessor, Pack) are not planned — the walk says the tree needs the
// runtime check, and its planned warm-up holds spans and component record
// counts only.
TEST(FillabilityTest, UnplannableWarmupIsFlaggedNotSummed) {
  ScopedComputers computers;
  registerComputer("test.counter", FillDeclaration::replayableWith(depth(0, 20)));
  auto rq = parse(R"({"streamKey":"S","field":"price",
      "pipeline":[{"type":"Worker","fn":"mean"}]})");
  auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_TRUE(a.nodesReportWarmup);
  EXPECT_EQ(a.warmup, depth(0, 20));   // the Worker's 1000 is not in it

  for (const char* json : {
         R"({"streamKey":"S","field":"price","pipeline":[{"type":"AtomicAccessor","field":"bid"}]})",
         R"({"streamKey":"S","field":"price","node":{"type":"Pack","fields":{"a":{"type":"Listener","field":"price"}}}})"}) {
    auto t = parse(json);
    const auto r = analyzeFill(t, krn::util::Config{});
    EXPECT_TRUE(r.fillable()) << json << describe(r);
    EXPECT_TRUE(r.nodesReportWarmup) << json;
  }
}

// ---- ENC-1764 interim refusals (Option 2), lifted by ENC-1839 ----

// More than one history-holding node: each one is named.
TEST(FillabilityTest, ChainedHistoryIsRefusedNamingEveryHistoryNode) {
  ScopedComputers computers;
  struct Case { const char* json; std::vector<std::pair<std::string, std::string>> named; };
  const Case cases[] = {
    {R"({"streamKey":"S","field":"price",
         "pipeline":[{"type":"Worker","fn":"mean"},{"type":"Worker","fn":"max"}]})",
     {{"Worker", "pipeline[0]"}, {"Worker", "pipeline[1]"}}},
    {R"({"streamKey":"S","field":"price",
         "pipeline":[{"type":"TumblingWindow","ms":60000},{"type":"VectorReducer","fn":"sum"},
                     {"type":"Worker","fn":"mean"}]})",
     {{"TumblingWindow", "pipeline[0]"}, {"Worker", "pipeline[2]"}}},
    {R"({"streamKey":"S","field":"price",
         "pipeline":[{"type":"Worker","fn":"mean"},{"type":"TumblingWindow","ms":60000}]})",
     {{"Worker", "pipeline[0]"}, {"TumblingWindow", "pipeline[1]"}}},
    {R"({"streamKey":"S","field":"price",
         "node":{"type":"BucketTime","ms":60000,
                 "child":{"type":"AtomicAccessor","field":"bid"}}})",
     {{"BucketTime", "node"}, {"AtomicAccessor", "node.child"}}},
    {R"({"streamKey":"S","field":"price",
         "node":{"type":"Pack","fields":{"a":{"type":"AtomicAccessor","field":"bid"},
                                         "b":{"type":"Listener","field":"price"}}}})",
     {{"Pack", "node"}, {"AtomicAccessor", "node.fields.a"}}},
  };
  for (const auto& c : cases) {
    auto rq = parse(c.json);
    const auto a = analyzeFill(rq, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), c.named.size()) << c.json << describe(a);
    for (std::size_t i = 0; i < c.named.size(); ++i) {
      EXPECT_EQ(a.refusals[i].culprit, "node type '" + c.named[i].first + "'") << c.json;
      EXPECT_EQ(a.refusals[i].path, c.named[i].second) << c.json;
      EXPECT_NE(a.refusals[i].reason.find("ENC-1839"), std::string::npos);
    }
  }
}

TEST(FillabilityTest, AggregateIsRefused) {
  ScopedComputers computers;
  auto rq = parse(R"({"streamKey":"S","field":"price",
      "node":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"Listener","field":"price"},{"type":"Listener","field":"qty"}]}})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "node type 'Aggregate'");
  EXPECT_EQ(a.refusals[0].path, "node");
  EXPECT_NE(a.refusals[0].reason.find("out of phase"), std::string::npos);
}

TEST(FillabilityTest, LazyBuilderOverHistoryIsRefused) {
  ScopedComputers computers;
  for (const char* type : {"GroupSplit", "SymbolSplit"}) {
    auto rq = parse(std::string(R"({"streamKey":"S","field":"price","node":{"type":")") +
                    type + R"(","child":{"type":"Worker","fn":"mean"}}})");
    const auto a = analyzeFill(rq, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), 1u) << type << describe(a);
    EXPECT_EQ(a.refusals[0].culprit, std::string("node type '") + type + "'");
    EXPECT_EQ(a.refusals[0].path, "node");
    EXPECT_NE(a.refusals[0].reason.find("Worker at node.child"), std::string::npos)
        << a.refusals[0].reason;

    // Over stateless children it is fine.
    auto ok = parse(std::string(R"({"streamKey":"S","field":"price","node":{"type":")") +
                    type + R"(","child":{"type":"Expr","expr":{"ref":"value"}}}})");
    EXPECT_TRUE(analyzeFill(ok, krn::util::Config{}).fillable()) << type;
  }
}

class Sink final : public krn::INode {
public:
  void onValue(const krn::StreamValue&) override {}
  void shutdown() noexcept override {}
};

// A plugin node that declares `reportsWarmup` but never answers.
class SilentNode final : public krn::INode {
public:
  explicit SilentNode(std::shared_ptr<krn::INode> d) : d_(std::move(d)) {}
  void onValue(const krn::StreamValue& sv) override { if (d_) d_->onValue(sv); }
  void shutdown() noexcept override { d_.reset(); }
private:
  std::shared_ptr<krn::INode> d_;
};

// The replay shape (pool-less Dispatcher) with a WarmupLedger on Deps.
struct Replay {
  krn::AtomicStore                           store;
  krn::Dispatcher                            disp{nullptr, &store};
  std::shared_ptr<krn::engine::WarmupLedger> ledger =
      std::make_shared<krn::engine::WarmupLedger>(krn::util::Config{});
  krn::tree::BuiltChain                      chain;
  std::int64_t                               t = 1'000'000'000;

  explicit Replay(const std::string& json) {
    krn::tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    deps.warmup     = ledger;
    auto d = parse(json);
    chain = krn::tree::buildForRequest(d, deps, std::make_shared<Sink>());
  }
  ~Replay() {
    for (auto& n : chain.keepAlive) if (n) n->shutdown();
    if (chain.head) chain.head->shutdown();
  }
  void tick(std::initializer_list<std::pair<const char*, double>> fields) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    for (const auto& [k, v] : fields)
      payload->AddMember(rapidjson::StringRef(k), v, payload->GetAllocator());
    krn::Event ev;
    ev.symbol      = "S";
    ev.payload     = payload;
    ev.eventTimeNs = (t += 1'000'000);
    disp.onTick(ev);
  }
  std::vector<std::string> pending() const { return ledger->status().pending; }
};

TEST(WarmupLedgerTest, AtomicAccessorIsWarmOnceItsKeyHasAValue) {
  Replay r(R"({"streamKey":"S","field":"px",
               "pipeline":[{"type":"AtomicAccessor","field":"bid"}]})");
  ASSERT_EQ(r.ledger->tracked(), 1u);
  EXPECT_EQ(r.pending(), std::vector<std::string>{"AtomicAccessor#0"});
  r.tick({{"px", 1.0}});
  EXPECT_EQ(r.pending(), std::vector<std::string>{"AtomicAccessor#0"});
  r.tick({{"px", 2.0}, {"bid", 5.0}});
  EXPECT_TRUE(r.ledger->status().satisfied());
}

TEST(WarmupLedgerTest, WorkerIsWarmOnceItsAccumulatorIsFull) {
  Replay r(R"({"streamKey":"S","field":"px",
               "pipeline":[{"type":"Worker","fn":"mean"}]})");
  ASSERT_EQ(r.ledger->tracked(), 1u);
  for (std::size_t i = 0; i + 1 < krn::Worker::kMaxAccumulated; ++i)
    r.tick({{"px", static_cast<double>(i)}});
  EXPECT_EQ(r.pending(), std::vector<std::string>{"Worker#0"});
  r.tick({{"px", 1.0}});
  EXPECT_TRUE(r.ledger->status().satisfied());
}

TEST(WarmupLedgerTest, PackIsWarmOnceEveryFieldHasAValue) {
  Replay r(R"({"streamKey":"S","field":"px",
               "node":{"type":"Pack","fields":{
                 "p":{"type":"Listener","field":"px"},"q":{"type":"Listener","field":"qty"}}}})");
  ASSERT_EQ(r.ledger->tracked(), 1u);
  r.tick({{"px", 1.0}});
  EXPECT_EQ(r.pending(), std::vector<std::string>{"Pack#0"});
  r.tick({{"qty", 3.0}});
  EXPECT_TRUE(r.ledger->status().satisfied());
}

// A node that declares it reports but never answers is a defect, surfaced as
// unreported — never counted as satisfied.
TEST(WarmupLedgerTest, ADeclaredButSilentNodeIsUnreportedNotSatisfied) {
  const std::string type = uniqueName("FillTestSilentNode");
  NodeTypeRegistry::registerNodeType(type,
      [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
         std::shared_ptr<krn::INode> down) -> std::shared_ptr<krn::INode> {
        return std::make_shared<SilentNode>(std::move(down));
      });
  NodeTypeRegistry::declareFill(type, FillDeclaration::replayableReportingWarmup());
  Replay r(R"({"streamKey":"S","field":"px","pipeline":[{"type":")" + type + R"("}]})");
  const auto s = r.ledger->status();
  EXPECT_FALSE(s.satisfied());
  EXPECT_EQ(s.unreported, std::vector<std::string>{type + "#0"});
}

// Window nodes are planned by span and are not tracked; live builds (no
// ledger on Deps) record nothing — covered by every other build in the binary.
TEST(WarmupLedgerTest, PlannedNodesAreNotTracked) {
  Replay r(R"({"streamKey":"S","field":"px",
               "pipeline":[{"type":"TumblingWindow","ms":1000},{"type":"VectorReducer","fn":"max"}]})");
  EXPECT_EQ(r.ledger->tracked(), 0u);
  EXPECT_TRUE(r.ledger->status().satisfied());
}

// Every node type registerBuiltinNodeTypes() registers is declared. Listed by
// hand because the registry also holds other tests' types; a builtin added
// without a declaration is caught by the corpus test below only if the corpus
// uses it, so add it here too.
TEST(FillabilityTest, EveryBuiltinNodeTypeIsDeclared) {
  for (const char* t : {"Listener", "Interval", "BucketTime", "TumblingWindow",
                        "VectorReducer", "AtomicAccessor", "Worker", "Aggregate",
                        "GroupSplit", "SymbolSplit", "Chain", "Tee", "Pack", "Field",
                        "Expr", "Filter", "Switch", "Ref", "Let"}) {
    EXPECT_TRUE(NodeTypeRegistry::contains(t)) << t;
    auto fn = NodeTypeRegistry::fillDeclaration(t);
    ASSERT_TRUE(static_cast<bool>(fn)) << t << " has no fill declaration";
    rapidjson::Document empty;
    empty.SetObject();
    // Aggregate is the one builtin refused outright (interim, ENC-1839).
    EXPECT_EQ(fn(empty, krn::util::Config{}).replayable,
              std::string(t) != "Aggregate") << t;
  }
}

// The checked-in corpus, through the real walk with no computers registered.
// Every entry gets an answer. Expected counts were measured over the JSON
// independently of the walk (a Python pass that applies the same rules to the
// corpus, with the 56 names `registerFunction` registers in
// src/core/BuiltinFunctions.cpp). An entry can earn several kinds, so each
// kind counts the entries that carry it:
//   multi-stream (D-o) 23 · Dispatcher builtin 4 · Aggregate 52 ·
//   chained history 133 · lazy builder over history 10 · fillable 82.
TEST(FillabilityTest, CorpusVerdicts) {
  ScopedComputers computers;
  std::ifstream ifs = krn::testsupport::openCorpusRequests();
  ASSERT_TRUE(ifs.is_open()) << krn::testsupport::corpusNotFoundDiagnostic();
  rapidjson::IStreamWrapper isw(ifs);
  rapidjson::Document corpus;
  corpus.ParseStream(isw);
  ASSERT_TRUE(corpus.IsArray());
  ASSERT_EQ(corpus.Size(), 272u);

  int fillable = 0, multi = 0, builtin = 0, aggregate = 0, chained = 0, lazy = 0;
  for (const auto& e : corpus.GetArray()) {
    const auto a = analyzeFill(e["request"], krn::util::Config{});
    if (a.fillable()) { ++fillable; continue; }
    bool m = false, b = false, ag = false, c = false, l = false;
    for (const auto& r : a.refusals) {
      if (r.culprit == "request" && r.reason.find("multi-symbol") != std::string::npos) m = true;
      else if (r.culprit.rfind("Dispatcher builtin '", 0) == 0) b = true;
      else if (r.culprit == "node type 'Aggregate'") ag = true;
      else if (r.reason.find("so does at least one other node") != std::string::npos) c = true;
      else if (r.reason.find("builds its children lazily") != std::string::npos) l = true;
      else ADD_FAILURE() << "corpus_id " << e["corpus_id"].GetInt() << describe(a);
    }
    multi += m; builtin += b; aggregate += ag; chained += c; lazy += l;
  }
  EXPECT_EQ(fillable, 82);
  EXPECT_EQ(multi, 23);
  EXPECT_EQ(builtin, 4);
  EXPECT_EQ(aggregate, 52);
  EXPECT_EQ(chained, 133);
  EXPECT_EQ(lazy, 10);
}

} // namespace

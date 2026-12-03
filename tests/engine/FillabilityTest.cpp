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
#include "krn/engine/EngineRegistries.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/IConnector.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/nodes/Aggregate.hpp"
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
#include <set>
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

// A provider with its as-of lookup (ENC-1892: a fillable provider needs one).
void registerAsOfProvider(const std::string& ns, double v,
                          krn::engine::ComponentFillFn fill = {}) {
  AtomicProviderRegistry::registerNamespace(
      ns, [v](const std::string&, const std::string&) { return v; },
      [v](const std::string&, const std::string&, std::int64_t) { return v; },
      std::move(fill));
}

// A provider namespace for one test, forgotten entirely (provider, declaration
// and the record that it had one) after. It implements the as-of lookup unless
// `withAsOf` is false.
class ScopedProvider {
public:
  explicit ScopedProvider(std::string ns, bool withAsOf = true) : ns_(std::move(ns)) {
    if (withAsOf) {
      registerAsOfProvider(ns_, 1.0);
    } else {
      AtomicProviderRegistry::registerNamespace(
          ns_, [](const std::string&, const std::string&) { return 1.0; });
    }
  }
  ~ScopedProvider() { AtomicProviderRegistry::forgetNamespaceForTest(ns_); }
  const std::string& ns() const { return ns_; }

private:
  std::string ns_;
};

// NoopComputer writes nothing, so it keeps ENC-1843's as-of write contract:
// declared `asOfWrites` unless a test says otherwise.
void registerComputer(const std::string& name, FillDeclaration d, bool asOfWrites = true) {
  d.asOfWrites = asOfWrites;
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
  // Registering the namespace again replaces the provider, and a replaced
  // provider starts undeclared again (unregistering alone keeps the
  // declaration — ENC-1874).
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

// ENC-1843 (chart-fill SPEC M6): a replayable computer that does not write by
// event time is exact in the fill and not in live, so it is refused, named.
TEST(FillabilityTest, ComputerNotWritingAsOfIsRefused) {
  ScopedComputers computers;
  registerComputer("test.arrival", FillDeclaration::replayableWith(), /*asOfWrites=*/false);
  registerComputer("test.asof", FillDeclaration::replayableWith());
  auto rq = parse(R"({"streamKey":"S","field":"price"})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit,
            "event computer 'test.arrival' for event type 'fill.test'");
  EXPECT_NE(a.refusals[0].reason.find("asOfWrites"), std::string::npos)
      << a.refusals[0].reason;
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

// ---------- ENC-1865: L1 sources, and non-replayable key prefixes ----------

bool hasCulprit(const FillAnalysis& a, const std::string& culprit) {
  for (const auto& r : a.refusals)
    if (r.culprit == culprit) return true;
  return false;
}

// A namespace marked not replayable for one test, unmarked after.
class ScopedNotReplayable {
public:
  explicit ScopedNotReplayable(std::string ns, std::string why = "book state")
      : ns_(std::move(ns)) {
    EXPECT_TRUE(AtomicProviderRegistry::markNotReplayable(ns_, std::move(why)));
  }
  ~ScopedNotReplayable() { AtomicProviderRegistry::unmarkNotReplayable(ns_); }
  const std::string& ns() const { return ns_; }

private:
  std::string ns_;
};

// A declaration carries its L1 sources, and the walk reports the union over
// every component it accepted: computers (always), providers (only those the
// tree reads) and nodes. Each name once, sorted.
TEST(FillabilityTest, L1SourcesAreReportedAsTheUnion) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"));
  AtomicProviderRegistry::declareFill(
      provider.ns(), FillDeclaration::replayableWith().readingL1("mbo"));
  registerComputer("test.trades.a", FillDeclaration::replayableWith().readingL1("trades"));
  registerComputer("test.trades.b", FillDeclaration::replayableWith().readingL1("trades"));
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin, FillDeclaration::replayableWith());

  // Reads the provider: trades from the computers, mbo from the provider.
  auto rq = parse(acceptanceRequest(plugin, provider.ns()));
  auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.l1Sources, (std::set<std::string>{"mbo", "trades"}));

  // Does not read it: the provider's source is not in the union.
  auto raw = parse(R"({"streamKey":"S","field":"price"})");
  a = analyzeFill(raw, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.l1Sources, (std::set<std::string>{"trades"}));

  // A node type may declare one too: the walk knows no component's kind.
  const auto source = registerPluginNode();
  NodeTypeRegistry::declareFill(source, FillDeclaration::replayableWith().readingL1("x-l1"));
  auto withNode = parse(R"({"streamKey":"S","field":"price","node":{"type":")" +
                        source + R"("}})");
  a = analyzeFill(withNode, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_EQ(a.l1Sources, (std::set<std::string>{"trades", "x-l1"}));
}

// The default is EMPTY: a component that names no source adds none. Every
// declaration the engine itself makes is a node's, and none names one.
TEST(FillabilityTest, L1SourcesDefaultToNone) {
  EXPECT_TRUE(FillDeclaration{}.l1Sources.empty());
  EXPECT_TRUE(FillDeclaration::replayableWith().l1Sources.empty());

  ScopedComputers computers;
  registerComputer("test.nosource", FillDeclaration::replayableWith(depth(0, 3)));
  auto rq = parse(R"({"streamKey":"S","field":"price",
      "node":{"type":"Interval","ms":1000,"child":{"type":"Expr","expr":{"ref":"value"}}},
      "pipeline":[{"type":"Expr","expr":{"ref":"value"}}]})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_TRUE(a.fillable()) << describe(a);
  EXPECT_TRUE(a.l1Sources.empty());
}

// An empty source name is a declaration defect: refused and named.
TEST(FillabilityTest, AnEmptyL1SourceNameIsRefused) {
  ScopedComputers computers;
  registerComputer("test.blank", FillDeclaration::replayableWith().readingL1(""));
  auto rq = parse(R"({"streamKey":"S","field":"price"})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "event computer 'test.blank' for event type 'fill.test'");
  EXPECT_NE(a.refusals[0].reason.find("empty L1 source"), std::string::npos);
}

// A tree reading a key under a namespace a plugin marked not replayable is
// unfillable, and the refusal names the prefix and the reason — wherever the
// read sits, whatever reads it, and even when a provider for the same
// namespace declares itself replayable.
TEST(FillabilityTest, ANotReplayablePrefixIsRefusedAndNamed) {
  ScopedComputers computers;
  ScopedNotReplayable mark(uniqueName("fillflow"), "rebuilt from empty on replay");
  const std::string ns = mark.ns();
  const std::string culprit = "key prefix '" + ns + "'";

  // The head Listener.
  auto head = parse(R"({"streamKey":"S","field":")" + ns + R"(.ofi"})");
  auto a = analyzeFill(head, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, culprit);
  EXPECT_EQ(a.refusals[0].path, "(head)");
  EXPECT_NE(a.refusals[0].reason.find("'" + ns + ".ofi'"), std::string::npos);
  EXPECT_NE(a.refusals[0].reason.find("rebuilt from empty on replay"), std::string::npos);

  // Deep reads: a plugin node's unknown member, a Let binding, a split's
  // child, a stage. Two reads of one prefix are one refusal.
  const auto plugin = registerPluginNode();
  NodeTypeRegistry::declareFill(plugin, FillDeclaration::replayableWith());
  const std::vector<std::pair<std::string, std::string>> deep = {
    {R"("node":{"type":")" + plugin + R"(","wrapped":{"inner":
        {"type":"AtomicAccessor","field":")" + ns + R"(.touch.bid.added"}}})",
     "node.wrapped.inner"},
    {R"("node":{"type":"Let","bindings":{"p":{"type":"Listener","field":")" + ns +
        R"(.ofi.cum"}},"body":{"type":"Ref","name":"p"}})",
     "node.bindings.p"},
    {R"("node":{"type":"GroupSplit","child":{"type":"Listener","field":")" + ns +
        R"(.sweep.x"}})",
     "node.child"},
    {R"("pipeline":[{"type":"Expr","expr":{"ref":"value"}},
                    {"type":"AtomicAccessor","field":")" + ns + R"(.meta.reordered"},
                    {"type":"AtomicAccessor","field":")" + ns + R"(.ofi"}])",
     "pipeline[1]"},
  };
  for (const auto& [body, path] : deep) {
    auto rq = parse(R"({"streamKey":"S","field":"price",)" + body + "}");
    a = analyzeFill(rq, krn::util::Config{});
    EXPECT_FALSE(a.fillable()) << body;
    int named = 0;
    for (const auto& r : a.refusals)
      if (r.culprit == culprit) {
        ++named;
        EXPECT_EQ(r.path, path) << body;
      }
    EXPECT_EQ(named, 1) << body << describe(a);
  }

  // The bare namespace, and a field-namespaced builtin over one of its keys:
  // the prefix is what is named.
  auto bare = parse(R"({"streamKey":"S","field":")" + ns + R"("})");
  EXPECT_TRUE(hasCulprit(analyzeFill(bare, krn::util::Config{}), culprit));
  krn::util::Config byField;
  byField.atomicKeyNamespaceByField = true;
  auto nsMean = parse(R"({"streamKey":"S","field":"price",
      "node":{"type":"AtomicAccessor","field":")" + ns + R"(.ofi.mean"}})");
  a = analyzeFill(nsMean, byField);
  EXPECT_TRUE(hasCulprit(a, culprit)) << describe(a);

  // The mark wins over a provider that declares itself replayable.
  {
    ScopedProvider provider(ns);
    AtomicProviderRegistry::declareFill(ns, FillDeclaration::replayableWith());
    a = analyzeFill(head, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
    EXPECT_EQ(a.refusals[0].culprit, culprit);
  }

  // A whole namespace only: a longer one sharing its text is not under it.
  auto longer = parse(R"({"streamKey":"S","field":")" + ns + R"(x.ofi"})");
  EXPECT_TRUE(analyzeFill(longer, krn::util::Config{}).fillable());
}

// The control: unmarking the namespace is the only difference.
TEST(FillabilityTest, UnmarkingThePrefixIsTheOnlyDifference) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillflow");
  auto rq = parse(R"({"streamKey":"S","field":")" + ns + R"(.ofi"})");
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());
  {
    ScopedNotReplayable mark(ns);
    EXPECT_FALSE(analyzeFill(rq, krn::util::Config{}).fillable());
  }
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());
  // A namespace is one segment.
  EXPECT_FALSE(AtomicProviderRegistry::markNotReplayable("", "x"));
  EXPECT_FALSE(AtomicProviderRegistry::markNotReplayable(ns + ".sub", "x"));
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

// ---- ENC-1764 interim refusals (Option 2): the first is lifted by ENC-1839 ----

// More than one history-holding node used to be refused, each one named. Every
// builtin history node now carries the warm/cold flag, so the same trees are
// fillable (their exactness is tests/dispatch/WarmColdFlagTest.cpp).
TEST(FillabilityTest, ChainedHistoryIsFillableOnceEveryHistoryNodeCarriesTheFlag) {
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
    EXPECT_TRUE(a.fillable()) << c.json << describe(a);
  }
}

// ENC-1839: a history-holding node that does not carry the flag is refused,
// alone or chained — a stateful node that copied its input's bit would pass a
// result built from cold inputs as warm. Named, with the reason.
TEST(FillabilityTest, HistoryNodeWithoutTheWarmColdFlagIsRefused) {
  ScopedComputers computers;
  for (const FillDeclaration& d :
       {FillDeclaration::replayableWith(depth(60 * kSec, 0)),
        FillDeclaration::replayableWith(depth(0, 5)),
        FillDeclaration::replayableReportingWarmup()}) {
    const auto plugin = registerPluginNode();
    NodeTypeRegistry::declareFill(plugin, d);
    auto rq = parse(R"({"streamKey":"S","field":"price","node":{"type":")" + plugin +
                    R"("}})");
    const auto a = analyzeFill(rq, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
    EXPECT_EQ(a.refusals[0].culprit, "node type '" + plugin + "'");
    EXPECT_EQ(a.refusals[0].path, "node");
    EXPECT_NE(a.refusals[0].reason.find("warm/cold flag"), std::string::npos)
        << a.refusals[0].reason;

    // The same declaration with the flag is fillable.
    const auto flagged = registerPluginNode();
    NodeTypeRegistry::declareFill(flagged, FillDeclaration(d).trackingWarmth());
    auto rq2 = parse(R"({"streamKey":"S","field":"price","node":{"type":")" + flagged +
                     R"("}})");
    EXPECT_TRUE(analyzeFill(rq2, krn::util::Config{}).fillable());
  }
}

// ENC-1902: an Aggregate is fillable (its barrier's phase is proven from the
// data, Aggregate.hpp) up to the arity the phase tracker covers, and reports.
TEST(FillabilityTest, AggregateIsFillableUpToTheTrackedArity) {
  ScopedComputers computers;
  auto rq = parse(R"({"streamKey":"S","field":"price",
      "node":{"type":"Aggregate","arity":2,"inputs":[
        {"type":"Listener","field":"price"},{"type":"Listener","field":"qty"}]}})");
  const auto a = analyzeFill(rq, krn::util::Config{});
  EXPECT_TRUE(a.fillable()) << describe(a);
  EXPECT_TRUE(a.nodesReportWarmup);

  std::string inputs;
  for (std::size_t i = 0; i <= krn::Aggregate::kMaxPhaseArity; ++i)
    inputs += std::string(i ? "," : "") + R"({"type":"Listener","field":"f)" +
              std::to_string(i) + R"("})";
  auto wide = parse(R"({"streamKey":"S","field":"price","node":{"type":"Aggregate","arity":)" +
                    std::to_string(krn::Aggregate::kMaxPhaseArity + 1) +
                    R"(,"inputs":[)" + inputs + "]}}");
  const auto w = analyzeFill(wide, krn::util::Config{});
  ASSERT_EQ(w.refusals.size(), 1u) << describe(w);
  EXPECT_EQ(w.refusals[0].culprit, "node type 'Aggregate'");
  EXPECT_EQ(w.refusals[0].path, "node");
  EXPECT_NE(w.refusals[0].reason.find("phase is tracked for at most"), std::string::npos)
      << w.refusals[0].reason;
}

// ENC-1902: a lazy builder over history is fillable (it reports its
// children's warm-up); a plugin lazy builder or value dropper that does not
// declare it carries silence is refused in a tree that holds history.
TEST(FillabilityTest, LazyBuilderOverHistoryIsFillable) {
  ScopedComputers computers;
  for (const char* type : {"GroupSplit", "SymbolSplit"}) {
    auto rq = parse(std::string(R"({"streamKey":"S","field":"price","node":{"type":")") +
                    type + R"(","child":{"type":"Worker","fn":"mean"}}})");
    const auto a = analyzeFill(rq, krn::util::Config{});
    EXPECT_TRUE(a.fillable()) << type << describe(a);
    EXPECT_TRUE(a.nodesReportWarmup) << type;
  }
}

TEST(FillabilityTest, APluginLazyBuilderOrDropperThatCarriesNoSilenceIsRefusedWithHistory) {
  ScopedComputers computers;
  for (const bool lazy : {true, false}) {
    const auto plugin = registerPluginNode();
    auto d = FillDeclaration::replayableWith().trackingWarmth();   // no reportsWarmup
    (lazy ? d.buildsLazily : d.dropsByValue) = true;
    NodeTypeRegistry::declareFill(plugin, d);
    auto rq = parse(R"({"streamKey":"S","field":"price","pipeline":[{"type":")" + plugin +
                    R"("},{"type":"Worker","fn":"mean"}]})");
    const auto a = analyzeFill(rq, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
    EXPECT_EQ(a.refusals[0].culprit, "node type '" + plugin + "'");
    EXPECT_NE(a.refusals[0].reason.find("carries the silence"), std::string::npos)
        << a.refusals[0].reason;

    // Over raw values alone (no history in the tree) it is exact.
    auto alone = parse(R"({"streamKey":"S","field":"price","node":{"type":")" + plugin +
                       R"("}})");
    EXPECT_TRUE(analyzeFill(alone, krn::util::Config{}).fillable()) << describe(a);

    // Declaring both makes it fillable beside history.
    const auto carrying = registerPluginNode();
    auto both = d;
    both.reportsWarmup = true;
    NodeTypeRegistry::declareFill(carrying, both);
    auto rq2 = parse(R"({"streamKey":"S","field":"price","pipeline":[{"type":")" + carrying +
                     R"("},{"type":"Worker","fn":"mean"}]})");
    EXPECT_TRUE(analyzeFill(rq2, krn::util::Config{}).fillable());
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

// ENC-1839: warm once its NEXT output's window is full of warm values — the
// newest kMaxAccumulated - 1 entries held, all warm, plus the next value.
TEST(WarmupLedgerTest, WorkerIsWarmOnceItsNextWindowIsFull) {
  Replay r(R"({"streamKey":"S","field":"px",
               "pipeline":[{"type":"Worker","fn":"mean"}]})");
  ASSERT_EQ(r.ledger->tracked(), 1u);
  for (std::size_t i = 0; i + 2 < krn::Worker::kMaxAccumulated; ++i)
    r.tick({{"px", static_cast<double>(i)}});
  EXPECT_EQ(r.pending(), std::vector<std::string>{"Worker#0"});
  r.tick({{"px", 1.0}});
  EXPECT_TRUE(r.ledger->status().satisfied());
}

// ENC-1839: a Worker fed by a cold Worker counts the cold values as cold, so it
// is not warm when its own accumulator is merely full — only once the cold
// values have aged out of it.
TEST(WarmupLedgerTest, WorkerAfterAWorkerIsWarmOnlyOnWarmValues) {
  Replay r(R"({"streamKey":"S","field":"px",
               "pipeline":[{"type":"Worker","fn":"mean"},{"type":"Worker","fn":"mean"}]})");
  ASSERT_EQ(r.ledger->tracked(), 2u);
  const std::size_t n = krn::Worker::kMaxAccumulated;
  for (std::size_t i = 0; i + 1 < n; ++i) r.tick({{"px", static_cast<double>(i)}});
  // Both accumulators are full; the second holds the first's cold outputs.
  // (The builder builds downstream first, so the second Worker is #0.)
  EXPECT_EQ(r.pending(), std::vector<std::string>{"Worker#0"});
  for (std::size_t i = 0; i + 1 < n - 1; ++i) r.tick({{"px", 1.0}});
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
    // ENC-1902: none is refused outright any more (Aggregate was, ENC-1839).
    EXPECT_TRUE(fn(empty, krn::util::Config{}).replayable) << t;
    // ENC-1865: a node reads keys, never an L1 table, so none names a source.
    EXPECT_TRUE(fn(empty, krn::util::Config{}).l1Sources.empty()) << t;
  }
}

// The checked-in corpus, through the real walk with no computers registered.
// Every entry gets an answer. Expected counts were measured over the JSON
// independently of the walk (a Python pass that applies the same rules to the
// corpus, with the 56 names `registerFunction` registers in
// src/core/BuiltinFunctions.cpp). An entry can earn several kinds, so each
// kind counts the entries that carry it:
//   multi-stream (D-o) 23 · Dispatcher builtin 4 · Aggregate 52 ·
//   lazy builder over history 10 · fillable 206.
// ENC-1839 lifted the chained-history refusal (63 entries): the 39 of them
// that carried no other refusal became fillable (167 + 39 = 206); the other
// 24 keep their other refusals.
// ENC-1902 lifted the Aggregate (52) and lazy-builder (10) refusals: every
// entry left refused carries a multi-stream or builtin refusal, and those two
// sets are disjoint, so 272 - 23 - 4 = 245 are fillable (206 + 39). No corpus
// Aggregate joins more than `Aggregate::kMaxPhaseArity` inputs.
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
      else if (r.reason.find("so does at least one other node") != std::string::npos) c = true;   // gone
      else if (r.reason.find("builds its children lazily") != std::string::npos) l = true;
      else ADD_FAILURE() << "corpus_id " << e["corpus_id"].GetInt() << describe(a);
    }
    multi += m; builtin += b; aggregate += ag; chained += c; lazy += l;
  }
  EXPECT_EQ(fillable, 245);
  EXPECT_EQ(multi, 23);
  EXPECT_EQ(builtin, 4);
  EXPECT_EQ(aggregate, 0);   // ENC-1902
  EXPECT_EQ(chained, 0);
  EXPECT_EQ(lazy, 0);        // ENC-1902
}

} // namespace

// ---------------------------------------------------------------------------
// ENC-1874 — a plugin's fill declarations hold for the life of its
// registration, whatever its lifecycle does to the provider itself.
//
// `BookPlugin` is shaped like krn-common's MarketConnector (ENC-1769): its
// `registerWith` registers a book provider declared NOT replayable, and its
// `stop()` withdraws every provider with `AtomicProviderRegistry::clear()`.
// The fill process registers plugins and never starts them; a live process
// stops them at shutdown. Neither may make a book-derived tree fillable.
namespace {

class BookPlugin final : public krn::engine::IConnector {
public:
  explicit BookPlugin(std::string ns) : ns_(std::move(ns)) {}
  std::string_view name() const override { return "fill.test.book"; }
  void registerWith(krn::engine::EngineRegistries&) override {
    AtomicProviderRegistry::registerNamespace(
        ns_, [](const std::string&, const std::string&) { return 7.0; },
        krn::engine::ComponentFillFn{[](const krn::util::Config&) {
          return FillDeclaration::notReplayable("the book is rebuilt on replay")
              .readingL1("mbo");
        }});
  }
  void start() override {}
  void stop() noexcept override {
    try { AtomicProviderRegistry::clear(); } catch (...) {}
  }

private:
  std::string ns_;
};

std::string bookTree(const std::string& ns) {
  return R"({"streamKey":"S","field":"price",
             "node":{"type":"AtomicAccessor","field":")" + ns + R"(.best.bid.price"}})";
}

// Exactly one refusal, naming the provider, carrying its declared reason.
void expectBookRefused(const FillAnalysis& a, const std::string& ns,
                       const char* when) {
  ASSERT_FALSE(a.fillable()) << when;
  ASSERT_EQ(a.refusals.size(), 1u) << when << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + ns + "'") << when;
  EXPECT_EQ(a.refusals[0].path, "node") << when;
  EXPECT_NE(a.refusals[0].reason.find("the book is rebuilt on replay"),
            std::string::npos) << when << ": " << a.refusals[0].reason;
}

} // namespace

TEST(FillabilityTest, BookTreeStaysUnfillableAfterThePluginStops) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillbook");
  BookPlugin plugin(ns);
  krn::engine::EngineRegistries regs{};
  auto rq = parse(bookTree(ns));

  plugin.registerWith(regs);                        // the fill process: never started
  expectBookRefused(analyzeFill(rq, krn::util::Config{}), ns, "registered, never started");

  plugin.stop();                                    // stopped without ever starting
  expectBookRefused(analyzeFill(rq, krn::util::Config{}), ns, "never started, then stopped");

  plugin.registerWith(regs);                        // the live process
  plugin.start();
  expectBookRefused(analyzeFill(rq, krn::util::Config{}), ns, "started");
  plugin.stop();
  expectBookRefused(analyzeFill(rq, krn::util::Config{}), ns, "started, then stopped");

  AtomicProviderRegistry::unregisterNamespace(ns);  // a single withdrawal, too
  expectBookRefused(analyzeFill(rq, krn::util::Config{}), ns, "unregistered");

  AtomicProviderRegistry::forgetNamespaceForTest(ns);
}

// A missing declaration is never fillable: a provider that was registered
// UNDECLARED and then withdrawn is still refused as undeclared, not read as a
// raw dotted field.
TEST(FillabilityTest, WithdrawnUndeclaredProviderStaysUndeclared) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillbook");
  auto rq = parse(bookTree(ns));
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 1.0; });
  AtomicProviderRegistry::clear();

  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + ns + "'");
  EXPECT_NE(a.refusals[0].reason.find("undeclared means unfillable"), std::string::npos)
      << a.refusals[0].reason;

  // Replacing a declared provider with an undeclared one, then stopping,
  // lands in the same place (the replacement's declaration is the one that
  // stands, and it has none).
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 1.0; },
      krn::engine::ComponentFillFn{[](const krn::util::Config&) {
        return FillDeclaration::replayableWith();
      }});
  AtomicProviderRegistry::registerNamespace(
      ns, [](const std::string&, const std::string&) { return 2.0; });
  AtomicProviderRegistry::unregisterNamespace(ns);
  EXPECT_FALSE(analyzeFill(rq, krn::util::Config{}).fillable());

  AtomicProviderRegistry::forgetNamespaceForTest(ns);
}

// A provider declared replayable but withdrawn resolves nothing on replay, so
// it is refused and named too — and registering it again is the only
// difference.
TEST(FillabilityTest, WithdrawnReplayableProviderIsRefusedUntilRegisteredAgain) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillbook");
  auto rq = parse(bookTree(ns));
  registerAsOfProvider(ns, 1.0,
      krn::engine::ComponentFillFn{[](const krn::util::Config&) {
        return FillDeclaration::replayableWith();
      }});
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());

  AtomicProviderRegistry::clear();
  auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + ns + "'");
  EXPECT_NE(a.refusals[0].reason.find("not registered"), std::string::npos)
      << a.refusals[0].reason;

  registerAsOfProvider(ns, 1.0,
      krn::engine::ComponentFillFn{[](const krn::util::Config&) {
        return FillDeclaration::replayableWith();
      }});
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable());

  AtomicProviderRegistry::forgetNamespaceForTest(ns);
}

// ---------------------------------------------------------------------------
// ENC-1892 — a provider is fillable only when it is declared replayable AND
// implements the as-of lookup. Declared replayable without one, a bar would
// read its newest value during a fill: look-ahead. Refused, naming it.
TEST(FillabilityTest, ReplayableProviderWithoutAsOfLookupIsRefusedAndNamed) {
  ScopedComputers computers;
  ScopedProvider  provider(uniqueName("fillns"), /*withAsOf=*/false);
  AtomicProviderRegistry::declareFill(provider.ns(), FillDeclaration::replayableWith());
  ASSERT_FALSE(AtomicProviderRegistry::hasAsOf(provider.ns()));
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "node":{"type":"AtomicAccessor","field":")" + provider.ns() + R"(.x"}})");

  const auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_FALSE(a.fillable());
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + provider.ns() + "'");
  EXPECT_EQ(a.refusals[0].path, "node");
  EXPECT_NE(a.refusals[0].reason.find("as-of lookup"), std::string::npos)
      << a.refusals[0].reason;
}

// Every registration form that declares replayable without an as-of lookup is
// refused; the one-step form with both is the control.
TEST(FillabilityTest, EveryWayToDeclareReplayableWithoutAsOfIsRefused) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillns");
  auto rq = parse(bookTree(ns));
  const krn::engine::ComponentFillFn replayable{[](const krn::util::Config&) {
    return FillDeclaration::replayableWith();
  }};
  auto plain = [](const std::string&, const std::string&) { return 1.0; };
  // Refused for exactly this reason, naming the provider.
  auto expectNoAsOf = [&](const char* when) {
    const auto a = analyzeFill(rq, krn::util::Config{});
    ASSERT_EQ(a.refusals.size(), 1u) << when << describe(a);
    EXPECT_EQ(a.refusals[0].culprit, "atomic provider '" + ns + "'") << when;
    EXPECT_NE(a.refusals[0].reason.find("as-of lookup"), std::string::npos)
        << when << ": " << a.refusals[0].reason;
  };

  // registerNamespace(ns, fn, fill)
  AtomicProviderRegistry::registerNamespace(ns, plain, replayable);
  expectNoAsOf("fn + fill");
  // registerNamespace(ns, fn, {} as-of, fill)
  AtomicProviderRegistry::registerNamespace(
      ns, plain, AtomicProviderRegistry::AsOfProviderFn{}, replayable);
  expectNoAsOf("fn + empty asOf + fill");
  // registerNamespace(ns, fn) then declareFill
  AtomicProviderRegistry::registerNamespace(ns, plain);
  AtomicProviderRegistry::declareFill(ns, FillDeclaration::replayableWith());
  expectNoAsOf("fn, then declareFill");
  // A fillable provider replaced by one with no as-of lookup, then declared.
  registerAsOfProvider(ns, 1.0, replayable);
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable()) << "control: both";
  AtomicProviderRegistry::registerNamespace(ns, plain);
  AtomicProviderRegistry::declareFill(ns, FillDeclaration::replayableWith());
  expectNoAsOf("replaced without asOf");
  // Registering the as-of lookup is the only difference.
  registerAsOfProvider(ns, 1.0, replayable);
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable()) << "control: both again";

  AtomicProviderRegistry::forgetNamespaceForTest(ns);
}

// A provider under the EMPTY namespace is read for a key with a leading '.'
// (`.x`), so the walk judges it like any other — it is not a raw field once a
// provider has been registered there.
TEST(FillabilityTest, EmptyNamespaceProviderIsJudgedNotReadAsRaw) {
  ScopedComputers computers;
  auto rq = parse(R"({"streamKey":"S","field":"price",
                      "node":{"type":"AtomicAccessor","field":".x"}})");
  AtomicProviderRegistry::forgetNamespaceForTest("");
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable()) << "control: raw";

  AtomicProviderRegistry::registerNamespace(
      "", [](const std::string&, const std::string&) { return 1.0; },
      krn::engine::ComponentFillFn{[](const krn::util::Config&) {
        return FillDeclaration::replayableWith();
      }});
  ASSERT_TRUE(AtomicProviderRegistry::tryResolve("S", ".x").has_value());
  auto a = analyzeFill(rq, krn::util::Config{});
  ASSERT_EQ(a.refusals.size(), 1u) << describe(a);
  EXPECT_EQ(a.refusals[0].culprit, "atomic provider ''");
  EXPECT_NE(a.refusals[0].reason.find("as-of lookup"), std::string::npos)
      << a.refusals[0].reason;

  registerAsOfProvider("", 1.0, krn::engine::ComponentFillFn{[](const krn::util::Config&) {
    return FillDeclaration::replayableWith();
  }});
  EXPECT_TRUE(analyzeFill(rq, krn::util::Config{}).fillable()) << "control: both";

  AtomicProviderRegistry::forgetNamespaceForTest("");
}

// The control: a dotted key under a namespace that has never had a provider
// and carries no declaration is a raw field, and stays fillable.
TEST(FillabilityTest, DottedKeyOfANamespaceThatNeverHadAProviderIsRaw) {
  ScopedComputers computers;
  const std::string ns = uniqueName("fillraw");
  auto rq = parse(bookTree(ns));
  const auto a = analyzeFill(rq, krn::util::Config{});
  EXPECT_TRUE(a.fillable()) << describe(a);
}

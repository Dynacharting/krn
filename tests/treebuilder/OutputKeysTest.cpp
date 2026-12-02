// ENC-1763 — bucketing nodes declare their output keys, and the build resolves
// them. Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-k; wire shape is
// treaty dataplane.v1.StreamKey (ENC-1758).

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionRegistry.hpp"
#include "krn/NodeRegistry.hpp"
#include "krn/OutputKey.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/nodes/Responder.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <utility>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using krn::OutputKey;
using krn::OutputKeyScalar;
using krn::engine::NodeTypeRegistry;

namespace {

// Process-global registry: a test that registers a type derives its name per
// invocation, so --gtest_repeat does not meet its own earlier run (ENC-1102).
std::string uniqueType(const char* stem) {
  static std::atomic<int> n{0};
  return std::string("Enc1763") + stem + std::to_string(n.fetch_add(1));
}

rapidjson::Document parse(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  return d;
}

std::string keysJson(const std::vector<OutputKey>& keys) {
  rapidjson::StringBuffer sb;
  rapidjson::Writer<rapidjson::StringBuffer> w(sb);
  krn::writeOutputKeysJson(w, keys);
  return sb.GetString();
}

struct PoolLess {
  krn::AtomicStore store;
  krn::Dispatcher  disp{/*threadPool=*/nullptr, &store};
  std::vector<krn::StreamValue> out;

  PoolLess() {
    krn::registerBuiltinFunctions();
    krn::registerBuiltinNodeTypes();
  }

  krn::tree::BuiltChain build(const std::string& json) {
    krn::tree::Deps deps;
    deps.store      = &store;
    deps.dispatcher = &disp;
    auto d = parse(json);
    auto responder = std::make_shared<krn::nodes::Responder>(
        [this](const krn::server::RequestKey&, const krn::StreamValue& sv) {
          out.push_back(sv);
        },
        krn::server::requestKeyInt(1));
    return krn::tree::buildForRequest(d, deps, responder);
  }

  void tick(const char* sym, double px, std::int64_t atNs) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", px, payload->GetAllocator());
    krn::Event ev;
    ev.symbol      = sym;
    ev.payload     = payload;
    ev.eventTimeNs = atNs;
    disp.onTick(ev);
  }
};

void shutdownAll(krn::tree::BuiltChain& c) {
  for (auto& n : c.keepAlive) if (n) n->shutdown();
  if (c.head) c.head->shutdown();
}

constexpr std::int64_t kMinNs = 60'000'000'000LL;

// The one-minute OHLC bar: four VectorReducers over one TumblingWindow.
constexpr const char* kOhlc = R"({
  "key":1,"streamKey":"OK1","field":"px","emit":"onBucketClose",
  "node":{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":60000}},
  "body":{"type":"Pack","fields":{
    "o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},
    "h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},
    "l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},
    "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}
})";

} // namespace

// ACCEPTANCE (build half): a time-bucketed tree resolves to exactly one key,
// the event-time key, with its grid in nanoseconds of event time.
TEST(OutputKeysTest, TimeBucketedTreeDeclaresOneEventTimeKeyWithItsGrid) {
  PoolLess p;
  auto chain = p.build(kOhlc);
  ASSERT_EQ(chain.keys.size(), 1u);
  const OutputKey& k = chain.keys[0];
  EXPECT_EQ(k.name, "time");
  EXPECT_EQ(k.dtype, OutputKey::Dtype::Int64);
  EXPECT_EQ(k.kind, OutputKey::Kind::Ordered);
  EXPECT_TRUE(k.eventTime);
  ASSERT_TRUE(k.grid.has_value());
  EXPECT_EQ(*k.grid, OutputKeyScalar::ofInt64(kMinNs));
  EXPECT_EQ(k.form, OutputKey::Form::Full);
  EXPECT_FALSE(k.compact.has_value());
  shutdownAll(chain);
}

// The declared key is the key the outputs actually carry: every emitted
// record's bucket, in the key's unit, sits on the declared grid.
TEST(OutputKeysTest, EmittedBucketsSitOnTheDeclaredGrid) {
  PoolLess p;
  auto chain = p.build(kOhlc);
  ASSERT_EQ(chain.keys.size(), 1u);
  const std::int64_t gridNs = chain.keys[0].grid->i64;
  const std::int64_t t0 = 1'764'460'800'000'000'000LL;   // a minute boundary
  for (int m = 0; m < 4; ++m)
    for (int s = 0; s < 3; ++s)
      p.tick("OK1", 1.0 + m + s, t0 + m * kMinNs + s * 10'000'000'000LL + 7);
  ASSERT_EQ(p.out.size(), 3u) << "three closed minutes";
  for (std::size_t i = 0; i < p.out.size(); ++i) {
    const std::int64_t keyNs = p.out[i].bucketStartMs * 1'000'000LL;
    EXPECT_EQ(keyNs % gridNs, 0);
    EXPECT_EQ(keyNs, t0 + static_cast<std::int64_t>(i) * kMinNs);
  }
  shutdownAll(chain);
}

// The wire shape: protojson's mapping of treaty StreamKey, byte for byte.
TEST(OutputKeysTest, KeyListJsonMatchesTreatyStreamKeyShape) {
  EXPECT_EQ(keysJson({OutputKey::eventTimeBucket(60000)}),
            R"([{"name":"time","dtype":"STREAM_KEY_DTYPE_INT64",)"
            R"("kind":"STREAM_KEY_KIND_ORDERED","grid":{"int64Value":"60000000000"},)"
            R"("eventTime":true,"encoding":{"form":"STREAM_KEY_ENCODING_FORM_FULL"}}])");

  // Every optional member, in the order and spelling of treaty's
  // stream_schema_keyed_depth.json golden.
  OutputKey price;
  price.name  = "price";
  price.dtype = OutputKey::Dtype::Float64;
  price.grid  = OutputKeyScalar::ofFloat64(0.01);
  OutputKey side;
  side.name   = "side";
  side.kind   = OutputKey::Kind::Categorical;
  side.labels = {"bid", "ask"};
  OutputKey t = OutputKey::eventTimeBucket(60000);
  t.form    = OutputKey::Form::Compact;
  t.compact = krn::OutputKeyCompact{OutputKeyScalar::ofInt64(1764460800000000000LL),
                                    OutputKeyScalar::ofInt64(kMinNs)};
  EXPECT_EQ(keysJson({t, price, side}),
            R"([{"name":"time","dtype":"STREAM_KEY_DTYPE_INT64","kind":"STREAM_KEY_KIND_ORDERED",)"
            R"("grid":{"int64Value":"60000000000"},"eventTime":true,)"
            R"("encoding":{"form":"STREAM_KEY_ENCODING_FORM_COMPACT","compact":{)"
            R"("base":{"int64Value":"1764460800000000000"},"step":{"int64Value":"60000000000"},)"
            R"("countDtype":"STREAM_KEY_COUNT_DTYPE_INT32"}}},)"
            R"({"name":"price","dtype":"STREAM_KEY_DTYPE_FLOAT64","kind":"STREAM_KEY_KIND_ORDERED",)"
            R"("grid":{"float64Value":0.01},"encoding":{"form":"STREAM_KEY_ENCODING_FORM_FULL"}},)"
            R"({"name":"side","dtype":"STREAM_KEY_DTYPE_INT64","kind":"STREAM_KEY_KIND_CATEGORICAL",)"
            R"("encoding":{"form":"STREAM_KEY_ENCODING_FORM_FULL"},"labels":["bid","ask"]}])");
}

// ACCEPTANCE (refusal half): an output that would carry two event-time keys —
// branches with different time grids merging into one output — is refused at
// build, before a single node is constructed, naming both branches and grids.
TEST(OutputKeysTest, ConflictingMergeIsRefusedAtBuildBeforeAnythingIsBuilt) {
  PoolLess p;
  const std::string probe = uniqueType("Probe");
  static std::atomic<int> built{0};
  built = 0;
  NodeTypeRegistry::registerNodeType(probe,
    [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
       std::shared_ptr<krn::INode> downstream) -> std::shared_ptr<krn::INode> {
      ++built;
      return downstream;
    });

  const std::string merge =
    R"({"key":1,"streamKey":"TT","field":"px",)"
    R"("node":{"type":"Pack","fields":{)"
    R"("a":{"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},)"
    R"("b":{"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":300000},{"type":"VectorReducer","fn":"max"}]}}},)"
    R"("pipeline":[{"type":")" + probe + R"("}]})";
  try {
    (void)p.build(merge);
    FAIL() << "two event-time keys merged into one output and built";
  } catch (const std::runtime_error& ex) {
    const std::string m = ex.what();
    EXPECT_NE(m.find("two event-time output keys"), std::string::npos) << m;
    EXPECT_NE(m.find("node.fields.a"), std::string::npos) << m;
    EXPECT_NE(m.find("node.fields.b"), std::string::npos) << m;
    EXPECT_NE(m.find("grid 60000000000 ns"), std::string::npos) << m;
    EXPECT_NE(m.find("grid 300000000000 ns"), std::string::npos) << m;
  }
  EXPECT_EQ(built.load(), 0) << "the refusal must come before any builder runs";

  // Two distinct NAMES, both event time, merging: refused too.
  const std::string other = uniqueType("Seq");
  NodeTypeRegistry::declareOutputKeys(other, [](const rapidjson::Value&) {
    OutputKey k = OutputKey::eventTimeBucket(1000);
    k.name = "t2";
    return std::vector<OutputKey>{k};
  });
  auto req = parse(R"({"streamKey":"TT","field":"px","node":{"type":"Tee","outputs":[)"
                   R"({"type":")" + other + R"("},{"type":"BucketTime","ms":1000}]}})");
  EXPECT_THROW(krn::tree::resolveOutputKeys(req), std::runtime_error);
}

// A ROLLUP is accepted: 1-minute buckets re-bucketed into 5-minute ones carry
// the 5-minute key, and that is the key every output really carries.
TEST(OutputKeysTest, RollupIsAcceptedAndReportsTheOuterKey) {
  PoolLess p;
  auto chain = p.build(R"({"key":1,"streamKey":"RU","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"},
      {"type":"TumblingWindow","periodMs":300000},{"type":"VectorReducer","fn":"max"}]})");
  ASSERT_EQ(chain.keys.size(), 1u);
  EXPECT_EQ(chain.keys[0], OutputKey::eventTimeBucket(300000));

  const std::int64_t t0 = 1'764'460'800'000'000'000LL;   // a 5-minute boundary
  for (int s = 0; s < 21 * 60; ++s) p.tick("RU", 1.0 + s, t0 + s * 1'000'000'000LL);
  ASSERT_GE(p.out.size(), 3u);
  const std::int64_t gridNs = chain.keys[0].grid->i64;
  for (const auto& sv : p.out) {
    ASSERT_NE(sv.bucketStartMs, 0);
    EXPECT_EQ((sv.bucketStartMs * 1'000'000LL) % gridNs, 0) << sv.bucketStartMs;
  }
  shutdownAll(chain);
}

// A window followed by a SAMPLER reports the sampler's key: BucketTime's own
// grid, and for Interval — which stamps no bucket — no key, because its
// outputs carry none.
//
// The samplers' children push the value they are handed (an Expr). They used
// to read the store (an AtomicAccessor), which a window ahead of the sampler
// makes look-ahead: the window hands each minute on when the next minute's
// first tick is already in the store. ENC-1852 refuses that tree
// (`TimerReaderLaterStage.ASamplerReadingAfterAWindowIsRefused`); the keys
// this test is about do not depend on the child.
TEST(OutputKeysTest, WindowThenSamplerReportsTheSamplersKey) {
  PoolLess p;
  auto bt = p.build(R"({"key":1,"streamKey":"WS","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
      {"type":"BucketTime","ms":300000,"child":{"type":"Expr","expr":{"ref":"value"}}}]})");
  ASSERT_EQ(bt.keys.size(), 1u);
  EXPECT_EQ(bt.keys[0], OutputKey::eventTimeBucket(300000));
  shutdownAll(bt);

  PoolLess q;
  auto iv = q.build(R"({"key":2,"streamKey":"WI","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"last"},
      {"type":"Interval","ms":60000,"child":{"type":"Expr","expr":{"ref":"value"}}}]})");
  EXPECT_TRUE(iv.keys.empty()) << keysJson(iv.keys);
  const std::int64_t t0 = 1'764'460'800'000'000'000LL;
  for (int s = 0; s < 20 * 60; s += 10) q.tick("WI", 2.0, t0 + s * 1'000'000'000LL);
  ASSERT_FALSE(q.out.empty());
  for (const auto& sv : q.out) EXPECT_EQ(sv.bucketStartMs, 0);
  shutdownAll(iv);
}

// A keyed branch beside a keyless one gives outputs that only sometimes
// carry the key (every merge stamps the arriving value's bucket), so no key is
// reported — and the tree is not refused. Driven, to prove the outputs mix.
TEST(OutputKeysTest, MixedKeyedAndKeylessBranchesReportNoKey) {
  PoolLess p;
  auto tee = p.build(R"({"key":1,"streamKey":"MX","field":"px","node":{"type":"Tee","outputs":[
      {"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},
      {"type":"Expr","expr":{"op":"add","args":[{"ref":"value"},0]}}]}})");
  EXPECT_TRUE(tee.keys.empty()) << keysJson(tee.keys);
  const std::int64_t t0 = 1'764'460'800'000'000'000LL;
  for (int s = 0; s < 3 * 60; ++s) p.tick("MX", 1.0, t0 + s * 1'000'000'000LL);
  std::size_t stamped = 0;
  for (const auto& sv : p.out) stamped += sv.bucketStartMs != 0;
  EXPECT_GT(stamped, 0u);
  EXPECT_LT(stamped, p.out.size()) << "the outputs must really be mixed";
  shutdownAll(tee);

  // The same for a merge of a keyed field and a keyless one in a Pack.
  krn::registerBuiltinNodeTypes();
  auto pack = parse(R"({"streamKey":"S","field":"px","node":{"type":"Pack","fields":{
      "h":{"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},
      "p":{"type":"AtomicAccessor","field":"px"}}}})");
  EXPECT_TRUE(krn::tree::resolveOutputKeys(pack).empty());
}

// A Listener after a window forwards the window's stamped values AND its own
// raw ticks: mixed, so no key.
TEST(OutputKeysTest, ListenerAfterAWindowReportsNoKey) {
  PoolLess p;
  auto chain = p.build(R"({"key":1,"streamKey":"LW","field":"px","pipeline":[
      {"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"},
      {"type":"Listener","streamKey":"LW","field":"px"}]})");
  EXPECT_TRUE(chain.keys.empty()) << keysJson(chain.keys);
  const std::int64_t t0 = 1'764'460'800'000'000'000LL;
  for (int s = 0; s < 3 * 60; ++s) p.tick("LW", 1.0, t0 + s * 1'000'000'000LL);
  std::size_t stamped = 0;
  for (const auto& sv : p.out) stamped += sv.bucketStartMs != 0;
  EXPECT_GT(stamped, 0u);
  EXPECT_LT(stamped, p.out.size());
  shutdownAll(chain);
}

// Identical declarations are one key: the same period in two branches.
TEST(OutputKeysTest, IdenticalDeclarationsMergeIntoOneKey) {
  auto req = parse(R"({"streamKey":"S","field":"px","node":{"type":"Tee","outputs":[
      {"type":"BucketTime","ms":60000},{"type":"TumblingWindow","periodMs":60000}]}})");
  krn::registerBuiltinNodeTypes();
  const auto keys = krn::tree::resolveOutputKeys(req);
  ASSERT_EQ(keys.size(), 1u);
  EXPECT_EQ(keys[0], OutputKey::eventTimeBucket(60000));
}

// A GroupSplit child is built lazily, after the ack; its keys are still
// reported, because the resolution walks the request, not the built nodes.
TEST(OutputKeysTest, GroupSplitChildKeysAreReported) {
  PoolLess p;
  auto chain = p.build(R"({"key":1,"streamKey":"G","field":"px",
      "pipeline":[{"type":"GroupSplit","child":{"type":"Chain","stages":[
        {"type":"TumblingWindow","periodMs":1000},{"type":"VectorReducer","fn":"max"}]}}]})");
  ASSERT_EQ(chain.keys.size(), 1u);
  EXPECT_EQ(chain.keys[0], OutputKey::eventTimeBucket(1000));
  shutdownAll(chain);
}

// A tree that buckets nothing declares nothing. Interval fires per bucket of
// event time but stamps no bucket on its output, so it declares no key.
TEST(OutputKeysTest, UnbucketedTreesDeclareNoKeys) {
  PoolLess p;
  auto raw = p.build(R"({"key":1,"streamKey":"U","field":"px"})");
  EXPECT_TRUE(raw.keys.empty());
  shutdownAll(raw);
  auto iv = p.build(R"({"key":2,"streamKey":"U","field":"px",
      "node":{"type":"Interval","ms":1000,"child":{"type":"AtomicAccessor","field":"px"}}})");
  EXPECT_TRUE(iv.keys.empty());
  shutdownAll(iv);
}

// P0: a new node type — here a plugin's, registered from a test — adds keys
// with ONE declaration beside its builder, and they are reported in order.
TEST(OutputKeysTest, APluginTypeDeclaresKeysWithNoOtherChange) {
  PoolLess p;
  const std::string depth = uniqueType("Depth");
  NodeTypeRegistry::registerNodeType(depth,
    [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
       std::shared_ptr<krn::INode> downstream) { return downstream; });
  NodeTypeRegistry::declareOutputKeys(depth, [](const rapidjson::Value& spec) {
    OutputKey price;
    price.name  = "price";
    price.dtype = OutputKey::Dtype::Float64;
    price.grid  = OutputKeyScalar::ofFloat64(spec["tick"].GetDouble());
    OutputKey side;
    side.name   = "side";
    side.kind   = OutputKey::Kind::Categorical;
    side.labels = {"bid", "ask"};
    return std::vector<OutputKey>{OutputKey::eventTimeBucket(60000), price, side};
  });
  auto chain = p.build(R"({"key":1,"streamKey":"D","field":"px","pipeline":[{"type":")" +
                       depth + R"(","tick":0.01}]})");
  ASSERT_EQ(chain.keys.size(), 3u);
  EXPECT_EQ(chain.keys[0].name, "time");
  EXPECT_EQ(chain.keys[1].name, "price");
  EXPECT_EQ(*chain.keys[1].grid, OutputKeyScalar::ofFloat64(0.01));
  EXPECT_EQ(chain.keys[2].name, "side");
  shutdownAll(chain);
}

// ENC-1834: Worker, Pack and Aggregate key their state by the event-time
// bucket alone and their outputs carry no other key, so a plugin's
// non-event-time key reaching one is refused at subscribe — the ack would
// otherwise promise a key no update frame can carry. The same key through a
// one-value transform (Expr) is accepted; that is the control.
TEST(OutputKeysTest, ANonTimeKeyIntoAWorkerOrJoinIsRefused) {
  krn::registerBuiltinNodeTypes();
  krn::registerBuiltinFunctions();
  const std::string depth = uniqueType("DepthJ");
  NodeTypeRegistry::registerNodeType(depth,
    [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
       std::shared_ptr<krn::INode> downstream) { return downstream; });
  NodeTypeRegistry::declareOutputKeys(depth, [](const rapidjson::Value&) {
    OutputKey price;
    price.name  = "price";
    price.dtype = OutputKey::Dtype::Float64;
    return std::vector<OutputKey>{OutputKey::eventTimeBucket(60000), price};
  });
  const std::string d = R"({"type":")" + depth + R"("})";

  auto ok = parse(R"({"streamKey":"S","field":"px","pipeline":[)" + d +
                  R"(,{"type":"Expr","expr":{"ref":"value"}}]})");
  EXPECT_EQ(krn::tree::resolveOutputKeys(ok).size(), 2u);

  const std::pair<const char*, std::string> refused[] = {
    {"Worker", R"({"streamKey":"S","field":"px","pipeline":[)" + d +
               R"(,{"type":"Worker","fn":"last"}]})"},
    {"Pack", R"({"streamKey":"S","field":"px","node":{"type":"Pack","fields":{"a":)" + d +
             R"(,"b":)" + d + "}}}"},
    {"Aggregate", R"({"streamKey":"S","field":"px","node":{"type":"Aggregate","arity":2,"fn":"sum","inputs":[)" +
                  d + "," + d + "]}}"},
  };
  for (const auto& [type, json] : refused) {
    auto rq = parse(json);
    try {
      (void)krn::tree::resolveOutputKeys(rq);
      ADD_FAILURE() << type << " accepted a non-event-time key it cannot carry";
    } catch (const std::runtime_error& ex) {
      const std::string m = ex.what();
      EXPECT_NE(m.find(type), std::string::npos) << m;
      EXPECT_NE(m.find("'price'"), std::string::npos) << m;
      EXPECT_NE(m.find("ENC-1834"), std::string::npos) << m;
    }
  }
}

// Each declared key is held to treaty's per-key rules, so a bad declaration is
// refused in krn rather than rejected downstream as a malformed schema.
TEST(OutputKeysTest, InvalidDeclarationsAreRefused) {
  auto refuses = [](OutputKey k, const char* needle) {
    const std::string t = uniqueType("Bad");
    NodeTypeRegistry::declareOutputKeys(t, [k](const rapidjson::Value&) {
      return std::vector<OutputKey>{k};
    });
    auto req = parse(R"({"streamKey":"S","field":"px","node":{"type":")" + t + R"("}})");
    try {
      (void)krn::tree::resolveOutputKeys(req);
      ADD_FAILURE() << "accepted a key that should break: " << needle;
    } catch (const std::runtime_error& ex) {
      EXPECT_NE(std::string(ex.what()).find(needle), std::string::npos) << ex.what();
    }
  };

  OutputKey k = OutputKey::eventTimeBucket(1000);
  k.name = "";                            refuses(k, "non-empty name");
  k.name = "x";                           refuses(k, "reserved");
  k = OutputKey::eventTimeBucket(1000);
  k.dtype = OutputKey::Dtype::Float64;
  k.grid  = OutputKeyScalar::ofFloat64(1e9);  refuses(k, "ORDERED INT64");
  k = OutputKey::eventTimeBucket(1000);
  k.grid = OutputKeyScalar::ofInt64(0);   refuses(k, "grid must be > 0");
  k.grid = OutputKeyScalar::ofFloat64(1); refuses(k, "INT64 arm");
  k = OutputKey::eventTimeBucket(1000);
  k.form = OutputKey::Form::Compact;      refuses(k, "COMPACT");
  OutputKey c;
  c.name = "c";
  c.kind = OutputKey::Kind::Categorical;
  c.grid = OutputKeyScalar::ofInt64(1);   refuses(c, "may not declare a grid");
  OutputKey o;
  o.name = "o";
  o.labels = {"a"};                       refuses(o, "may not declare labels");
  OutputKey f;
  f.name  = "f";
  f.dtype = OutputKey::Dtype::Float64;
  f.grid  = OutputKeyScalar::ofFloat64(std::numeric_limits<double>::infinity());
                                          refuses(f, "finite");

  // A declaration that throws is a refusal naming the node, not a crash.
  const std::string t = uniqueType("Throws");
  NodeTypeRegistry::declareOutputKeys(t, [](const rapidjson::Value&) -> std::vector<OutputKey> {
    throw std::runtime_error("no tick");
  });
  auto req = parse(R"({"streamKey":"S","field":"px","node":{"type":")" + t + R"("}})");
  try {
    (void)krn::tree::resolveOutputKeys(req);
    ADD_FAILURE() << "a throwing declaration was accepted";
  } catch (const std::runtime_error& ex) {
    EXPECT_NE(std::string(ex.what()).find("no tick"), std::string::npos) << ex.what();
    EXPECT_NE(std::string(ex.what()).find(t), std::string::npos) << ex.what();
  }
}

// Branches carrying different non-event-time keys into one output are refused.
TEST(OutputKeysTest, DifferingDeclarationsOfOneKeyAreRefused) {
  const std::string a = uniqueType("PxA");
  const std::string b = uniqueType("PxB");
  for (const auto& [t, tick] : {std::pair{a, 0.01}, std::pair{b, 0.05}}) {
    NodeTypeRegistry::declareOutputKeys(t, [tick = tick](const rapidjson::Value&) {
      OutputKey price;
      price.name  = "price";
      price.dtype = OutputKey::Dtype::Float64;
      price.grid  = OutputKeyScalar::ofFloat64(tick);
      return std::vector<OutputKey>{price};
    });
  }
  auto req = parse(R"({"streamKey":"S","field":"px","node":{"type":"Tee","outputs":[{"type":")" + a +
                   R"("},{"type":")" + b + R"("}]}})");
  try {
    (void)krn::tree::resolveOutputKeys(req);
    ADD_FAILURE() << "two differing 'price' keys were accepted";
  } catch (const std::runtime_error& ex) {
    EXPECT_NE(std::string(ex.what()).find("carry different keys"), std::string::npos) << ex.what();
  }
}

// A request nested past the walk's bound is refused, never truncated.
TEST(OutputKeysTest, OverDeepRequestIsRefusedNotTruncated) {
  krn::registerBuiltinNodeTypes();
  std::string node = R"({"type":"TumblingWindow","periodMs":1000})";
  for (int i = 0; i < 140; ++i) node = R"({"type":"Chain","stages":[)" + node + "]}";
  auto req = parse(R"({"streamKey":"S","field":"px","node":)" + node + "}");
  EXPECT_THROW(krn::tree::resolveOutputKeys(req), std::runtime_error);
}

// Only the pipeline spelling the builder builds is read: the first of
// `pipeline` / `stages` that is an array. A `stages` beside a `pipeline` is
// never built, so it declares nothing.
TEST(OutputKeysTest, AnUnbuiltStagesSpellingDeclaresNothing) {
  krn::registerBuiltinNodeTypes();
  auto empty = parse(R"({"streamKey":"S","field":"px","pipeline":[],
      "stages":[{"type":"TumblingWindow","periodMs":60000}]})");
  EXPECT_TRUE(krn::tree::resolveOutputKeys(empty).empty());
  auto both = parse(R"({"streamKey":"S","field":"px",
      "pipeline":[{"type":"TumblingWindow","periodMs":60000}],
      "stages":[{"type":"TumblingWindow","periodMs":300000}]})");
  const auto keys = krn::tree::resolveOutputKeys(both);
  ASSERT_EQ(keys.size(), 1u);
  EXPECT_EQ(keys[0], OutputKey::eventTimeBucket(60000));
}

// First-wins, like the builder: a later declaration cannot replace the keys
// of a type, so the engine's BucketTime keeps its own.
TEST(OutputKeysTest, DeclarationsAreFirstWins) {
  krn::registerBuiltinNodeTypes();
  EXPECT_FALSE(NodeTypeRegistry::declareOutputKeys("BucketTime",
      [](const rapidjson::Value&) { return std::vector<OutputKey>{}; }));
  auto req = parse(R"({"streamKey":"S","field":"px","pipeline":[{"type":"BucketTime","ms":1000}]})");
  const auto keys = krn::tree::resolveOutputKeys(req);
  ASSERT_EQ(keys.size(), 1u);
  EXPECT_EQ(keys[0], OutputKey::eventTimeBucket(1000));
}

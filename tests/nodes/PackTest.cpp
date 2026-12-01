#include "krn/nodes/Pack.hpp"
#include "krn/StreamValue.hpp"
#include "krn/nodes/INode.hpp"
#include <gtest/gtest.h>
#include <stdexcept>
#include <memory>
#include <string>
#include <vector>

using namespace krn;

namespace {

class Sink : public INode {
public:
  std::vector<StreamValue> received;
  void onValue(const StreamValue& sv) override { received.push_back(sv); }
  void shutdown() noexcept override {}
};

// Build a Pack with `names` fields wired to fresh ports; returns the ports so
// the test can drive each field independently.
std::shared_ptr<Pack> makePack(const std::vector<std::string>& names,
                               std::shared_ptr<INode> sink,
                               std::vector<std::shared_ptr<INode>>& ports) {
  auto pack = std::make_shared<Pack>(names, std::move(sink));
  for (std::size_t i = 0; i < names.size(); ++i) {
    auto p = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), i);
    pack->addPort(p);
    ports.push_back(p);
  }
  return pack;
}

double field(const StreamValue& sv, const char* key) {
  const Record& r = std::get<Record>(sv.value);
  const ArgType* f = recordFind(r, key);
  return std::get<double>(*f);
}

} // namespace

TEST(PackTest, EmitsOnlyWhenAllFieldsSeen) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0});
  EXPECT_TRUE(sink->received.empty());        // incomplete

  ports[1]->onValue(StreamValue{"S", 2.0});
  ASSERT_EQ(sink->received.size(), 1u);        // now complete
  EXPECT_EQ(sink->received[0].symbol, "S");
  EXPECT_DOUBLE_EQ(field(sink->received[0], "a"), 1.0);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "b"), 2.0);
}

TEST(PackTest, ReEmitsLatestOnSubsequentUpdate) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0});
  ports[1]->onValue(StreamValue{"S", 2.0});   // emit {a:1,b:2}
  ports[0]->onValue(StreamValue{"S", 5.0});   // emit {a:5,b:2}

  ASSERT_EQ(sink->received.size(), 2u);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "a"), 5.0);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "b"), 2.0);
}

TEST(PackTest, FieldOrderFollowsDeclaration) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePack({"o", "h", "l", "c"}, sink, ports);

  ports[3]->onValue(StreamValue{"S", 4.0});
  ports[1]->onValue(StreamValue{"S", 2.0});
  ports[0]->onValue(StreamValue{"S", 1.0});
  ports[2]->onValue(StreamValue{"S", 3.0});   // completes

  ASSERT_EQ(sink->received.size(), 1u);
  const Record& r = std::get<Record>(sink->received[0].value);
  ASSERT_EQ(r.fields.size(), 4u);
  EXPECT_EQ(r.fields[0].name, "o");
  EXPECT_EQ(r.fields[1].name, "h");
  EXPECT_EQ(r.fields[2].name, "l");
  EXPECT_EQ(r.fields[3].name, "c");
}

TEST(PackTest, SymbolsAreIndependent) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"X", 1.0});
  ports[0]->onValue(StreamValue{"Y", 9.0});
  EXPECT_TRUE(sink->received.empty());          // neither symbol complete

  ports[1]->onValue(StreamValue{"Y", 8.0});     // only Y completes
  ASSERT_EQ(sink->received.size(), 1u);
  EXPECT_EQ(sink->received[0].symbol, "Y");
  EXPECT_DOUBLE_EQ(field(sink->received[0], "a"), 9.0);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "b"), 8.0);
}

TEST(PackTest, DropsAfterShutdown) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0});
  pack->shutdown();
  ports[1]->onValue(StreamValue{"S", 2.0});     // dropped — no emit
  EXPECT_TRUE(sink->received.empty());
}

TEST(PackTest, PortDoesNotKeepPackAlive) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  std::weak_ptr<Pack> weak;
  {
    auto pack = makePack({"a"}, sink, ports);
    weak = pack;
    EXPECT_FALSE(weak.expired());
  }
  // Pack dropped; the port's weak_ptr must not have kept it alive.
  EXPECT_TRUE(weak.expired());
  // Calling a now-orphaned port is a safe no-op.
  ports[0]->onValue(StreamValue{"S", 1.0});
  EXPECT_TRUE(sink->received.empty());
}

// ═══ ENC-1292 — the DECLARED correlation key ═════════════════════════════════
//
// SPEC specs/2026-09-20-krn-join-correctness D1, section 1.1 defect 3, Q6.
// `Pack{a:AAPL, b:MSFT}` with 6 ticks on each side emitted 0 records, forever,
// silently — measured on the real node. It keys on `sv.symbol` exactly as
// `Aggregate` did, so it gets exactly the same declared key.

namespace {
std::shared_ptr<Pack> makePackBy(const std::vector<std::string>& names,
                                 std::shared_ptr<INode> sink,
                                 std::vector<std::shared_ptr<INode>>& ports,
                                 JoinBy by, const char* outKey) {
  auto pack = std::make_shared<Pack>(names, std::move(sink), by, outKey);
  for (std::size_t i = 0; i < names.size(); ++i) {
    auto p = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), i);
    pack->addPort(p);
    ports.push_back(p);
  }
  return pack;
}
} // namespace

TEST(PackTest, ByStreamKeyIsTheDefaultAndNeverAssemblesAcrossSymbols) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePackBy({"a", "b"}, sink, ports, JoinBy::StreamKey, "AAPL");
  EXPECT_EQ(pack->by(), JoinBy::StreamKey);

  ports[0]->onValue(StreamValue{"AAPL", 1000.0});
  ports[1]->onValue(StreamValue{"MSFT", 5000.0});
  EXPECT_TRUE(sink->received.empty())
      << "under the default the two symbols hold two independent states and "
         "neither completes — the pre-ENC-1292 behaviour D6 preserves";
}

TEST(PackTest, ByNoneAssemblesOneRecordAcrossTwoStreamKeys) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makePackBy({"a", "b"}, sink, ports, JoinBy::None, "AAPL");
  ASSERT_EQ(pack->by(), JoinBy::None);

  ports[0]->onValue(StreamValue{"AAPL", 1000.0});
  EXPECT_TRUE(sink->received.empty());

  ports[1]->onValue(StreamValue{"MSFT", 5000.0});
  ASSERT_EQ(sink->received.size(), 1u)
      << "Pack{a:AAPL, b:MSFT} emitted nothing — the defect this clears";
  EXPECT_DOUBLE_EQ(field(sink->received[0], "a"), 1000.0);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "b"), 5000.0);
  // SPEC Q6: one stable identity, not the symbol that happened to complete it.
  EXPECT_EQ(sink->received[0].symbol, "AAPL");
}

TEST(PackTest, ByNoneWithNoOutputStreamKeyIsRefused) {
  auto sink = std::make_shared<Sink>();
  EXPECT_THROW(Pack({"a"}, sink, JoinBy::None, ""), std::invalid_argument);
  EXPECT_NO_THROW(Pack({"a"}, sink, JoinBy::StreamKey, ""));
}

// ─── ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 ────────────────
// emit:"onBucketClose" — exactly one complete record per bucket, every field
// from that bucket. OnUpdate (the default) is every test above, unchanged.

namespace {

std::shared_ptr<Pack> makeBucketClosePack(const std::vector<std::string>& names,
                                          std::shared_ptr<INode> sink,
                                          std::vector<std::shared_ptr<INode>>& ports) {
  auto pack = std::make_shared<Pack>(names, std::move(sink), JoinBy::StreamKey,
                                     "", EmitPolicy::OnBucketClose);
  for (std::size_t i = 0; i < names.size(); ++i) {
    auto p = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), i);
    pack->addPort(p);
    ports.push_back(p);
  }
  return pack;
}

} // namespace

TEST(PackTest, DefaultEmitPolicyIsOnUpdate) {
  auto sink = std::make_shared<Sink>();
  EXPECT_EQ(Pack({"a"}, sink).emit(), EmitPolicy::OnUpdate);
}

TEST(PackTest, OnBucketCloseEmitsOneRecordPerBucketNeverMixingBuckets) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"o", "c"}, sink, ports);
  ASSERT_EQ(pack->emit(), EmitPolicy::OnBucketClose);

  // Bucket 1000: first field alone is incomplete; the second completes it.
  ports[0]->onValue(StreamValue{"S", 1.0, 1000});
  EXPECT_TRUE(sink->received.empty());
  ports[1]->onValue(StreamValue{"S", 2.0, 1000});
  ASSERT_EQ(sink->received.size(), 1u);
  EXPECT_EQ(sink->received[0].bucketStartMs, 1000);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "o"), 1.0);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "c"), 2.0);

  // Bucket 2000's leading field: under onUpdate this would emit {o:3, c:2},
  // a torn record stamped 2000. Under onBucketClose it must not.
  ports[0]->onValue(StreamValue{"S", 3.0, 2000});
  EXPECT_EQ(sink->received.size(), 1u) << "a mixed-bucket record was emitted";
  ports[1]->onValue(StreamValue{"S", 4.0, 2000});
  ASSERT_EQ(sink->received.size(), 2u);
  EXPECT_EQ(sink->received[1].bucketStartMs, 2000);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "o"), 3.0);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "c"), 4.0);
}

// ENC-1762 / chart-fill SPEC D-g: a closed bucket is only logical. This test
// replaced ENC-1720's "OnBucketCloseEmitsABucketAtMostOnceAndNeverGoesBack",
// which pinned the lock D-g removes.
TEST(PackTest, OnBucketCloseReEmitsAStragglerForAnAlreadyEmittedBucket) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0, 2000});
  ports[1]->onValue(StreamValue{"S", 2.0, 2000});
  ASSERT_EQ(sink->received.size(), 1u);

  // A later value for the same, already-emitted bucket emits it again, with
  // the update in it.
  ports[1]->onValue(StreamValue{"S", 9.0, 2000});
  ASSERT_EQ(sink->received.size(), 2u) << "an emitted bucket refused an update";
  EXPECT_EQ(sink->received[1].bucketStartMs, 2000);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "a"), 1.0);
  EXPECT_DOUBLE_EQ(field(sink->received[1], "b"), 9.0);

  // A complete set for an OLDER bucket (a late straggler) is emitted under
  // that older bucket's key — once complete, and not before.
  ports[0]->onValue(StreamValue{"S", 5.0, 1000});
  EXPECT_EQ(sink->received.size(), 2u) << "a mixed-bucket record was emitted";
  ports[1]->onValue(StreamValue{"S", 6.0, 1000});
  ASSERT_EQ(sink->received.size(), 3u) << "a closed bucket refused a straggler";
  EXPECT_EQ(sink->received[2].bucketStartMs, 1000);
  EXPECT_DOUBLE_EQ(field(sink->received[2], "a"), 5.0);
  EXPECT_DOUBLE_EQ(field(sink->received[2], "b"), 6.0);

  // The next bucket still emits.
  ports[0]->onValue(StreamValue{"S", 7.0, 3000});
  ports[1]->onValue(StreamValue{"S", 8.0, 3000});
  ASSERT_EQ(sink->received.size(), 4u);
  EXPECT_EQ(sink->received[3].bucketStartMs, 3000);

  // No node stamps a watermark; the Responder does (ResponderTest).
  for (const auto& sv : sink->received) EXPECT_EQ(sv.watermarkNs, 0);
}

TEST(PackTest, OnBucketCloseSkipsABucketAFieldNeverReached) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0, 1000});   // b never arrives for 1000
  ports[0]->onValue(StreamValue{"S", 2.0, 2000});
  ports[1]->onValue(StreamValue{"S", 3.0, 2000});
  ASSERT_EQ(sink->received.size(), 1u) << "only bucket 2000 is complete";
  EXPECT_EQ(sink->received[0].bucketStartMs, 2000);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "a"), 2.0);
  EXPECT_DOUBLE_EQ(field(sink->received[0], "b"), 3.0);
}

TEST(PackTest, OnBucketCloseKeepsBucketsPerSymbol) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"X", 1.0, 1000});
  ports[0]->onValue(StreamValue{"Y", 2.0, 1000});
  ports[1]->onValue(StreamValue{"Y", 3.0, 1000});
  ASSERT_EQ(sink->received.size(), 1u);
  EXPECT_EQ(sink->received[0].symbol, "Y");
  ports[1]->onValue(StreamValue{"X", 4.0, 1000});
  ASSERT_EQ(sink->received.size(), 2u);
  EXPECT_EQ(sink->received[1].symbol, "X");
}

TEST(PackTest, OnBucketCloseWithNoBucketBasisEmitsNothing) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0});   // bucketStartMs 0
  ports[1]->onValue(StreamValue{"S", 2.0});
  ports[1]->onValue(StreamValue{"S", 3.0});
  EXPECT_TRUE(sink->received.empty())
      << "with no bucket there is no bucket to close";
}

TEST(PackTest, OnBucketCloseWithOneUnbucketedFieldEmitsNothing) {
  auto sink = std::make_shared<Sink>();
  std::vector<std::shared_ptr<INode>> ports;
  auto pack = makeBucketClosePack({"a", "b"}, sink, ports);

  ports[0]->onValue(StreamValue{"S", 1.0});          // stamp 0
  ports[1]->onValue(StreamValue{"S", 2.0, 1000});    // bucketed completes it
  ports[1]->onValue(StreamValue{"S", 3.0, 2000});
  EXPECT_TRUE(sink->received.empty())
      << "a field with no bucket basis can never share a bucket";
}

// ENC-1867 / SPEC specs/2026-12-01-chart-fill §2.7, D-o (refuse, never
// approximate; never a silent empty key).
//
// With `storeWriteElision` on, the Dispatcher seals the store's pull-read set
// on its first tick. A `GroupSplit` builds its child per key when that key's
// first value arrives — after that tick — so a child that pull-reads the store
// (`AtomicAccessor`) asks to declare a read on a sealed set and throws, for
// every key. ENC-1863's build-time probe could not see it: the probe declares
// on its own sandbox store, which nothing seals. The request built, and every
// key emitted nothing.
//
// Now the split is refused at build. Each refusal is paired with a control
// that builds and emits, so a refusal cannot pass by refusing everything:
// the same reader as the request's own `node` under elision, the same split
// with elision off, and the same split reading through a `Listener`.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/util/Config.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

using namespace krn;

namespace {

class Sink final : public INode {
public:
  void onValue(const StreamValue&) override { ++values; }
  void shutdown() noexcept override {}
  std::atomic<int> values{0};
};

struct Built {
  std::string error;              // empty when the request built
  std::size_t subsAfter{0};       // subscriptions left after a refusal
  int         sinkValues{0};      // values that reached the sink (built case)
  int         tickThrows{0};      // ticks a per-key build threw out of
};

enum class Seal { kNone, kElide, kPreSealed };

std::string request(const std::string& node) {
  return R"({"streamKey":"BTC","field":"px","node":)" + node + "}";
}
std::string split(const std::string& child) {
  return R"({"type":"GroupSplit","child":)" + child + "}";
}

// Pool-less Dispatcher (the fill's replay shape), so a per-key build that
// throws unwinds out of `onTick` and is counted rather than lost on a pool.
Built build(const std::string& json, Seal seal) {
  Built b;
  AtomicStore store;
  util::Config cfg;
  cfg.storeWriteElision = (seal == Seal::kElide);
  Dispatcher disp(/*threadPool=*/nullptr, &store, cfg);
  if (seal == Seal::kPreSealed) store.sealReads();
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink = std::make_shared<Sink>();
  tree::BuiltChain chain;
  try {
    chain = tree::buildForRequest(d, deps, sink);
  } catch (const std::exception& ex) {
    b.error     = ex.what();
    b.subsAfter = disp.subscriptionCount();
    return b;
  }
  constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;
  for (std::int64_t t = 0; t <= 5 * 60'000; t += 15'000) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px",  100.0 + static_cast<double>(t / 15'000), payload->GetAllocator());
    payload->AddMember("qty", 500.0 + static_cast<double>(t / 15'000), payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t) * 1'000'000;
    try { disp.onTick(ev); } catch (const std::exception&) { ++b.tickThrows; }
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  b.sinkValues = sink->values.load();
  return b;
}

const std::string kAA  = R"({"type":"AtomicAccessor","field":"px"})";
const char*       kMsg = "storeWriteElision is on";

void expectRefused(const std::string& node, Seal seal) {
  const Built b = build(request(node), seal);
  ASSERT_FALSE(b.error.empty()) << "built silently: " << node;
  EXPECT_NE(b.error.find(kMsg), std::string::npos) << b.error;
  EXPECT_NE(b.error.find("ENC-1867"), std::string::npos) << b.error;
  EXPECT_EQ(b.subsAfter, 0u) << "the refusal left a subscription";
}

void expectBuildsAndEmits(const std::string& node, Seal seal) {
  const Built b = build(request(node), seal);
  ASSERT_TRUE(b.error.empty()) << node << " -> " << b.error;
  EXPECT_GT(b.sinkValues, 0) << "built, but emitted nothing: " << node;
  EXPECT_EQ(b.tickThrows, 0);
}

// --- The ticket's shape and its controls ------------------------------------

TEST(GroupSplitElisionRefusal, ControlAReaderAsTheRequestsNodeBuildsAndEmits) {
  expectBuildsAndEmits(kAA, Seal::kElide);
}

TEST(GroupSplitElisionRefusal, AReaderInASplitChildIsRefusedUnderElision) {
  expectRefused(split(kAA), Seal::kElide);
}

// The same split with elision off builds and emits — the refusal is about the
// sealed read set, not the shape.
TEST(GroupSplitElisionRefusal, ControlTheSameSplitWithoutElisionBuildsAndEmits) {
  expectBuildsAndEmits(split(kAA), Seal::kNone);
}

// The workaround the message names: a push read inside the child.
TEST(GroupSplitElisionRefusal, ControlAListenerInTheChildBuildsAndEmitsUnderElision) {
  expectBuildsAndEmits(split(R"({"type":"Listener","field":"qty"})"), Seal::kElide);
}

// An already-declared key is no exception: the same read is the request's own
// branch here, declared at build, and the split is still refused. Which keys
// the data brings is not known at build, so the build cannot depend on it.
TEST(GroupSplitElisionRefusal, AnAlreadyDeclaredReadIsStillRefusedInASplit) {
  const Built b = build(request(R"({"type":"Tee","outputs":[)" + kAA + "," +
                                split(kAA) + "]}"), Seal::kElide);
  ASSERT_FALSE(b.error.empty()) << "built silently";
  EXPECT_NE(b.error.find("ENC-1867"), std::string::npos) << b.error;
}

// --- Every position the reader can take inside the child --------------------

// The deliberate over-refusal: a child reader with a fixed `streamKey` that
// another branch already declared would build per key and emit. Refused anyway,
// because the split's build would then depend on the rest of the tree.
TEST(GroupSplitElisionRefusal, AFixedKeyReaderAnotherBranchDeclaredIsStillRefused) {
  const std::string fixed = R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"})";
  expectRefused(R"({"type":"Tee","outputs":[)" + fixed + "," + split(fixed) + "]}",
                Seal::kElide);
}

TEST(GroupSplitElisionRefusal, AnExplicitStreamKeyOnTheChildReaderIsRefused) {
  expectRefused(split(R"({"type":"AtomicAccessor","streamKey":"BTC","field":"px"})"),
                Seal::kElide);
}

TEST(GroupSplitElisionRefusal, AReaderBesideAListenerInATeeIsRefused) {
  expectRefused(split(R"({"type":"Tee","outputs":[{"type":"Listener","field":"qty"},)" +
                      kAA + "]}"), Seal::kElide);
}

TEST(GroupSplitElisionRefusal, AReaderAsATimersChildInTheSplitIsRefused) {
  expectRefused(split(R"({"type":"BucketTime","ms":60000,"child":)" + kAA + "}"),
                Seal::kElide);
}

TEST(GroupSplitElisionRefusal, AReaderAtAChainsHeadInTheSplitIsRefused) {
  expectRefused(split(R"({"type":"Chain","stages":[)" + kAA +
                      R"(,{"type":"Worker","fn":"last"}]})"), Seal::kElide);
}

// A split nested in the child: its own probe must see the request's elision
// (the outer probe's sandbox Dispatcher carries it), or the inner reader's
// declaration lands on the inner sandbox store and nothing refuses it.
TEST(GroupSplitElisionRefusal, AReaderInANestedSplitIsRefused) {
  expectRefused(split(split(kAA)), Seal::kElide);
}

TEST(GroupSplitElisionRefusal, ControlANestedSplitWithoutElisionBuildsAndEmits) {
  expectBuildsAndEmits(split(split(kAA)), Seal::kNone);
}

// A store whose read set is already sealed is refused the same way, whatever
// the Dispatcher's own setting.
TEST(GroupSplitElisionRefusal, AReaderInASplitOnAnAlreadySealedStoreIsRefused) {
  expectRefused(split(kAA), Seal::kPreSealed);
}

} // namespace

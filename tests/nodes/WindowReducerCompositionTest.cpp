// Integration: VectorReducer ← TumblingWindow end-to-end. Drives scalars
// into TumblingWindow, sleeps past a boundary, asserts the recorder
// downstream of VectorReducer received a scalar equal to the reducer
// applied to the bucket contents.
//
// Also asserts TreeBuilder::buildForRequest accepts the equivalent JSON
// config — proving the pipeline-stage wiring (no `input` key — flat
// `pipeline:[...]` array, reverse-iterated) resolves both new node types.

#include "krn/nodes/TumblingWindow.hpp"
#include "krn/nodes/VectorReducer.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/nodes/INode.hpp"
#include "krn/StreamValue.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <variant>
#include <vector>

using namespace krn;
using namespace std::chrono_literals;

namespace {

class ScalarRecorder : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    if (auto* d = std::get_if<double>(&sv.value)) {
      values_.push_back(*d);
    }
  }
  void shutdown() noexcept override {}
  std::vector<double> snapshot() const {
    std::lock_guard<std::mutex> lk(mx_);
    return values_;
  }
private:
  mutable std::mutex mx_;
  std::vector<double> values_;
};

} // namespace

// End-to-end: 10 values pushed in one window -> VectorReducer(max) -> 5.0.
// The window closes on event time (ENC-1761): ten values inside one 100 ms
// bucket, then one value in the next bucket closes it — exactly one emit.
TEST(WindowReducerCompositionTest, MaxOverWindowEmitsExpectedScalar) {
  auto rec = std::make_shared<ScalarRecorder>();
  auto fn  = FunctionMap::instance().getFunction("max");
  auto reducer = std::make_shared<VectorReducer>(fn, rec);
  auto window  = std::make_shared<TumblingWindow>(100ms, reducer);

  constexpr std::int64_t kT0Ns = 1'789'862'400'000'000'000LL;
  constexpr std::int64_t kMsNs = 1'000'000LL;
  for (int i = 1; i <= 5; ++i) {
    window->onValue(StreamValue{"NEXO", ArgType{static_cast<double>(i)}, 0, kT0Ns + i * kMsNs});
    window->onValue(StreamValue{"NEXO", ArgType{static_cast<double>(i)}, 0, kT0Ns + (i + 50) * kMsNs});
  }
  window->onValue(StreamValue{"NEXO", ArgType{-1.0}, 0, kT0Ns + 100 * kMsNs});

  auto values = rec->snapshot();
  ASSERT_EQ(values.size(), 1u);
  EXPECT_DOUBLE_EQ(values[0], 5.0);

  window->shutdown();
  reducer->shutdown();
}

// The same shape via TreeBuilder JSON: a Listener clock with a
// pipeline of TumblingWindow → VectorReducer must build to a non-null
// head without exceptions. We don't drive data through this chain (that
// path needs a Dispatcher + real feed event) — the assertion is "the
// JSON shape resolves end-to-end through the node registries."
TEST(WindowReducerCompositionTest, TreeBuilderResolvesComposedJson) {
  rt::ThreadPool pool(1);
  AtomicStore store;
  Dispatcher disp(&pool, &store);
  tree::Deps deps;
  deps.pool = &pool;
  deps.store = &store;
  deps.dispatcher = &disp;

  struct NullNode : INode {
    void onValue(const StreamValue&) override {}
    void shutdown() noexcept override {}
  };
  auto terminal = std::make_shared<NullNode>();

  // Listener-on-bare-key + pipeline of TumblingWindow → VectorReducer.
  // The reverse-iteration in buildForRequest wires each stage's downstream.
  const char* json = R"({
    "streamKey": "NEXO",
    "field": "lastPrice",
    "pipeline": [
      { "type": "TumblingWindow", "periodMs": 1000 },
      { "type": "VectorReducer", "fn": "max" }
    ]
  })";
  rapidjson::Document spec;
  spec.Parse(json);
  ASSERT_FALSE(spec.HasParseError());

  auto chain = tree::buildForRequest(spec, deps, terminal);
  EXPECT_NE(chain.head, nullptr);
  EXPECT_GE(chain.keepAlive.size(), 3u); // terminal + reducer + window (+ listener head)

  pool.shutdown();
}

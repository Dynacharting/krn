// ENC-1762 / SPEC specs/2026-12-01-chart-fill D-f, D-g, D-h — the watermark is
// a pure function of the data sequence.
//
// The Responder stamps `max(latest event time sent on the stream, previous
// watermark + 1)`. The `+ 1` (the nudge inside a same-nanosecond burst) must
// depend on nothing but the values that reached the stream, so the SAME input
// replayed through a fresh tree gives byte-identical outputs, watermarks
// included. Driven end to end through `buildForRequest` on a pool-less
// Dispatcher — the fill evaluator's replay shape — and captured at the
// Responder's send callback, the capture point SPEC §2.4 names.
//
// The input is chosen to exercise the nudge: same-nanosecond bursts, an
// out-of-order tick, and an untimed tick. A non-vacuity check asserts at least
// one watermark actually left event time.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/server/RequestKey.hpp"
#include "krn/util/JsonUtil.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kMinMs = 60'000;

struct Tick { std::int64_t atNs; double px; };

// Three minutes of data with the shapes that move the nudge: bursts of up to
// four ticks on one nanosecond, a tick older than the stream's clock, and a
// tick with no event time at all (0).
std::vector<Tick> input() {
  std::vector<Tick> v;
  const std::int64_t t0 = kT0Ms * kMsNs;
  double px = 100.0;
  for (std::int64_t m = 0; m < 3; ++m) {
    const std::int64_t base = t0 + m * kMinMs * kMsNs;
    for (int burst = 0; burst < 4; ++burst)            // one ns, four ticks
      v.push_back({base + 1'000, px += 1.0});
    v.push_back({base + 1'001, px += 1.0});            // inside the nudge
    v.push_back({base + 30'000 * kMsNs, px += 1.0});
    v.push_back({base + 20'000 * kMsNs, px -= 3.0});   // out of order
    v.push_back({0, px += 0.5});                       // untimed
    v.push_back({base + 30'000 * kMsNs, px += 1.0});   // tie with an earlier one
  }
  v.push_back({t0 + 3 * kMinMs * kMsNs + 5, 1.0});     // closes the last bucket
  return v;
}

// One frame as the capture point sees it, rendered to exact bytes.
std::string render(const StreamValue& sv) {
  rapidjson::StringBuffer sb;
  rapidjson::Writer<rapidjson::StringBuffer> w(sb);
  w.StartObject();
  w.Key("streamKey");     w.String(sv.symbol.c_str());
  w.Key("value");         krn::util::writeArgTypeJson(w, sv.value);
  w.Key("bucketStartMs"); w.Int64(sv.bucketStartMs);
  w.Key("eventTimeNs");   w.Int64(sv.eventTimeNs);
  w.Key("watermarkNs");   w.Int64(sv.watermarkNs);
  w.EndObject();
  return sb.GetString();
}

struct Replayed { std::vector<std::string> frames; std::vector<StreamValue> values; };

Replayed replay(const char* json, std::vector<Tick> in = input()) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;

  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;

  Replayed run;
  auto responder = std::make_shared<nodes::Responder>(
      [&run](const server::RequestKey&, const StreamValue& sv) {
        run.frames.push_back(render(sv));
        run.values.push_back(sv);
      },
      server::requestKeyInt(1));
  tree::BuiltChain chain = tree::buildForRequest(d, deps, responder);

  for (const Tick& t : in) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", t.px, payload->GetAllocator());
    Event ev;
    ev.symbol      = "WMK";
    ev.payload     = payload;
    ev.eventTimeNs = t.atNs;
    disp.onTick(ev);
  }

  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return run;
}

// Every tick goes out (onUpdate), so every burst is nudged.
constexpr const char* kRaw = R"({"key":1,"streamKey":"WMK","field":"px"})";

// The OHLC bar under onBucketClose: one Record per bucket, keyed by it.
constexpr const char* kBars = R"({
  "key":1,"streamKey":"WMK","field":"px","emit":"onBucketClose",
  "node":{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":60000}},
  "body":{"type":"Pack","fields":{
    "o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},
    "h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},
    "l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},
    "c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}
})";

void expectStrictlyRising(const Replayed& r) {
  for (std::size_t i = 1; i < r.values.size(); ++i)
    EXPECT_GT(r.values[i].watermarkNs, r.values[i - 1].watermarkNs) << r.frames[i];
}

// The watermarks must be exactly what the rule computes from the stream's own
// sequence of event times, and nothing else: a reference model written
// independently of the Responder. Byte-identity between two replays alone
// would miss a nudge driven by process state that happens to line up twice.
void expectPureFunctionOfEventTimes(const Replayed& r) {
  std::int64_t seen = 0, last = 0;
  for (std::size_t i = 0; i < r.values.size(); ++i) {
    if (r.values[i].eventTimeNs > seen) seen = r.values[i].eventTimeNs;
    if (seen > 0) last = (seen > last + 1) ? seen : last + 1;
    EXPECT_EQ(r.values[i].watermarkNs, last) << "frame " << i << ": " << r.frames[i];
  }
}

} // namespace

TEST(WatermarkReplayTest, SameInputReplayedGivesByteIdenticalWatermarks) {
  const Replayed a = replay(kRaw);
  const Replayed b = replay(kRaw);
  ASSERT_FALSE(a.frames.empty());
  EXPECT_EQ(a.frames, b.frames);

  // Non-vacuity: the input really did make the nudge fire, so the identity
  // above covers it rather than only plain event time.
  std::size_t nudged = 0;
  for (const auto& sv : a.values)
    if (sv.eventTimeNs != 0 && sv.watermarkNs != sv.eventTimeNs) ++nudged;
  EXPECT_GE(nudged, 6u) << "the bursts did not exercise the nudge";
  expectStrictlyRising(a);
  expectPureFunctionOfEventTimes(a);
  expectPureFunctionOfEventTimes(b);
}

TEST(WatermarkReplayTest, BucketedRecordsReplayByteIdentically) {
  const Replayed a = replay(kBars);
  const Replayed b = replay(kBars);
  ASSERT_EQ(a.frames.size(), 3u) << "one bar per closed minute";
  EXPECT_EQ(a.frames, b.frames);
  for (const auto& sv : a.values) {
    EXPECT_NE(sv.bucketStartMs, 0);
    EXPECT_NE(sv.watermarkNs, 0);
  }
  expectStrictlyRising(a);
  expectPureFunctionOfEventTimes(a);
  expectPureFunctionOfEventTimes(b);
}

// SCRATCH PROBE — not committed. Live vs fill for the same bucket.
TEST(WatermarkProbe, LiveVsFill) {
  const std::int64_t s = 1'000'000'000, B = kT0Ms * kMsNs;
  // (1) Same data, fill starts later (at minute 1): bucket 1 and 2 compare.
  std::vector<Tick> full, late;
  for (int m = 0; m < 4; ++m)
    for (int k = 0; k < 4; ++k) {
      Tick t{B + m * 60 * s + k * 15 * s, 100.0 + m * 4 + k};
      full.push_back(t);
      if (m >= 1) late.push_back(t);
    }
  const auto a = replay(kBars, full), b = replay(kBars, late);
  for (const auto& sv : a.values) std::printf("FULL  %s\n", render(sv).c_str());
  for (const auto& sv : b.values) std::printf("LATE  %s\n", render(sv).c_str());

  // (2) Live missed a tick that L1 has, inside bucket 0 (not its last tick).
  std::vector<Tick> live = {{B + 10 * s, 1}, {B + 40 * s, 2}, {B + 61 * s, 9}};
  std::vector<Tick> fill = {{B + 10 * s, 1}, {B + 25 * s, 50}, {B + 40 * s, 2}, {B + 61 * s, 9}};
  for (const auto& sv : replay(kBars, live).values) std::printf("LIVE  %s\n", render(sv).c_str());
  for (const auto& sv : replay(kBars, fill).values) std::printf("FILL  %s\n", render(sv).c_str());

  // (3) Live re-emits bucket 0 via a straggler AFTER bucket 1 closed: raw
  // onUpdate stream so every tick is an output.
  std::vector<Tick> liveRaw = {{B + 10 * s, 1}, {B + 70 * s, 3}, {B + 20 * s, 2}};
  std::vector<Tick> fillRaw = {{B + 10 * s, 1}, {B + 20 * s, 2}};
  for (const auto& sv : replay(kRaw, liveRaw).values) std::printf("LIVEraw %s\n", render(sv).c_str());
  for (const auto& sv : replay(kRaw, fillRaw).values) std::printf("FILLraw %s\n", render(sv).c_str());
}

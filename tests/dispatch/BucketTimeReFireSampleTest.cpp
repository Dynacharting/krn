// ENC-1856 / chart-fill SPEC D-f, D-g — a BucketTime re-fire for a straggler
// must not read the store as of the straggler's ARRIVAL.
//
// BucketTime with latenessMs re-fires a closed bucket when a straggler arrives
// (ENC-1823). Its pull child (an AtomicAccessor) is sampled at that moment,
// after the Dispatcher already wrote later buckets' values into the store, so
// the re-fired bar reads a value from after its own bucket: look-ahead.
//
// Repro from the ticket (pool-less replay, 15 s ticks, qty = 5000 + tick):
// BucketTime{ms:60000, latenessMs:60000, child: AtomicAccessor qty}; ticks at
// 0,15,30,45,60,75 s carrying px and qty, then a px-only straggler at 50 s,
// then 90 s. Re-fired bucket 0 must read 5003 (the 45 s qty), never 5005.
//
// On master 36febe8 the re-fired bucket 0 read 5005: onLate bound the pull
// child at the straggler's ARRIVAL against a latest-arrival store. Fixed by
// ENC-1841 (Nick's option B): the store keeps a declared raw field's versions
// by event time back to the lateness bound, and each pulse reads as of its
// bar's last event time (the re-fire's pulse carries the straggler's time,
// which is now bucket 0's last event). qty here is raw; derived atomics,
// computer writes and ob.* providers are ENC-1842/1843/1844.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/nodes/INode.hpp"

#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs = 1'000'000;
constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;   // a UTC midnight

struct Out { double value; std::int64_t bucketStartMs; };

class Sink final : public INode {
public:
  void onValue(const StreamValue& sv) override {
    std::lock_guard<std::mutex> lk(mx_);
    const double* d = std::get_if<double>(&sv.value);
    out_.push_back(Out{d ? *d : -1.0, sv.bucketStartMs});
  }
  void shutdown() noexcept override {}
  std::vector<Out> out() const { std::lock_guard<std::mutex> lk(mx_); return out_; }
private:
  mutable std::mutex mx_;
  std::vector<Out> out_;
};

struct Tick { std::int64_t ms; std::optional<double> qty; };

std::vector<Out> run(const char* json, const std::vector<Tick>& ticks) {
  AtomicStore store;
  Dispatcher disp(/*threadPool=*/nullptr, &store);
  tree::Deps deps;
  deps.store      = &store;
  deps.dispatcher = &disp;
  rapidjson::Document d;
  d.Parse(json);
  EXPECT_FALSE(d.HasParseError()) << json;
  auto sink  = std::make_shared<Sink>();
  auto chain = tree::buildForRequest(d, deps, sink);
  for (const auto& t : ticks) {
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    payload->AddMember("px", 100.0 + static_cast<double>(t.ms / 15'000),
                       payload->GetAllocator());
    if (t.qty) payload->AddMember("qty", *t.qty, payload->GetAllocator());
    Event ev;
    ev.symbol      = "BTC";
    ev.payload     = payload;
    ev.eventTimeNs = (kT0Ms + t.ms) * kMsNs;
    disp.onTick(ev);
  }
  for (auto& n : chain.keepAlive) if (n) n->shutdown();
  if (chain.head) chain.head->shutdown();
  return sink->out();
}

const std::vector<Tick> kTicks = {
  {0, 5000}, {15'000, 5001}, {30'000, 5002}, {45'000, 5003},
  {60'000, 5004}, {75'000, 5005},
  {50'000, std::nullopt},                 // px-only straggler in minute 0
  {90'000, 5006}};

} // namespace

TEST(BucketTimeReFireSample, AReFiredBucketNeverReadsALaterBucketsValue) {
  constexpr const char* kTree = R"({
    "key":1,"streamKey":"BTC","field":"px",
    "node":{"type":"BucketTime","ms":60000,"latenessMs":60000,
            "child":{"type":"AtomicAccessor","streamKey":"BTC","field":"qty"}}})";
  const auto out = run(kTree, kTicks);
  int bucket0 = 0;
  for (const auto& o : out) {
    if (o.bucketStartMs != kT0Ms) continue;
    ++bucket0;
    EXPECT_EQ(o.value, 5003.0)
        << "bucket 0 read " << o.value << ", a value from after its own minute";
  }
  // Not vacuous: bucket 0 fired at its close AND again for the straggler.
  EXPECT_EQ(bucket0, 2) << "expected bucket 0's close and its re-fire";
}

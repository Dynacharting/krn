#include "krn/nodes/Responder.hpp"
#include "krn/nodes/InputPort.hpp"
#include "krn/nodes/Pack.hpp"
#include "krn/nodes/Field.hpp"
#include "krn/nodes/VectorReducer.hpp"
#include "krn/OutputKey.hpp"
#include "krn/server/RequestKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/util/Metrics.hpp"
#include <gtest/gtest.h>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

using namespace krn;
using namespace krn::nodes;
using krn::server::RequestKey;
using krn::server::requestKeyInt;
using krn::server::requestKeyStr;

TEST(ResponderTest, CallsCallbackWithCorrectKeyAndValue) {
    RequestKey capturedKey;
    StreamValue capturedSv;
    auto callback = [&](const RequestKey& key, const StreamValue& sv) {
        capturedKey = key;
        capturedSv = sv;
    };
    Responder responder(callback, requestKeyInt(42));
    StreamValue sv{"ABC", 3.14};
    responder.onValue(sv);
    ASSERT_EQ(capturedKey.index(), 0u);
    EXPECT_EQ(std::get<int>(capturedKey), 42);
    EXPECT_EQ(capturedSv.symbol, "ABC");
    EXPECT_DOUBLE_EQ(std::get<double>(capturedSv.value), 3.14);
}

TEST(ResponderTest, MultipleInvocations) {
    int count = 0;
    auto callback = [&](const RequestKey& key, const StreamValue& sv) {
        ASSERT_EQ(key.index(), 0u);
        EXPECT_EQ(std::get<int>(key), 7);
        EXPECT_EQ(sv.symbol, "X");
        ++count;
    };
    Responder responder(callback, requestKeyInt(7));
    for (int i = 0; i < 3; ++i) {
        responder.onValue({"X", 10});
    }
    EXPECT_EQ(count, 3);
}

TEST(ResponderTest, ExceptionInCallbackIsCaught) {
    auto callback = [&](const RequestKey&, const StreamValue&) {
        throw std::runtime_error("callback error");
    };
    Responder responder(callback, requestKeyInt(1));
    // onValue should catch exceptions and not propagate
    EXPECT_NO_THROW(responder.onValue({"S", 0}));
}

TEST(ResponderTest, ShutdownStopsSending) {
    int count = 0;
    auto callback = [&](const RequestKey&, const StreamValue&) { ++count; };
    Responder responder(callback, requestKeyInt(100));
    responder.onValue({"S", 5});
    EXPECT_EQ(count, 1);
    responder.shutdown();
    // After shutdown, callback is cleared — onValue is a no-op
    responder.onValue({"S", 10});
    EXPECT_EQ(count, 1);
}

TEST(ResponderTest, NullCallbackSafe) {
    Responder responder(nullptr, requestKeyInt(0));
    // Should not throw bad_function_call
    EXPECT_NO_THROW(responder.onValue({"S", 1}));
}

// Phase 1 of krn-string-id-subscriptions: the string-id path through
// Responder. Callback receives a RequestKey whose alternative is the
// std::string. Phase 2 adds round-trip integration tests through
// ClientSession.
TEST(ResponderTest, StringKeyIsThreadedThroughCallback) {
    RequestKey capturedKey;
    auto callback = [&](const RequestKey& key, const StreamValue&) {
        capturedKey = key;
    };
    Responder responder(callback, requestKeyStr("r-NEXO-open"));
    responder.onValue({"NEXO", 100.5});
    ASSERT_EQ(capturedKey.index(), 1u);
    EXPECT_EQ(std::get<std::string>(capturedKey), "r-NEXO-open");
}

// ---------------------------------------------------------------------------
// ENC-1762 / chart-fill SPEC D-g, D-h: every output carries its bucket key and
// a watermark, strictly rising per stream.
// ---------------------------------------------------------------------------

namespace {

struct Captured {
    std::vector<StreamValue> out;
    Responder::SendFn fn() {
        return [this](const RequestKey&, const StreamValue& sv) { out.push_back(sv); };
    }
};

StreamValue timed(const char* sym, double v, std::int64_t bucketMs, std::int64_t evNs) {
    return StreamValue{sym, v, bucketMs, evNs};
}

double recField(const StreamValue& sv, const char* key) {
    return std::get<double>(*recordFind(std::get<Record>(sv.value), key));
}

} // namespace

TEST(ResponderTest, WatermarkIsEventTimeAndStrictlyRisingPerStream) {
    Captured c;
    Responder r(c.fn(), requestKeyInt(1));
    r.onValue(timed("S", 1, 0, 1'000));
    r.onValue(timed("S", 1, 0, 5'000));
    r.onValue(timed("S", 1, 0, 3'000));   // out of order: seen stays 5000
    r.onValue(timed("S", 1, 0, 5'000));   // a tie on event time
    r.onValue(timed("S", 1, 0, 9'000));   // later data: back onto event time
    ASSERT_EQ(c.out.size(), 5u);
    EXPECT_EQ(c.out[0].watermarkNs, 1'000);
    EXPECT_EQ(c.out[1].watermarkNs, 5'000);
    EXPECT_EQ(c.out[2].watermarkNs, 5'001);
    EXPECT_EQ(c.out[3].watermarkNs, 5'002);
    EXPECT_EQ(c.out[4].watermarkNs, 9'000);
    for (std::size_t i = 1; i < c.out.size(); ++i)
        EXPECT_GT(c.out[i].watermarkNs, c.out[i - 1].watermarkNs) << "at " << i;
    // The value itself is untouched: its own event time is still its own.
    EXPECT_EQ(c.out[2].eventTimeNs, 3'000);
}

TEST(ResponderTest, WatermarkIsPerStreamKey) {
    Captured c;
    Responder r(c.fn(), requestKeyInt(1));
    r.onValue(timed("A", 1, 0, 9'000));
    r.onValue(timed("B", 1, 0, 2'000));   // B's own position, not A's
    r.onValue(timed("A", 1, 0, 9'000));
    ASSERT_EQ(c.out.size(), 3u);
    EXPECT_EQ(c.out[0].watermarkNs, 9'000);
    EXPECT_EQ(c.out[1].watermarkNs, 2'000);
    EXPECT_EQ(c.out[2].watermarkNs, 9'001);
}

TEST(ResponderTest, NoEventTimeMeansNoWatermark) {
    Captured c;
    Responder r(c.fn(), requestKeyInt(1));
    r.onValue({"S", 1.0});
    r.onValue({"S", 2.0});
    ASSERT_EQ(c.out.size(), 2u);
    EXPECT_EQ(c.out[0].watermarkNs, 0);
    EXPECT_EQ(c.out[1].watermarkNs, 0);
    // Once the stream has seen event time, an untimed value still rises.
    r.onValue(timed("S", 3, 0, 4'000));
    r.onValue({"S", 4.0});
    EXPECT_EQ(c.out[2].watermarkNs, 4'000);
    EXPECT_EQ(c.out[3].watermarkNs, 4'001);
}

// The ticket's acceptance: a straggler for an already-emitted bucket is
// emitted again, under the same bucket key, with a strictly higher watermark.
TEST(ResponderTest, StragglerReEmitsItsBucketWithAHigherWatermark) {
    Captured c;
    auto resp = std::make_shared<Responder>(c.fn(), requestKeyStr("r1"));
    auto pack = std::make_shared<Pack>(std::vector<std::string>{"o", "c"}, resp,
                                       JoinBy::StreamKey, "",
                                       EmitPolicy::OnBucketClose);
    auto p0 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 0);
    auto p1 = std::make_shared<InputPort>(std::weak_ptr<IFanIn>(pack), 1);
    pack->addPort(p0);
    pack->addPort(p1);

    constexpr std::int64_t kMinNs = 60'000'000'000;   // 1-minute buckets
    const std::int64_t b1Ms = 60'000, b2Ms = 120'000;
    const std::int64_t b1Ns = b1Ms * 1'000'000, b2Ns = b2Ms * 1'000'000;

    // Bucket 1 closes, then bucket 2.
    p0->onValue(timed("S", 1.0, b1Ms, b1Ns + kMinNs - 2));
    p1->onValue(timed("S", 2.0, b1Ms, b1Ns + kMinNs - 1));
    p0->onValue(timed("S", 3.0, b2Ms, b2Ns + kMinNs - 2));
    p1->onValue(timed("S", 4.0, b2Ms, b2Ns + kMinNs - 1));
    ASSERT_EQ(c.out.size(), 2u);
    const StreamValue first = c.out[0];
    EXPECT_EQ(first.bucketStartMs, b1Ms);

    // A straggler for bucket 1: both fields, each stamped inside bucket 1.
    // ENC-1847: a Pack joins by bucket key, so the first straggler field
    // already updates bucket 1 (joined with c's bucket-1 value), and the
    // second updates it again. The newest view is the full straggler set.
    p0->onValue(timed("S", 5.0, b1Ms, b1Ns + 10));
    ASSERT_EQ(c.out.size(), 3u) << "the straggler's bucket was not re-emitted";
    EXPECT_EQ(c.out[2].bucketStartMs, b1Ms);
    EXPECT_DOUBLE_EQ(recField(c.out[2], "o"), 5.0);
    EXPECT_DOUBLE_EQ(recField(c.out[2], "c"), 2.0);
    p1->onValue(timed("S", 6.0, b1Ms, b1Ns + 11));
    ASSERT_EQ(c.out.size(), 4u) << "the straggler's bucket was not re-emitted";
    const StreamValue again = c.out[3];
    EXPECT_EQ(again.bucketStartMs, b1Ms) << "re-emitted under the wrong key";
    EXPECT_GT(again.watermarkNs, first.watermarkNs);
    EXPECT_DOUBLE_EQ(recField(again, "o"), 5.0);
    EXPECT_DOUBLE_EQ(recField(again, "c"), 6.0);

    // Every output carries a bucket key and a watermark, and the watermark
    // never falls on this stream.
    for (std::size_t i = 0; i < c.out.size(); ++i) {
        EXPECT_NE(c.out[i].bucketStartMs, 0) << "at " << i;
        EXPECT_NE(c.out[i].watermarkNs, 0) << "at " << i;
        if (i) {
            EXPECT_GT(c.out[i].watermarkNs, c.out[i - 1].watermarkNs) << "at " << i;
        }
    }

    // A straggler with NO later data in between (it re-emits bucket 2, the
    // newest, at an event time the stream has already passed) still rises.
    // (ENC-1847: each of the two values updates bucket 2 in turn.)
    p0->onValue(timed("S", 7.0, b2Ms, b2Ns));
    p1->onValue(timed("S", 8.0, b2Ms, b2Ns));
    ASSERT_EQ(c.out.size(), 6u);
    EXPECT_EQ(c.out[5].bucketStartMs, b2Ms);
    EXPECT_DOUBLE_EQ(recField(c.out[5], "o"), 7.0);
    EXPECT_DOUBLE_EQ(recField(c.out[5], "c"), 8.0);
    EXPECT_GT(c.out[5].watermarkNs, c.out[1].watermarkNs);
    EXPECT_GT(c.out[5].watermarkNs, c.out[4].watermarkNs);
}

// ---------------------------------------------------------------------------
// ENC-1834 (chart-fill SPEC D-m, M8) — the Responder puts every declared
// key's value on each output, in the declared order and the key's own units,
// or none at all.
// ---------------------------------------------------------------------------

namespace {

OutputKey priceKey() {
    OutputKey k;
    k.name  = "price";
    k.dtype = OutputKey::Dtype::Float64;
    return k;
}

struct Sink {
    std::vector<StreamValue> out;
    Responder::SendFn fn() {
        return [this](const RequestKey&, const StreamValue& sv) { out.push_back(sv); };
    }
};

double missingCount() {
    auto c = krn::util::MetricRegistry::instance().snapshotCounters();
    auto it = c.find("responder.key_missing");
    return it == c.end() ? 0.0 : it->second;
}

constexpr std::int64_t kT0Ms = 1'789'862'400'000LL;

} // namespace

TEST(ResponderTest, EventTimeKeyValueIsBucketStartInNanoseconds) {
    Sink s;
    Responder r(s.fn(), requestKeyInt(1));
    r.setOutputKeys({OutputKey::eventTimeBucket(60'000)});
    StreamValue sv{"S", 1.0, kT0Ms, kT0Ms * 1'000'000 + 5};
    r.onValue(sv);
    ASSERT_EQ(s.out.size(), 1u);
    ASSERT_EQ(s.out[0].keys.size(), 1u);
    EXPECT_EQ(s.out[0].keys[0].name, "time");
    EXPECT_EQ(s.out[0].keys[0].value, OutputKeyScalar::ofInt64(kT0Ms * 1'000'000));
}

TEST(ResponderTest, EveryDeclaredKeyIsStampedInDeclaredOrder) {
    Sink s;
    Responder r(s.fn(), requestKeyInt(1));
    // Declared price first: the tuple follows the declaration, not the
    // order the node stamped them in.
    r.setOutputKeys({priceKey(), OutputKey::eventTimeBucket(100)});
    StreamValue sv{"S", 1.0, kT0Ms, 0, 0, {KeyValue{"price", OutputKeyScalar::ofFloat64(101.25)}}};
    r.onValue(sv);
    ASSERT_EQ(s.out.size(), 1u);
    ASSERT_EQ(s.out[0].keys.size(), 2u);
    EXPECT_EQ(s.out[0].keys[0], (KeyValue{"price", OutputKeyScalar::ofFloat64(101.25)}));
    EXPECT_EQ(s.out[0].keys[1], (KeyValue{"time", OutputKeyScalar::ofInt64(kT0Ms * 1'000'000)}));
}

// A node that stamps the event-time key itself is taken at its word.
TEST(ResponderTest, AStampedEventTimeKeyWinsOverBucketStartMs) {
    Sink s;
    Responder r(s.fn(), requestKeyInt(1));
    r.setOutputKeys({OutputKey::eventTimeBucket(100)});
    StreamValue sv{"S", 1.0, kT0Ms, 0, 0, {KeyValue{"time", OutputKeyScalar::ofInt64(42)}}};
    r.onValue(sv);
    ASSERT_EQ(s.out[0].keys.size(), 1u);
    EXPECT_EQ(s.out[0].keys[0].value, OutputKeyScalar::ofInt64(42));
}

// A declared key with no valid value sends NO tuple (never a partial or a
// made-up one), and counts it. Each case is its own negative control for the
// tuple the test above proves is sent.
TEST(ResponderTest, AKeyWithNoValidValueSendsNoKeyValuesAndCounts) {
    struct Case { const char* what; StreamValue sv; };
    const Case cases[] = {
        {"price absent", StreamValue{"S", 1.0, kT0Ms}},
        {"time absent (no bucket)",
         StreamValue{"S", 1.0, 0, 0, 0, {KeyValue{"price", OutputKeyScalar::ofFloat64(1.0)}}}},
        {"price has the wrong dtype",
         StreamValue{"S", 1.0, kT0Ms, 0, 0, {KeyValue{"price", OutputKeyScalar::ofInt64(1)}}}},
        {"price is NaN",
         StreamValue{"S", 1.0, kT0Ms, 0, 0,
                     {KeyValue{"price", OutputKeyScalar::ofFloat64(std::nan(""))}}}},
        {"bucketStartMs overflows ns",
         StreamValue{"S", 1.0, std::numeric_limits<std::int64_t>::max() / 1000, 0, 0,
                     {KeyValue{"price", OutputKeyScalar::ofFloat64(1.0)}}}},
    };
    for (const auto& c : cases) {
        Sink s;
        Responder r(s.fn(), requestKeyInt(1));
        r.setOutputKeys({OutputKey::eventTimeBucket(100), priceKey()});
        const double before = missingCount();
        r.onValue(c.sv);
        ASSERT_EQ(s.out.size(), 1u) << c.what << ": the value itself must still go out";
        EXPECT_TRUE(s.out[0].keys.empty()) << c.what;
        EXPECT_EQ(missingCount(), before + 1) << c.what;
    }
}

// A tree that declares no keys sends none, even if a node stamped some.
TEST(ResponderTest, NoDeclaredKeysMeansNoKeyValues) {
    Sink s;
    Responder r(s.fn(), requestKeyInt(1));
    StreamValue sv{"S", 1.0, kT0Ms, 0, 0, {KeyValue{"price", OutputKeyScalar::ofFloat64(1.0)}}};
    r.onValue(sv);
    ASSERT_EQ(s.out.size(), 1u);
    EXPECT_TRUE(s.out[0].keys.empty());
}

// The one-value transforms carry their input's keys on (SPEC M2: a node that
// neither buckets nor combines passes its input's keys on).
TEST(ResponderTest, OneValueTransformsCarryKeysToTheResponder) {
    const std::vector<KeyValue> keys{KeyValue{"price", OutputKeyScalar::ofFloat64(9.5)}};
    {
        Sink s;
        auto resp = std::make_shared<Responder>(s.fn(), requestKeyInt(1));
        resp->setOutputKeys({priceKey()});
        Field f("o", resp);
        Record rec;
        recordSet(rec, "o", 1.0);
        f.onValue(StreamValue{"S", ArgType{rec}, kT0Ms, 0, 0, keys});
        ASSERT_EQ(s.out.size(), 1u);
        EXPECT_EQ(s.out[0].keys, keys) << "Field dropped the key";
    }
    {
        Sink s;
        auto resp = std::make_shared<Responder>(s.fn(), requestKeyInt(1));
        resp->setOutputKeys({priceKey()});
        VectorReducer vr([](const std::vector<double>& v) { return v.front(); }, resp);
        vr.onValue(StreamValue{"S", ArgType{std::vector<double>{3.0}}, kT0Ms, 0, 0, keys});
        ASSERT_EQ(s.out.size(), 1u);
        EXPECT_EQ(s.out[0].keys, keys) << "VectorReducer dropped the key";
    }
}

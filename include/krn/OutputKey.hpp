#pragma once
// ENC-1763 — the key dimensions a request tree's output declares.
// Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-k (and D-m for the
// encoding); the wire contract is treaty's `dataplane.v1.StreamKey` (ENC-1758).
//
// A KEY is what one output record is "for": the bucket it fills. A region is a
// range over a stream's keys, and a consumer keeps one value per key tuple. Keys
// are declared on the DATA side, by the krn node that buckets, and krn reports
// the resolved list for a subscribed tree in its `subscribed` ack; embassy
// copies it into `StreamSchema.keys` unchanged (ENC-1780).
//
// HOW A NODE TYPE DECLARES. Beside its builder, a node type that buckets
// registers a declaration with `NodeTypeRegistry::declareOutputKeys` — a
// function of the node's own JSON spec, because a key's grid usually is (a
// window's period). `resolveOutputKeys` (krn/TreeBuilder.hpp) walks the request
// JSON generically, so a new type — engine or plugin — adds keys with that one
// registration and no change anywhere else (SPEC P0).
//
// THE SHAPE MIRRORS treaty's StreamKey field for field, and `writeOutputKeysJson`
// writes it in protojson's JSON mapping, so the agent can unmarshal the list as
// `[]StreamKey` with no translation.

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace krn {

// One value in a key's own units: the arm matching the key's dtype.
struct OutputKeyScalar {
  enum class Arm { Int64, Float64 };
  Arm          arm { Arm::Int64 };
  std::int64_t i64 { 0 };
  double       f64 { 0.0 };

  static OutputKeyScalar ofInt64(std::int64_t v) { return {Arm::Int64, v, 0.0}; }
  static OutputKeyScalar ofFloat64(double v) { return {Arm::Float64, 0, v}; }

  friend bool operator==(const OutputKeyScalar& a, const OutputKeyScalar& b) noexcept {
    if (a.arm != b.arm) return false;
    return a.arm == Arm::Int64 ? a.i64 == b.i64 : a.f64 == b.f64;
  }
};

// treaty StreamKeyCompactForm: value = base + n * step, n carried as int32.
struct OutputKeyCompact {
  OutputKeyScalar base;
  OutputKeyScalar step;
  friend bool operator==(const OutputKeyCompact&, const OutputKeyCompact&) = default;
};

struct OutputKey {
  enum class Dtype { Int64, Float64 };
  enum class Kind  { Ordered, Categorical };
  enum class Form  { Full, Compact };

  std::string                     name;
  Dtype                           dtype { Dtype::Int64 };
  Kind                            kind  { Kind::Ordered };
  std::optional<OutputKeyScalar>  grid;        // ORDERED only; bucket width
  bool                            eventTime { false };
  Form                            form { Form::Full };   // what the records carry
  std::optional<OutputKeyCompact> compact;     // offered compact form, if any
  std::vector<std::string>        labels;      // CATEGORICAL only

  friend bool operator==(const OutputKey&, const OutputKey&) = default;

  // The key a node that buckets on EVENT TIME declares (`BucketTime`,
  // `TumblingWindow`): `time`, ORDERED INT64 nanoseconds of event time, grid =
  // the period, FULL encoding (the default, SPEC D-m). The bucket's value on an
  // `update` frame is `bucketStartMs`; in this key's unit it is
  // `bucketStartMs * 1'000'000`, which is exact because every such grid is a
  // whole number of milliseconds.
  static OutputKey eventTimeBucket(std::int64_t periodMs);
};

// Throws std::runtime_error naming the rule when `k` breaks one of treaty's
// per-key StreamKey rules: a non-empty name that is not "x"; an event-time key
// is ORDERED INT64; a CATEGORICAL key is INT64 with no grid; only a CATEGORICAL
// key has labels; every scalar sets the arm matching the dtype, a FLOAT64 one is
// finite, and a grid or compact step is > 0; COMPACT form needs a compact
// declaration. `where` names the declaring node in the message.
void validateOutputKey(const OutputKey& k, const std::string& where);

// Writes `keys` as a JSON array in protojson's mapping of treaty
// `[]dataplane.v1.StreamKey` (enum names, camelCase members, int64 as a decimal
// string, defaults omitted).
void writeOutputKeysJson(rapidjson::Writer<rapidjson::StringBuffer>& w,
                         const std::vector<OutputKey>& keys);

} // namespace krn

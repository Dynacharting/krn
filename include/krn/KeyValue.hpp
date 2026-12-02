#pragma once
// ENC-1834 — one output key's VALUE, in the key's own units.
// Chart-fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-h, D-k, D-m, M8.
//
// `OutputKey` (krn/OutputKey.hpp) is a key's DECLARATION, reported once on the
// `subscribed` ack. A `KeyValue` is what one value is FOR along that key: the
// bucket it fills. It travels on `StreamValue::keys` and reaches the client as
// the `update` frame's `keyValues` array (`nodes::Responder`).
//
// Kept apart from OutputKey.hpp so `StreamValue.hpp` does not pull in the JSON
// writer that header declares.

#include <cstdint>
#include <string>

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

// A key's value, named by the key it is for (`OutputKey::name`).
struct KeyValue {
  std::string     name;
  OutputKeyScalar value;

  friend bool operator==(const KeyValue&, const KeyValue&) = default;
};

} // namespace krn

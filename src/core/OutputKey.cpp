// ENC-1763 — see include/krn/OutputKey.hpp.
#include "krn/OutputKey.hpp"

#include <cmath>
#include <stdexcept>
#include <string>

namespace krn {

namespace {

constexpr std::int64_t kNsPerMs = 1'000'000;

const char* dtypeName(OutputKey::Dtype d) {
  return d == OutputKey::Dtype::Int64 ? "INT64" : "FLOAT64";
}

void checkScalar(const OutputKeyScalar& s, OutputKey::Dtype dtype,
                 bool mustBePositive, const char* what, const std::string& where) {
  const bool wantInt = dtype == OutputKey::Dtype::Int64;
  if ((s.arm == OutputKeyScalar::Arm::Int64) != wantInt)
    throw std::runtime_error(where + ": " + what + " must use the " +
                             dtypeName(dtype) + " arm of the key's dtype");
  if (!wantInt && !std::isfinite(s.f64))
    throw std::runtime_error(where + ": " + what + " must be finite");
  if (mustBePositive && (wantInt ? s.i64 <= 0 : !(s.f64 > 0.0)))
    throw std::runtime_error(where + ": " + what + " must be > 0");
}

void writeScalar(rapidjson::Writer<rapidjson::StringBuffer>& w,
                 const OutputKeyScalar& s) {
  w.StartObject();
  if (s.arm == OutputKeyScalar::Arm::Int64) {
    // protojson writes an int64 as a decimal string, so a 64-bit value is
    // exact in any JSON reader (treaty fixture stream_schema_keyed_depth.json).
    const std::string v = std::to_string(s.i64);
    w.Key("int64Value");
    w.String(v.c_str(), static_cast<rapidjson::SizeType>(v.size()));
  } else {
    w.Key("float64Value");
    w.Double(s.f64);
  }
  w.EndObject();
}

} // namespace

OutputKey OutputKey::eventTimeBucket(std::int64_t periodMs, std::int64_t offsetMs) {
  OutputKey k;
  k.name      = "time";
  k.dtype     = Dtype::Int64;
  k.kind      = Kind::Ordered;
  k.grid      = OutputKeyScalar::ofInt64(periodMs * kNsPerMs);
  k.eventTime = true;
  k.form      = Form::Full;
  k.gridOffsetNs = offsetMs * kNsPerMs;   // ENC-1911
  return k;
}

void validateOutputKey(const OutputKey& k, const std::string& where) {
  if (k.name.empty())
    throw std::runtime_error(where + ": an output key needs a non-empty name");
  // A manifest refers to the unkeyed layout's implicit lane as "x"; treaty
  // reserves the name so it stays unambiguous across layouts.
  if (k.name == "x")
    throw std::runtime_error(where + ": output key name 'x' is reserved");

  const std::string label = where + ": output key '" + k.name + "'";
  if (k.eventTime &&
      (k.kind != OutputKey::Kind::Ordered || k.dtype != OutputKey::Dtype::Int64))
    throw std::runtime_error(label + " is event_time, so it must be ORDERED INT64 "
                             "(nanoseconds of event time)");
  if (k.kind == OutputKey::Kind::Categorical) {
    if (k.dtype != OutputKey::Dtype::Int64)
      throw std::runtime_error(label + " is CATEGORICAL, so it must be INT64 (the member id)");
    if (k.grid)
      throw std::runtime_error(label + " is CATEGORICAL and may not declare a grid");
  } else if (!k.labels.empty()) {
    throw std::runtime_error(label + " is ORDERED and may not declare labels");
  }
  if (k.grid) checkScalar(*k.grid, k.dtype, /*mustBePositive=*/true, "grid", label);
  // ENC-1911: a grid offset is a phase within one INT64 grid step.
  if (k.gridOffsetNs != 0 &&
      (!k.grid || k.grid->arm != OutputKeyScalar::Arm::Int64 || k.gridOffsetNs < 0 ||
       k.gridOffsetNs >= k.grid->i64))
    throw std::runtime_error(label + " declares a grid offset of " +
                             std::to_string(k.gridOffsetNs) + ", which must lie in "
                             "[0, grid) of an INT64 grid");
  if (k.compact) {
    checkScalar(k.compact->base, k.dtype, /*mustBePositive=*/false, "compact base", label);
    checkScalar(k.compact->step, k.dtype, /*mustBePositive=*/true, "compact step", label);
  }
  if (k.form == OutputKey::Form::Compact && !k.compact)
    throw std::runtime_error(label + " carries the COMPACT form but declares no compact base/step");
}

void writeOutputKeysJson(rapidjson::Writer<rapidjson::StringBuffer>& w,
                         const std::vector<OutputKey>& keys) {
  w.StartArray();
  for (const auto& k : keys) {
    w.StartObject();
    w.Key("name");
    w.String(k.name.c_str(), static_cast<rapidjson::SizeType>(k.name.size()));
    w.Key("dtype");
    w.String(k.dtype == OutputKey::Dtype::Int64 ? "STREAM_KEY_DTYPE_INT64"
                                                : "STREAM_KEY_DTYPE_FLOAT64");
    w.Key("kind");
    w.String(k.kind == OutputKey::Kind::Ordered ? "STREAM_KEY_KIND_ORDERED"
                                                : "STREAM_KEY_KIND_CATEGORICAL");
    if (k.grid) {
      w.Key("grid");
      writeScalar(w, *k.grid);
    }
    if (k.eventTime) {   // protojson omits a false bool
      w.Key("eventTime");
      w.Bool(true);
    }
    w.Key("encoding");
    w.StartObject();
    w.Key("form");
    w.String(k.form == OutputKey::Form::Compact ? "STREAM_KEY_ENCODING_FORM_COMPACT"
                                                : "STREAM_KEY_ENCODING_FORM_FULL");
    if (k.compact) {
      w.Key("compact");
      w.StartObject();
      w.Key("base");
      writeScalar(w, k.compact->base);
      w.Key("step");
      writeScalar(w, k.compact->step);
      w.Key("countDtype");
      w.String("STREAM_KEY_COUNT_DTYPE_INT32");
      w.EndObject();
    }
    w.EndObject();
    if (!k.labels.empty()) {
      w.Key("labels");
      w.StartArray();
      for (const auto& l : k.labels)
        w.String(l.c_str(), static_cast<rapidjson::SizeType>(l.size()));
      w.EndArray();
    }
    w.EndObject();
  }
  w.EndArray();
}

} // namespace krn

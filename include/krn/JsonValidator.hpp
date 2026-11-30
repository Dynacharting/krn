#pragma once
#include <rapidjson/document.h>
#include "krn/nodes/EmitPolicy.hpp"
#include <optional>
#include <string>
#include <stdexcept>

namespace krn {

class JsonValidator {
public:
    static void validateRequest(const rapidjson::Document& doc);
    static void validateNode(const rapidjson::Value& v);

    // Throw if v[name] is missing or not of expectedType. Booleans are a
    // special case: RapidJSON tags true/false with the distinct kTrueType /
    // kFalseType, so an exact GetType() compare against either would reject the
    // other. When a bool is expected (caller passes kTrueType OR kFalseType),
    // accept any boolean value (ENC-804/L1).
    static void requireMember(const rapidjson::Value& v,
                              const char* name,
                              rapidjson::Type expectedType)
    {
        if (!v.HasMember(name)) {
            throw std::runtime_error(
                std::string("JSON node missing or wrong-type for field '") +
                name + "'");
        }
        const rapidjson::Value& m = v[name];
        const bool wantBool = (expectedType == rapidjson::kTrueType ||
                               expectedType == rapidjson::kFalseType);
        const bool ok = wantBool ? m.IsBool() : (m.GetType() == expectedType);
        if (!ok) {
            throw std::runtime_error(
                std::string("JSON node missing or wrong-type for field '") +
                name + "'");
        }
    }

    // Validate tree structure recursively (max depth guard).
    static void validateTree(const rapidjson::Value& v, int depth = 0);

    // ENC-1715 / SPEC specs/2026-11-30-manifest-view-plan D9, D11: a request
    // may carry an optional top-level `name` (its logical stream name, e.g.
    // "bars") and `kind` (its data type, e.g. "ohlc-bars"). krn treats both
    // as OPAQUE labels — it interprets neither, it only validates and echoes
    // them in the `subscribed` ack so a consumer can recover them from krn.
    //
    // Absent member -> nullopt (the request behaves exactly as before).
    // Present member must be a non-empty string of at most MAX_STRING_LEN
    // bytes; anything else (null, number, object, "", over-long) throws a
    // std::runtime_error whose message names the field.
    struct StreamLabels {
        std::optional<std::string> name;
        std::optional<std::string> kind;
    };
    static StreamLabels parseStreamLabels(const rapidjson::Value& request);

    // ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13: the optional
    // top-level `emit` policy for the request's Record (Pack) producers — see
    // include/krn/nodes/EmitPolicy.hpp. Absent -> OnUpdate (today's
    // behaviour). Present must be the string "onUpdate" or "onBucketClose";
    // anything else throws a std::runtime_error whose message names 'emit'.
    static EmitPolicy parseEmitPolicy(const rapidjson::Value& request);

private:
    static constexpr int    MAX_TREE_DEPTH  = 32;
    static constexpr int    MAX_ARRAY_SIZE  = 64;
    static constexpr size_t MAX_STRING_LEN  = 4096;
};

} // namespace krn

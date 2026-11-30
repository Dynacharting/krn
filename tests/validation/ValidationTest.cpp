#include "krn/JsonValidator.hpp"
#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <string>

using namespace krn;
using namespace rapidjson;

// Helper: parse JSON string into Document
static Document parseDoc(const std::string& s) {
    Document d;
    d.Parse(s.c_str());
    EXPECT_FALSE(d.HasParseError()) << "Failed to parse JSON: " << s;
    return d;
}

// --- validateRequest tests ---

TEST(JsonValidatorRequestTest, RejectsNonObject) {
    auto d = parseDoc("[1,2,3]");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, RejectsMissingId) {
    auto d = parseDoc("{\"tree\":{}}");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, RejectsNonStringId) {
    auto d = parseDoc("{\"id\":123, \"tree\":{}}");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, RejectsEmptyId) {
    auto d = parseDoc("{\"id\":\"\", \"tree\":{}}");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, RejectsMissingTree) {
    auto d = parseDoc("{\"id\":\"1\"}");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, RejectsNonObjectTree) {
    auto d = parseDoc("{\"id\":\"1\", \"tree\":123}");
    EXPECT_THROW(JsonValidator::validateRequest(d), std::runtime_error);
}

TEST(JsonValidatorRequestTest, AcceptsValidRequest) {
    auto d = parseDoc("{\"id\":\"req-1\", \"tree\":{\"type\":\"Worker\", \"fn\":\"sum\"}}");
    EXPECT_NO_THROW(JsonValidator::validateRequest(d));
}

TEST(JsonValidatorRequestTest, AcceptsEmptyTree) {
    // Tree object with no type field — valid (not all tree nodes need type)
    auto d = parseDoc("{\"id\":\"req-2\", \"tree\":{}}");
    EXPECT_NO_THROW(JsonValidator::validateRequest(d));
}

// --- validateNode tests ---

TEST(JsonValidatorNodeTest, RejectsNonObject) {
    auto v = parseDoc("123");
    EXPECT_THROW(JsonValidator::validateNode(v), std::runtime_error);
}

TEST(JsonValidatorNodeTest, RejectsMissingType) {
    auto d = parseDoc("{}");
    EXPECT_THROW(JsonValidator::validateNode(d), std::runtime_error);
}

TEST(JsonValidatorNodeTest, RejectsNonStringType) {
    auto d = parseDoc("{\"type\":123}");
    EXPECT_THROW(JsonValidator::validateNode(d), std::runtime_error);
}

TEST(JsonValidatorNodeTest, RejectsEmptyType) {
    auto d = parseDoc("{\"type\":\"\"}");
    EXPECT_THROW(JsonValidator::validateNode(d), std::runtime_error);
}

TEST(JsonValidatorNodeTest, RejectsUnknownType) {
    auto d = parseDoc("{\"type\":\"Nonexistent\"}");
    EXPECT_THROW(JsonValidator::validateNode(d), std::runtime_error);
}

TEST(JsonValidatorNodeTest, AcceptsKnownTypes) {
    for (const char* t : {"Worker", "Listener", "Aggregate", "Interval",
                          "AtomicAccessor", "SymbolSplit", "Chain"}) {
        std::string json = std::string("{\"type\":\"") + t + "\"}";
        auto d = parseDoc(json);
        EXPECT_NO_THROW(JsonValidator::validateNode(d)) << "Should accept type: " << t;
    }
}

// --- validateTree tests ---

TEST(JsonValidatorTreeTest, RejectsExcessiveDepth) {
    // Build a deeply nested tree
    std::string json = "{\"type\":\"Worker\", \"fn\":\"sum\", \"child\":";
    for (int i = 0; i < 35; ++i) {
        json += "{\"type\":\"Worker\", \"fn\":\"sum\", \"child\":";
    }
    json += "{}";
    for (int i = 0; i < 36; ++i) json += "}";
    auto d = parseDoc(json);
    EXPECT_THROW(JsonValidator::validateTree(d), std::runtime_error);
}

TEST(JsonValidatorTreeTest, AcceptsValidTree) {
    auto d = parseDoc("{\"type\":\"Aggregate\", \"arity\":2, "
                      "\"inputs\":[{\"type\":\"Worker\", \"fn\":\"sum\"}]}");
    EXPECT_NO_THROW(JsonValidator::validateTree(d));
}

// --- Open-vocabulary checks (ENC-43) ---
//
// Validator must check string lengths / array sizes / depth on ANY key, not
// just the engine's pre-allowed set. This guards connector-introduced
// sub-spec keys (e.g. a future "trade.notes" or "binance.params") from
// silently bypassing limits.

TEST(JsonValidatorTreeTest, OversizeStringUnderForeignKeyRejected) {
    // 5000-char string under "tradeNotes" (not in the legacy allowlist).
    std::string oversize(5000, 'x');
    std::string json =
        "{\"type\":\"Worker\",\"fn\":\"sum\",\"tradeNotes\":\"" + oversize + "\"}";
    auto d = parseDoc(json);
    try {
        JsonValidator::validateTree(d);
        FAIL() << "expected validateTree to throw on oversize foreign-key string";
    } catch (const std::runtime_error& e) {
        EXPECT_NE(std::string(e.what()).find("tradeNotes"), std::string::npos)
            << "error should name the offending key, got: " << e.what();
    }
}

TEST(JsonValidatorTreeTest, OversizeArrayUnderForeignKeyRejected) {
    std::string body = "{\"type\":\"Worker\",\"fn\":\"sum\",\"legs\":[";
    // MAX_ARRAY_SIZE is 1024 in JsonValidator.cpp; emit 1100 ints.
    for (int i = 0; i < 1100; ++i) {
        if (i) body += ",";
        body += std::to_string(i);
    }
    body += "]}";
    auto d = parseDoc(body);
    try {
        JsonValidator::validateTree(d);
        FAIL() << "expected validateTree to throw on oversize foreign-key array";
    } catch (const std::runtime_error& e) {
        EXPECT_NE(std::string(e.what()).find("legs"), std::string::npos)
            << "error should name the offending key, got: " << e.what();
    }
}

TEST(JsonValidatorTreeTest, DeepNestingViaForeignKeyRejected) {
    // Nest 35 levels deep through a key that isn't in the legacy
    // recursion allowlist ("foo" instead of "child"/"node"/"inputs").
    std::string json = "{\"type\":\"Worker\",\"fn\":\"sum\",\"foo\":";
    for (int i = 0; i < 35; ++i) {
        json += "{\"type\":\"Worker\",\"fn\":\"sum\",\"foo\":";
    }
    json += "{}";
    for (int i = 0; i < 36; ++i) json += "}";
    auto d = parseDoc(json);
    EXPECT_THROW(JsonValidator::validateTree(d), std::runtime_error);
}

// --- requireMember tests ---

TEST(JsonValidatorRequireMemberTest, ThrowsOnMissing) {
    auto d = parseDoc("{\"foo\":1}");
    EXPECT_THROW(JsonValidator::requireMember(d, "bar", kNumberType),
                 std::runtime_error);
}

TEST(JsonValidatorRequireMemberTest, ThrowsOnWrongType) {
    auto d = parseDoc("{\"foo\":\"hello\"}");
    EXPECT_THROW(JsonValidator::requireMember(d, "foo", kNumberType),
                 std::runtime_error);
}

TEST(JsonValidatorRequireMemberTest, PassesOnCorrectType) {
    auto d = parseDoc("{\"foo\":42}");
    EXPECT_NO_THROW(JsonValidator::requireMember(d, "foo", kNumberType));
}

// --- Expr node payload (ENC-645): open-vocab walk accepts the expression
//     tree (objects without "type"), and the depth cap bounds its size. ---

TEST(JsonValidatorExprTest, AcceptsExprNodePayload) {
    // The "expr" sub-tree's {op,args,ref,lit} objects carry no "type"; the
    // open-vocabulary walk must accept them (they get depth/size checks only).
    auto d = parseDoc(R"({
      "type":"Expr",
      "expr":{"op":"gt","args":[{"op":"add","args":[{"ref":"bid"},{"ref":"ask"}]},70]}
    })");
    EXPECT_NO_THROW(JsonValidator::validateTree(d));
}

TEST(JsonValidatorExprTest, RejectsOverDeepExpression) {
    // A pathologically nested expression is bounded by MAX_TREE_DEPTH, keeping
    // per-tick eval cost bounded (the total invariant).
    std::string json = R"({"type":"Expr","expr":)";
    for (int i = 0; i < 40; ++i) json += R"({"op":"neg","args":[)";
    json += "1";
    for (int i = 0; i < 40; ++i) json += "]}";
    json += "}";
    auto d = parseDoc(json);
    EXPECT_THROW(JsonValidator::validateTree(d), std::runtime_error);
}

// --- ENC-1715: optional opaque `name` / `kind` labels (SPEC
// 2026-11-30-manifest-view-plan D9, D11) ---

TEST(JsonValidatorStreamLabelsTest, AbsentLabelsAreNullopt) {
    auto d = parseDoc(R"({"id":"r1","streamKey":"S","field":"f"})");
    auto l = JsonValidator::parseStreamLabels(d);
    EXPECT_FALSE(l.name.has_value());
    EXPECT_FALSE(l.kind.has_value());
}

TEST(JsonValidatorStreamLabelsTest, PresentLabelsAreReturnedVerbatim) {
    auto d = parseDoc(R"({"id":"r1","name":"bars","kind":"ohlc-bars"})");
    auto l = JsonValidator::parseStreamLabels(d);
    ASSERT_TRUE(l.name.has_value());
    ASSERT_TRUE(l.kind.has_value());
    EXPECT_EQ(*l.name, "bars");
    EXPECT_EQ(*l.kind, "ohlc-bars");
}

TEST(JsonValidatorStreamLabelsTest, EitherLabelAlone) {
    auto dn = parseDoc(R"({"name":"bars"})");
    auto ln = JsonValidator::parseStreamLabels(dn);
    EXPECT_EQ(ln.name.value_or(""), "bars");
    EXPECT_FALSE(ln.kind.has_value());

    auto dk = parseDoc(R"({"kind":"ohlc-bars"})");
    auto lk = JsonValidator::parseStreamLabels(dk);
    EXPECT_FALSE(lk.name.has_value());
    EXPECT_EQ(lk.kind.value_or(""), "ohlc-bars");
}

// Every rejection names the offending field.
static void expectLabelRejected(const std::string& json, const char* field) {
    auto d = parseDoc(json);
    try {
        (void)JsonValidator::parseStreamLabels(d);
        ADD_FAILURE() << "expected a throw for: " << json;
    } catch (const std::runtime_error& ex) {
        EXPECT_NE(std::string(ex.what()).find(std::string("'") + field + "'"),
                  std::string::npos)
            << "message must name field '" << field << "': " << ex.what();
    }
}

TEST(JsonValidatorStreamLabelsTest, NonStringLabelsAreRejectedNamingTheField) {
    expectLabelRejected(R"({"name":42})", "name");
    expectLabelRejected(R"({"name":null})", "name");
    expectLabelRejected(R"({"name":true})", "name");
    expectLabelRejected(R"({"name":{"a":"b"}})", "name");
    expectLabelRejected(R"({"name":["bars"]})", "name");
    expectLabelRejected(R"({"kind":42})", "kind");
    expectLabelRejected(R"({"kind":null})", "kind");
    expectLabelRejected(R"({"name":"bars","kind":{}})", "kind");
}

TEST(JsonValidatorStreamLabelsTest, EmptyLabelsAreRejectedNamingTheField) {
    expectLabelRejected(R"({"name":""})", "name");
    expectLabelRejected(R"({"kind":""})", "kind");
}

TEST(JsonValidatorStreamLabelsTest, LengthBoundIsMaxStringLen) {
    // MAX_STRING_LEN is 4096: exactly at the bound is accepted, one over is not.
    const std::string atBound(4096, 'n');
    const std::string over(4097, 'n');
    auto ok = parseDoc(R"({"name":")" + atBound + R"(","kind":")" + atBound + R"("})");
    auto l = JsonValidator::parseStreamLabels(ok);
    EXPECT_EQ(l.name.value_or("").size(), 4096u);
    EXPECT_EQ(l.kind.value_or("").size(), 4096u);

    expectLabelRejected(R"({"name":")" + over + R"("})", "name");
    expectLabelRejected(R"({"kind":")" + over + R"("})", "kind");
}

TEST(JsonValidatorStreamLabelsTest, ValidateRequestAcceptsAndChecksLabels) {
    auto ok = parseDoc(R"({"id":"r1","name":"bars","kind":"ohlc-bars","tree":{}})");
    EXPECT_NO_THROW(JsonValidator::validateRequest(ok));
    auto bad = parseDoc(R"({"id":"r1","name":7,"tree":{}})");
    EXPECT_THROW(JsonValidator::validateRequest(bad), std::runtime_error);
}

// ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the emit policy.
TEST(JsonValidatorEmitPolicyTest, AbsentIsOnUpdateAndBothSpellingsParse) {
    EXPECT_EQ(JsonValidator::parseEmitPolicy(parseDoc(R"({})")), EmitPolicy::OnUpdate);
    EXPECT_EQ(JsonValidator::parseEmitPolicy(parseDoc(R"({"emit":"onUpdate"})")),
              EmitPolicy::OnUpdate);
    EXPECT_EQ(JsonValidator::parseEmitPolicy(parseDoc(R"({"emit":"onBucketClose"})")),
              EmitPolicy::OnBucketClose);
}

TEST(JsonValidatorEmitPolicyTest, InvalidPolicyIsRejectedNamingTheField) {
    for (const char* bad : {R"({"emit":"onClose"})", R"({"emit":""})",
                            R"({"emit":"onbucketclose"})", R"({"emit":1})",
                            R"({"emit":null})", R"({"emit":["onUpdate"]})",
                            R"({"emit":"onUpdate\u0000x"})"}) {
        try {
            (void)JsonValidator::parseEmitPolicy(parseDoc(bad));
            ADD_FAILURE() << "accepted " << bad;
        } catch (const std::runtime_error& ex) {
            EXPECT_NE(std::string(ex.what()).find("'emit'"), std::string::npos)
                << bad << " -> " << ex.what();
        }
    }
}

TEST(JsonValidatorEmitPolicyTest, ValidateRequestChecksEmit) {
    EXPECT_NO_THROW(JsonValidator::validateRequest(
        parseDoc(R"({"id":"r1","emit":"onBucketClose","tree":{}})")));
    EXPECT_THROW(JsonValidator::validateRequest(
        parseDoc(R"({"id":"r1","emit":"x","tree":{}})")), std::runtime_error);
}

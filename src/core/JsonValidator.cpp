#include "krn/JsonValidator.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/util/Logger.hpp"

#include <cstring>
#include <stdexcept>
#include <string>

namespace krn {

void JsonValidator::validateRequest(const rapidjson::Document& doc) {
  if (!doc.IsObject()) {
    throw std::runtime_error("Request must be a JSON object");
  }

  if (!doc.HasMember("id") || !doc["id"].IsString()) {
    throw std::runtime_error("Request missing string 'id'");
  }

  const std::string id = doc["id"].GetString();
  if (id.empty()) {
    throw std::runtime_error("Request 'id' must not be empty");
  }
  if (id.size() > MAX_STRING_LEN) {
    throw std::runtime_error("field 'id' exceeds maximum length");
  }

  // ENC-1715: optional opaque `name` / `kind` labels (D9, D11).
  (void)parseStreamLabels(doc);

  // ENC-1720: optional `emit` policy for Record (Pack) producers (D13).
  (void)parseEmitPolicy(doc);

  if (!doc.HasMember("tree") || !doc["tree"].IsObject()) {
    throw std::runtime_error("Request missing 'tree' object");
  }

  // Recursively validate the tree structure
  validateTree(doc["tree"]);

  krn::util::logger().log(
    krn::util::LogLevel::Debug,
    "Request validated",
    { {"id", id} }
  );
}

namespace {

// One opaque label: absent -> nullopt; present -> non-empty string within
// maxLen, else throw naming the field. Length is the JSON string's byte
// length (GetStringLength), not strlen, so an embedded NUL cannot shorten it.
std::optional<std::string> parseLabel(const rapidjson::Value& request,
                                      const char* field, std::size_t maxLen) {
  if (!request.IsObject()) return std::nullopt;
  auto it = request.FindMember(field);
  if (it == request.MemberEnd()) return std::nullopt;
  const auto& v = it->value;
  if (!v.IsString()) {
    throw std::runtime_error(std::string("field '") + field +
                             "' must be a string");
  }
  const std::size_t len = v.GetStringLength();
  if (len == 0) {
    throw std::runtime_error(std::string("field '") + field +
                             "' must not be empty");
  }
  if (len > maxLen) {
    throw std::runtime_error(std::string("field '") + field +
                             "' exceeds maximum length");
  }
  return std::string(v.GetString(), len);
}

} // namespace

JsonValidator::StreamLabels
JsonValidator::parseStreamLabels(const rapidjson::Value& request) {
  StreamLabels out;
  out.name = parseLabel(request, "name", MAX_STRING_LEN);
  out.kind = parseLabel(request, "kind", MAX_STRING_LEN);
  return out;
}

EmitPolicy JsonValidator::parseEmitPolicy(const rapidjson::Value& request) {
  if (!request.IsObject()) return EmitPolicy::OnUpdate;
  auto it = request.FindMember("emit");
  if (it == request.MemberEnd()) return EmitPolicy::OnUpdate;
  const auto& v = it->value;
  static const char* const kAccepted =
      "field 'emit' must be one of \"onUpdate\" or \"onBucketClose\"";
  if (!v.IsString()) {
    throw std::runtime_error(std::string(kAccepted) + " (got a non-string)");
  }
  // Compare the full JSON string (GetStringLength), so an embedded NUL cannot
  // turn "onUpdate\0junk" into a match.
  const std::string s(v.GetString(), v.GetStringLength());
  if (s == "onUpdate")      return EmitPolicy::OnUpdate;
  if (s == "onBucketClose") return EmitPolicy::OnBucketClose;
  // Do not echo an arbitrarily long client string into the error frame.
  constexpr std::size_t kEchoMax = 64;
  std::string shown = s.size() > kEchoMax ? s.substr(0, kEchoMax) + "..." : s;
  for (char& c : shown)
    if (static_cast<unsigned char>(c) < 0x20) c = '?';
  throw std::runtime_error(std::string(kAccepted) + " (got \"" + shown + "\")");
}

void JsonValidator::validateNode(const rapidjson::Value& v) {
  if (!v.IsObject()) {
    throw std::runtime_error("Node must be an object");
  }

  if (!v.HasMember("type") || !v["type"].IsString()) {
    throw std::runtime_error("Node missing string 'type'");
  }

  const std::string type = v["type"].GetString();
  if (type.empty()) {
    throw std::runtime_error("Node 'type' must not be empty");
  }
  if (type.size() > MAX_STRING_LEN) {
    throw std::runtime_error("field 'type' exceeds maximum length");
  }

  if (!engine::NodeTypeRegistry::contains(type)) {
    throw std::runtime_error("Unknown node type: '" + type + "'");
  }
}

void JsonValidator::validateTree(const rapidjson::Value& v, int depth) {
  if (depth > MAX_TREE_DEPTH) {
    throw std::runtime_error("Tree exceeds maximum depth of " +
                             std::to_string(MAX_TREE_DEPTH));
  }

  if (!v.IsObject()) {
    throw std::runtime_error("Tree node must be an object");
  }

  // Open-vocabulary walk: every member is checked / recursed into based on
  // its value's type, not its key name. This means connector-introduced
  // node types with new sub-spec keys get the same length / depth /
  // array-size checks as engine built-ins, no allowlist edits required.
  for (auto it = v.MemberBegin(); it != v.MemberEnd(); ++it) {
    const char* key = it->name.GetString();
    const auto& val = it->value;

    if (val.IsString()) {
      if (std::strlen(val.GetString()) > MAX_STRING_LEN) {
        throw std::runtime_error(
            std::string("field '") + key + "' exceeds maximum length");
      }
    } else if (val.IsObject()) {
      validateTree(val, depth + 1);
    } else if (val.IsArray()) {
      if (static_cast<int>(val.Size()) > MAX_ARRAY_SIZE) {
        throw std::runtime_error(std::string("'") + key +
                                 "' array exceeds maximum size of " +
                                 std::to_string(MAX_ARRAY_SIZE));
      }
      for (const auto& elem : val.GetArray()) {
        if (elem.IsString()) {
          if (std::strlen(elem.GetString()) > MAX_STRING_LEN) {
            throw std::runtime_error(
                std::string("element in array '") + key +
                "' exceeds maximum length");
          }
        } else if (elem.IsObject()) {
          validateTree(elem, depth + 1);
        }
      }
    }
  }

  // If this node has a "type" field, look it up in NodeTypeRegistry.
  // (Length already checked above; here we only verify the type name
  // resolves to a registered builder.)
  if (v.HasMember("type")) {
    validateNode(v);
  }
}

} // namespace krn

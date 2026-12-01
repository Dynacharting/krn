#include "krn/ws/WsBridge.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/JsonValidator.hpp"
#include "krn/ws/WSResponder.hpp"
#include "krn/util/Logger.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace krn::ws {

void WsBridge::onOpen(const std::string& connId, SendFn send) {
  std::lock_guard<std::mutex> lk(mx_);
  connections_[connId] = std::move(send);

  krn::util::logger().log(krn::util::LogLevel::Info,
                          "WsBridge.onOpen",
                          {{"connId", connId}});
}

void WsBridge::onMessage(const std::string& connId, const std::string& text) {
  // Parse the incoming JSON message.
  rapidjson::Document doc;
  doc.Parse(text.c_str());

  if (doc.HasParseError() || !doc.IsObject()) {
    sendTo(connId, R"({"type":"error","message":"invalid JSON"})");
    return;
  }

  if (!doc.HasMember("type") || !doc["type"].IsString()) {
    sendTo(connId, R"({"type":"error","message":"missing 'type'"})");
    return;
  }

  const std::string type = doc["type"].GetString();

  if (type == "subscribe") {
    handleSubscribe(connId, doc);
    return;
  }

  if (type == "cancel") {
    handleCancel(connId, doc);
    return;
  }

  sendTo(connId, R"({"type":"error","message":"unknown type"})");
}

void WsBridge::handleSubscribe(const std::string& connId, const rapidjson::Document& doc) {
  if (!doc.HasMember("requests") || !doc["requests"].IsArray()) {
    sendTo(connId, R"({"type":"error","message":"missing 'requests' array"})");
    return;
  }

  for (const auto& r : doc["requests"].GetArray()) {
    if (!r.IsObject()) continue;

    std::string reqId;
    if (r.HasMember("id") && r["id"].IsString()) reqId = r["id"].GetString();
    else if (r.HasMember("id") && r["id"].IsInt()) reqId = std::to_string(r["id"].GetInt());
    else {
      sendTo(connId, R"({"type":"error","message":"request missing 'id'"})");
      continue;
    }

    if (!r.HasMember("streamKey") || !r["streamKey"].IsString() ||
        !r.HasMember("field") || !r["field"].IsString()) {
      sendTo(connId, R"({"type":"error","message":"request missing 'streamKey' or 'field'"})");
      continue;
    }

    const std::string streamKey = r["streamKey"].GetString();
    const std::string field     = r["field"].GetString();

    // Validate streamKey/field length to prevent absurdly large map keys.
    static constexpr std::size_t MAX_STREAM_KEY_LEN = 64;
    static constexpr std::size_t MAX_FIELD_LEN      = 128;
    if (streamKey.empty() || streamKey.size() > MAX_STREAM_KEY_LEN) {
      sendTo(connId, R"json({"type":"error","message":"invalid 'streamKey' (empty or too long)"})json");
      continue;
    }
    if (field.empty() || field.size() > MAX_FIELD_LEN) {
      sendTo(connId, R"json({"type":"error","message":"invalid 'field' (empty or too long)"})json");
      continue;
    }

    // ENC-1715 (D9, D11): optional opaque `name` / `kind` labels, validated
    // and echoed in the ack, never interpreted.
    krn::JsonValidator::StreamLabels labels;
    try {
      labels = krn::JsonValidator::parseStreamLabels(r);
    } catch (const std::exception& ex) {
      rapidjson::StringBuffer sb;
      rapidjson::Writer<rapidjson::StringBuffer> w(sb);
      w.StartObject();
      w.Key("type");    w.String("error");
      w.Key("message"); w.String(ex.what());
      w.EndObject();
      sendTo(connId, sb.GetString());
      continue;
    }

    // Subscription limit check (before building to avoid wasting resources).
    {
      bool overLimit = false;
      {
        std::lock_guard<std::mutex> lk(mx_);
        auto cit = active_.find(connId);
        if (cit != active_.end() &&
            cit->second.find(reqId) == cit->second.end() &&
            cit->second.size() >= MAX_SUBS_PER_CONN) {
          overLimit = true;
        }
      }
      if (overLimit) {
        sendTo(connId, R"({"type":"error","message":"max subscriptions reached"})");
        continue;
      }
    }

    // Get the connection's send function directly — avoids capturing raw
    // `this` in the callback, which would be a use-after-free risk if
    // WsBridge is destroyed while in-flight pool tasks still hold a
    // WSResponder that references the callback.
    SendFn connSend;
    {
      std::lock_guard<std::mutex> lk(mx_);
      auto cit = connections_.find(connId);
      if (cit == connections_.end() || !cit->second) continue;
      connSend = cit->second;
    }

    auto sendCb = [connSend](const std::string& jsonText) {
      try {
        connSend(jsonText);
      } catch (...) {}
    };

    auto terminal = std::make_shared<krn::ws::WSResponder>(reqId, sendCb);

    // Build request JSON for TreeBuilder
    rapidjson::Document rq;
    rq.SetObject();
    auto& a = rq.GetAllocator();
    rq.AddMember("streamKey", rapidjson::Value(streamKey.c_str(), a), a);
    rq.AddMember("field",  rapidjson::Value(field.c_str(), a), a);

    // Pass through pipeline/stages/node so the full tree can be built.
    if (r.HasMember("pipeline") && r["pipeline"].IsArray()) {
      rapidjson::Value pipe(rapidjson::kArrayType);
      pipe.CopyFrom(r["pipeline"], a);
      rq.AddMember("pipeline", pipe, a);
    }
    if (r.HasMember("stages") && r["stages"].IsArray()) {
      rapidjson::Value stages(rapidjson::kArrayType);
      stages.CopyFrom(r["stages"], a);
      rq.AddMember("stages", stages, a);
    }
    if (r.HasMember("node") && r["node"].IsObject()) {
      rapidjson::Value node(rapidjson::kObjectType);
      node.CopyFrom(r["node"], a);
      rq.AddMember("node", node, a);
    }
    // ENC-1720 (D13): forward the emit policy verbatim; buildForRequest
    // validates and applies it.
    if (r.HasMember("emit")) {
      rapidjson::Value emit;
      emit.CopyFrom(r["emit"], a);
      rq.AddMember("emit", emit, a);
    }

    // Validate pipeline/stages/node sub-trees before building.
    try {
      if (r.HasMember("pipeline") && r["pipeline"].IsArray()) {
        for (const auto& elem : r["pipeline"].GetArray()) {
          if (elem.IsObject()) krn::JsonValidator::validateTree(elem);
        }
      }
      if (r.HasMember("stages") && r["stages"].IsArray()) {
        for (const auto& elem : r["stages"].GetArray()) {
          if (elem.IsObject()) krn::JsonValidator::validateTree(elem);
        }
      }
      if (r.HasMember("node") && r["node"].IsObject()) {
        krn::JsonValidator::validateTree(r["node"]);
      }
    } catch (const std::exception& ex) {
      rapidjson::StringBuffer sb;
      rapidjson::Writer<rapidjson::StringBuffer> w(sb);
      w.StartObject();
      w.Key("type");    w.String("error");
      w.Key("message"); w.String(ex.what());
      w.EndObject();
      sendTo(connId, sb.GetString());
      continue;
    }

    krn::tree::Deps deps;
    deps.store      = store_.get();
    deps.pool       = pool_ ? pool_ : (krn::gThreadPool ? krn::gThreadPool.get() : nullptr);
    deps.dispatcher = dispatcher_.get();

    try {
      // ENC-1761: buildForRequest accepts a pool-less build (the fill replay
      // shape); a socket-facing bridge does not run a DAG on its read thread.
      if (!deps.pool)
        throw std::runtime_error("subscribe: missing dispatcher/pool");
      auto built = krn::tree::buildForRequest(rq, deps, terminal);

      {
        std::lock_guard<std::mutex> lk(mx_);
        auto& connSubs = active_[connId];

        // Shut down any existing subscription with the same reqId.
        auto it = connSubs.find(reqId);
        if (it != connSubs.end() && it->second) {
          it->second->shutdown();
        }
        auto& connChains = chains_[connId];
        auto cit = connChains.find(reqId);
        if (cit != connChains.end()) {
          for (auto& node : cit->second) {
            if (node) { try { node->shutdown(); } catch (...) {} }
          }
        }

        connSubs[reqId] = built.head;
        connChains[reqId] = std::move(built.keepAlive);
      }

      rapidjson::StringBuffer sb;
      rapidjson::Writer<rapidjson::StringBuffer> w(sb);
      w.StartObject();
      w.Key("type"); w.String("subscribed");
      w.Key("id");   w.String(reqId.c_str());
      if (labels.name) {
        w.Key("name");
        w.String(labels.name->data(),
                 static_cast<rapidjson::SizeType>(labels.name->size()));
      }
      if (labels.kind) {
        w.Key("kind");
        w.String(labels.kind->data(),
                 static_cast<rapidjson::SizeType>(labels.kind->size()));
      }
      w.EndObject();
      sendTo(connId, sb.GetString());

    } catch (const std::exception& ex) {
      try { terminal->shutdown(); } catch (...) {}
      rapidjson::StringBuffer sb;
      rapidjson::Writer<rapidjson::StringBuffer> w(sb);
      w.StartObject();
      w.Key("type");    w.String("error");
      w.Key("message"); w.String(ex.what());
      w.EndObject();
      sendTo(connId, sb.GetString());
    }
  }
}

void WsBridge::handleCancel(const std::string& connId, const rapidjson::Document& doc) {
  if (!doc.HasMember("ids") || !doc["ids"].IsArray()) {
    sendTo(connId, R"({"type":"error","message":"missing 'ids' array"})");
    return;
  }

  for (const auto& v : doc["ids"].GetArray()) {
    std::string reqId;
    if (v.IsString()) reqId = v.GetString();
    else if (v.IsInt()) reqId = std::to_string(v.GetInt());
    else continue;

    std::shared_ptr<krn::INode> head;
    std::vector<std::shared_ptr<krn::INode>> chainVec;
    {
      std::lock_guard<std::mutex> lk(mx_);
      auto cit = active_.find(connId);
      if (cit != active_.end()) {
        auto rit = cit->second.find(reqId);
        if (rit != cit->second.end()) {
          head = std::move(rit->second);
          cit->second.erase(rit);
        }
      }
      auto chit = chains_.find(connId);
      if (chit != chains_.end()) {
        auto kit = chit->second.find(reqId);
        if (kit != chit->second.end()) {
          chainVec = std::move(kit->second);
          chit->second.erase(kit);
        }
        if (chit->second.empty()) chains_.erase(chit);
      }
    }

    // Shutdown head (Listener) — unregisters from dispatcher.
    if (head) head->shutdown();

    // Shutdown all pipeline nodes (including terminal WSResponder).
    for (auto& node : chainVec) {
      if (node) {
        try { node->shutdown(); } catch (...) {}
      }
    }

    rapidjson::StringBuffer sb;
    rapidjson::Writer<rapidjson::StringBuffer> w(sb);
    w.StartObject();
    w.Key("type"); w.String("canceled");
    w.Key("id");   w.String(reqId.c_str());
    w.EndObject();
    sendTo(connId, sb.GetString());
  }
}

void WsBridge::onClose(const std::string& connId) {
  std::unordered_map<std::string, std::shared_ptr<krn::INode>> subs;
  std::unordered_map<std::string, std::vector<std::shared_ptr<krn::INode>>> chainNodes;
  {
    std::lock_guard<std::mutex> lk(mx_);
    connections_.erase(connId);
    auto it = active_.find(connId);
    if (it != active_.end()) {
      subs = std::move(it->second);
      active_.erase(it);
    }
    auto chit = chains_.find(connId);
    if (chit != chains_.end()) {
      chainNodes = std::move(chit->second);
      chains_.erase(chit);
    }
  }

  // Shutdown head nodes (Listeners) — unregisters from dispatcher.
  for (auto& [id, node] : subs) {
    if (node) {
      try { node->shutdown(); } catch (...) {}
    }
  }

  // Shutdown all pipeline nodes (including terminal WSResponders).
  for (auto& [id, chain] : chainNodes) {
    for (auto& node : chain) {
      if (node) {
        try { node->shutdown(); } catch (...) {}
      }
    }
  }

  krn::util::logger().log(krn::util::LogLevel::Info,
                          "WsBridge.onClose",
                          {{"connId", connId}});
}

void WsBridge::sendTo(const std::string& connId, const std::string& msg) {
  std::lock_guard<std::mutex> lk(mx_);
  auto it = connections_.find(connId);
  if (it != connections_.end() && it->second) {
    try {
      it->second(msg);
    } catch (const std::exception& ex) {
      krn::util::logger().log(krn::util::LogLevel::Error,
                              "WsBridge.sendTo failed",
                              {{"connId", connId}, {"err", ex.what()}});
    }
  }
}

} // namespace krn::ws

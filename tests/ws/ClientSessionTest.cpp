// ENC-48: live-socket coverage for ClientSession failure paths. Boots a
// real WebSocketServer on 127.0.0.1:0 and sends malformed / oversize /
// oversubscribed payloads through Beast, asserting the server emits the
// expected error frames.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/ExecutionContext.hpp"
#include "krn/FunctionRegistry.hpp"
#include "krn/NodeRegistry.hpp"
#include "krn/OutputKey.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/server/WebSocketServer.hpp"
#include "../support/ScopedPipelineOnly.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <atomic>
#include <cstdint>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace beast = boost::beast;
namespace asio  = boost::asio;
namespace ws    = beast::websocket;
using tcp       = asio::ip::tcp;

namespace {

struct ServerHarness {
  asio::io_context                    ioc;
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> work;
  std::unique_ptr<krn::rt::ThreadPool> pool;
  std::unique_ptr<krn::AtomicStore>    store;
  std::unique_ptr<krn::Dispatcher>     dispatcher;
  std::unique_ptr<krn::ExecutionContext> exec;
  std::unique_ptr<krn::WebSocketServer>  server;
  std::thread                            ioThread;

  ServerHarness() {
    pool       = std::make_unique<krn::rt::ThreadPool>(1);
    store      = std::make_unique<krn::AtomicStore>();
    dispatcher = std::make_unique<krn::Dispatcher>(pool.get(), store.get());
    exec       = std::make_unique<krn::ExecutionContext>(store.get(), pool.get());
    server     = std::make_unique<krn::WebSocketServer>(ioc, exec.get(), dispatcher.get(), 0);
    server->run();
    work     = std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
                 ioc.get_executor());
    ioThread = std::thread([this]{ ioc.run(); });
  }

  ~ServerHarness() {
    try { server->stopAccept(); } catch (...) {}
    try { server->closeAll();   } catch (...) {}
    if (work) work.reset();
    ioc.stop();
    if (ioThread.joinable()) ioThread.join();
  }

  unsigned short port() const { return server->port(); }
};

// Connect to the harness' WS endpoint. Returns a connected stream.
ws::stream<tcp::socket> connect(asio::io_context& clientIoc, unsigned short port) {
  tcp::resolver resolver(clientIoc);
  auto endpoints = resolver.resolve("127.0.0.1", std::to_string(port));
  ws::stream<tcp::socket> stream(clientIoc);
  asio::connect(stream.next_layer(), endpoints);
  stream.handshake("127.0.0.1", "/");
  return stream;
}

// Read one frame with a bounded wall-clock timeout. Returns empty on timeout.
// Driven entirely on THIS thread via run_for — no second thread touches the
// socket, so there is no read/close data race (TSan-clean). The client
// io_context is otherwise idle (only the server harness runs its own).
std::string readFrameBounded(ws::stream<tcp::socket>& stream,
                             std::chrono::milliseconds timeout) {
  auto& ioc = static_cast<asio::io_context&>(stream.get_executor().context());
  beast::flat_buffer buf;
  std::string out;
  bool completed = false;
  stream.async_read(buf, [&](beast::error_code ec, std::size_t) {
    completed = true;
    if (!ec) out = beast::buffers_to_string(buf.data());
  });
  ioc.restart();
  ioc.run_for(timeout);
  if (!completed) {
    // Timed out with a read still pending: cancel it and drain so the handler
    // (holding references to these locals) runs before we return.
    beast::error_code ec;
    stream.next_layer().cancel(ec);
    ioc.restart();
    ioc.run_for(std::chrono::milliseconds(200));
  }
  return out;
}

// Read frames under a SINGLE watchdog (so an intermediate frame never trips a
// per-read close), returning the first frame whose "type" == wantType, or "" on
// timeout. Used as a deterministic readiness/observation barrier in place of
// fixed sleeps (L18): the "subscribed" ack means the Listener is registered;
// the "canceled" frame means the subscription is torn down.
std::string readUntilType(ws::stream<tcp::socket>& stream,
                          const char* wantType,
                          std::chrono::milliseconds budget) {
  // Single-threaded bounded read loop (see readFrameBounded): each frame is read
  // via async_read + run_for against the shared deadline, so no second thread
  // ever closes the socket out from under an in-flight read (TSan-clean).
  auto& ioc = static_cast<asio::io_context&>(stream.get_executor().context());
  auto deadline = std::chrono::steady_clock::now() + budget;
  std::string out;
  for (;;) {
    auto now = std::chrono::steady_clock::now();
    if (now >= deadline) break;
    auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    beast::flat_buffer buf;
    std::string frame;
    bool completed = false, ok = false;
    stream.async_read(buf, [&](beast::error_code ec, std::size_t) {
      completed = true;
      if (!ec) { frame = beast::buffers_to_string(buf.data()); ok = true; }
    });
    ioc.restart();
    ioc.run_for(remaining);
    if (!completed) {                 // budget elapsed with read pending
      beast::error_code ec;
      stream.next_layer().cancel(ec);
      ioc.restart();
      ioc.run_for(std::chrono::milliseconds(200));
      break;
    }
    if (!ok) break;                   // connection closed/errored
    rapidjson::Document d;
    d.Parse(frame.c_str());
    if (!d.HasParseError() && d.IsObject() && d.HasMember("type") &&
        d["type"].IsString() &&
        std::string(d["type"].GetString()) == wantType) {
      out = std::move(frame);
      break;
    }
  }
  return out;
}

// Parse a frame as a JSON object; ASSERT it has type=="error". Return the
// "where" and "message" fields.
struct ErrorFrame {
  std::string where;
  std::string message;
  // ENC-1396: the request the rejection belongs to, as the frame renders it —
  // `key` for an int subscription, `requestId` for a string one. Both stay
  // absent on a connection-level error, which has no request to name.
  bool                hasKey{false};
  int                 key{0};
  bool                hasRequestId{false};
  std::string         requestId;
};

ErrorFrame expectErrorFrame(const std::string& payload) {
  ErrorFrame ef;
  rapidjson::Document doc;
  doc.Parse(payload.c_str());
  EXPECT_FALSE(doc.HasParseError()) << "frame is not JSON: " << payload;
  EXPECT_TRUE(doc.IsObject());
  EXPECT_TRUE(doc.HasMember("type"));
  if (doc.HasMember("type") && doc["type"].IsString()) {
    EXPECT_STREQ(doc["type"].GetString(), "error") << "frame: " << payload;
  }
  if (doc.HasMember("where") && doc["where"].IsString())
    ef.where = doc["where"].GetString();
  if (doc.HasMember("message") && doc["message"].IsString())
    ef.message = doc["message"].GetString();
  if (doc.HasMember("key") && doc["key"].IsInt()) {
    ef.hasKey = true;
    ef.key    = doc["key"].GetInt();
  }
  if (doc.HasMember("requestId") && doc["requestId"].IsString()) {
    ef.hasRequestId = true;
    ef.requestId    = doc["requestId"].GetString();
  }
  return ef;
}

} // namespace

TEST(ClientSessionTest, UnknownTypeReturnsError) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(R"({"type":"nope"})"));
  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty()) << "no frame received";

  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "type");
  EXPECT_NE(err.message.find("unknown type"), std::string::npos)
      << "message: " << err.message;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, ParseErrorOnInvalidJson) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer("{not json"));
  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty());

  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "parse");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, SubscribeRejectsOversizedStreamKey) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // MAX_STREAM_KEY_LEN is 64 in ClientSession.cpp.
  std::string oversized(80, 'X');
  std::string req =
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":")" + oversized
    + R"(","field":"px"}]})";
  stream.write(asio::buffer(req));

  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty());
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "subscribe");
  EXPECT_NE(err.message.find("streamKey"), std::string::npos)
      << "message: " << err.message;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, SubscribeRejectsOversizedField) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // MAX_FIELD_LEN is 128 in ClientSession.cpp.
  std::string oversized(150, 'F');
  std::string req =
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":"X","field":")" + oversized
    + R"("}]})";
  stream.write(asio::buffer(req));

  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty());
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "subscribe");
  EXPECT_NE(err.message.find("field"), std::string::npos)
      << "message: " << err.message;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-101 push-vs-pull rule: a subscribe with field=ob.* must round-trip
// as an `error` frame whose `where` is "build" (TreeBuilder catch block at
// src/server/ClientSession.cpp ~line 510) and whose `message` contains
// the literal "pipeline-only" + the offending field. This is the only
// test that exercises the full WS round-trip; ListenerTest +
// TreeBuilderTest already cover the reject at lower layers.
TEST(ClientSessionTest, SubscribeRejectsObListenerField) {
  const krn::testsupport::ScopedPipelineOnly ob("ob");
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  std::string req =
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":"NEXO","field":"ob.best.bid.price"}]})";
  stream.write(asio::buffer(req));

  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty()) << "expected an error frame; got nothing";
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "build")
      << "ENC-101 reject is thrown from TreeBuilder, caught by the 'build' "
         "catch in ClientSession; got where=" << err.where;
  EXPECT_NE(err.message.find("pipeline-only"), std::string::npos)
      << "message must echo the canonical ENC-101 wording; got: " << err.message;
  EXPECT_NE(err.message.find("ob.best.bid.price"), std::string::npos)
      << "message must echo the offending field; got: " << err.message;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1700 / SPEC specs/2026-11-30-manifest-view-plan D11: a request whose
// terminal receives a `Record` SUBSCRIBES, and the Record reaches the client as
// a JSON object on the ordinary `update` frame. (ENC-1293 used to refuse this
// shape with a `where:"build"` error; krn is now consumer-agnostic and guards
// nothing on a consumer's behalf.) Proved over a real socket, because the
// serialiser that matters is ClientSession's `sendFn`, not a node.
TEST(ClientSessionTest, SubscribeEmitsRecordValuedTerminalOnTheWire) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  std::string req =
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":"AAPL","field":"lastPrice",)"
    R"("pipeline":[{"type":"Pack","fields":{)"
    R"("ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},)"
    R"("bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}}]}]})";
  stream.write(asio::buffer(req));

  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "a Pack-terminated request must subscribe (ENC-1700)";

  auto ev = std::make_shared<rapidjson::Document>();
  ev->SetObject();
  ev->AddMember("bid", 1000.0, ev->GetAllocator());
  ev->AddMember("ask", 1000.5, ev->GetAllocator());
  krn::Event tick;
  tick.type    = "tick";
  tick.symbol  = "AAPL";
  tick.payload = std::move(ev);
  srv.dispatcher->onTick(tick);

  const std::string payload = readUntilType(stream, "update", std::chrono::seconds(2));
  ASSERT_FALSE(payload.empty()) << "no 'update' frame for the Record";

  rapidjson::Document upd;
  upd.Parse(payload.c_str());
  ASSERT_FALSE(upd.HasParseError()) << payload;
  ASSERT_TRUE(upd.HasMember("value")) << payload;
  const auto& v = upd["value"];
  ASSERT_TRUE(v.IsObject()) << "a Record must serialise as a JSON object: " << payload;
  ASSERT_EQ(v.MemberCount(), 2u) << payload;
  auto m = v.MemberBegin();
  EXPECT_STREQ(m->name.GetString(), "ask") << "declared field order is kept: " << payload;
  EXPECT_DOUBLE_EQ(m->value.GetDouble(), 1000.5) << payload;
  ++m;
  EXPECT_STREQ(m->name.GetString(), "bid") << payload;
  EXPECT_DOUBLE_EQ(m->value.GetDouble(), 1000.0) << payload;
  ASSERT_TRUE(upd.HasMember("key") && upd["key"].IsInt()) << payload;
  EXPECT_EQ(upd["key"].GetInt(), 1);
  EXPECT_FALSE(upd.HasMember("bucketStartMs"))
      << "an un-bucketed Record declares no bucket basis: " << payload;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// The scalar reduction over the same socket: `Pack -> Field -> Responder`
// subscribes too. Kept from ENC-1293 as the control for the test above.
TEST(ClientSessionTest, SubscribeAcceptsPackFieldResponder) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  std::string req =
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":"AAPL","field":"lastPrice",)"
    R"("pipeline":[{"type":"Pack","fields":{)"
    R"("ask":{"type":"Listener","streamKey":"AAPL","field":"ask"},)"
    R"("bid":{"type":"Listener","streamKey":"AAPL","field":"bid"}}},)"
    R"({"type":"Field","name":"bid"}]}]})";
  stream.write(asio::buffer(req));

  auto frame = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty())
      << "Pack -> Field -> Responder must subscribe";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, CancelMissingKeysArrayError) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(R"({"type":"cancel"})"));
  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty());
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "cancel");
  EXPECT_NE(err.message.find("keys"), std::string::npos);

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, CancelNonIntegerKeysError) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(R"({"type":"cancel","keys":["abc"]})"));
  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty());
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "cancel");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

TEST(ClientSessionTest, RateLimitEnforcedOnBurstSubscribes) {
  // RATE_LIMIT_BURST is 20 subscribe-batch invocations; the 21st should
  // produce a "rate limit exceeded" error frame.
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // Send 22 subscribe messages back-to-back (each is one rate-limit token).
  // The first 20 are accepted. The 21st should be rate-limited.
  for (int i = 0; i < 22; ++i) {
    std::string req =
      std::string(R"({"type":"subscribe","requests":[{"key":)") + std::to_string(i) +
      R"(,"streamKey":"R","field":"px"}]})";
    stream.write(asio::buffer(req));
  }

  bool sawRateLimit = false;
  for (int i = 0; i < 30 && !sawRateLimit; ++i) {
    auto frame = readFrameBounded(stream, std::chrono::milliseconds(100));
    if (frame.empty()) break;
    rapidjson::Document doc;
    doc.Parse(frame.c_str());
    if (doc.HasParseError() || !doc.IsObject()) continue;
    if (doc.HasMember("type") && doc["type"].IsString() &&
        std::string(doc["type"].GetString()) == "error" &&
        doc.HasMember("message") && doc["message"].IsString()) {
      const std::string msg = doc["message"].GetString();
      if (msg.find("rate limit") != std::string::npos) {
        sawRateLimit = true;
      }
    }
  }

  EXPECT_TRUE(sawRateLimit)
      << "expected at least one 'rate limit exceeded' error after 22 bursts";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// krn-string-id-subscriptions phase 2: subscribe via the embassy-shaped
// {id:"<string>"} input. The ack must carry "requestId" (not "key"); the
// value frame must too. No "key" field in either path.
TEST(ClientSessionTest, SubscribeWithStringIdEchoesRequestId) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"r-NEXO-test","streamKey":"STRID","field":"px"}]})";
  stream.write(asio::buffer(req));

  // Deterministic readiness (L18): the ack guarantees the listener is wired,
  // so the injected tick must produce an update — no fixed sleep needed.
  std::string ackPayload = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  ASSERT_FALSE(ackPayload.empty()) << "no 'subscribed' ack received";

  auto ev = std::make_shared<rapidjson::Document>();
  ev->SetObject();
  ev->AddMember("px", 7.5, ev->GetAllocator());
  krn::Event tick;
  tick.type = "tick";
  tick.symbol = "STRID";
  tick.payload = std::move(ev);
  srv.dispatcher->onTick(tick);

  std::string updatePayload = readUntilType(stream, "update", std::chrono::seconds(2));
  ASSERT_FALSE(updatePayload.empty()) << "no 'update' frame received";

  rapidjson::Document ack; ack.Parse(ackPayload.c_str());
  EXPECT_TRUE(ack.HasMember("requestId")) << "ack: " << ackPayload;
  EXPECT_FALSE(ack.HasMember("key")) << "ack must not have 'key' field for string-id sub: " << ackPayload;
  if (ack.HasMember("requestId") && ack["requestId"].IsString())
    EXPECT_STREQ(ack["requestId"].GetString(), "r-NEXO-test");

  rapidjson::Document upd; upd.Parse(updatePayload.c_str());
  EXPECT_TRUE(upd.HasMember("requestId")) << "update: " << updatePayload;
  EXPECT_FALSE(upd.HasMember("key")) << "update must not have 'key' field: " << updatePayload;
  if (upd.HasMember("requestId") && upd["requestId"].IsString())
    EXPECT_STREQ(upd["requestId"].GetString(), "r-NEXO-test");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// Mixed int + string subscriptions on the same session. Each value frame
// must carry the field-shape that matches its subscription's input form.
TEST(ClientSessionTest, MixedIntAndStringSubsCoexist) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // Two subscriptions on the same streamKey but different fields, so values
  // route to one or the other deterministically.
  stream.write(asio::buffer(
    R"({"type":"subscribe","requests":[{"key":1,"streamKey":"MIX","field":"px"}]})"));
  stream.write(asio::buffer(
    R"({"type":"subscribe","requests":[{"id":"alpha","streamKey":"MIX","field":"qty"}]})"));

  // Deterministic readiness (L18): both subscriptions must be acked before the
  // tick so each routes to a live listener. Two subscribes -> two acks.
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "first subscribe never acked";
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "second subscribe never acked";

  auto payload = std::make_shared<rapidjson::Document>();
  payload->SetObject();
  payload->AddMember("px", 11.0, payload->GetAllocator());
  payload->AddMember("qty", 22.0, payload->GetAllocator());
  krn::Event tick;
  tick.type = "tick";
  tick.symbol = "MIX";
  tick.payload = std::move(payload);
  srv.dispatcher->onTick(tick);

  bool sawIntFrame = false;
  bool sawStringFrame = false;
  for (int i = 0; i < 12 && (!sawIntFrame || !sawStringFrame); ++i) {
    auto frame = readFrameBounded(stream, std::chrono::milliseconds(500));
    if (frame.empty()) break;
    rapidjson::Document doc;
    doc.Parse(frame.c_str());
    if (doc.HasParseError() || !doc.IsObject()) continue;
    if (!doc.HasMember("type") || std::string(doc["type"].GetString()) != "update") continue;

    if (doc.HasMember("key") && doc["key"].IsInt() && doc["key"].GetInt() == 1) {
      sawIntFrame = true;
      EXPECT_FALSE(doc.HasMember("requestId")) << "int-keyed frame must not have requestId: " << frame;
    } else if (doc.HasMember("requestId") && doc["requestId"].IsString() &&
               std::string(doc["requestId"].GetString()) == "alpha") {
      sawStringFrame = true;
      EXPECT_FALSE(doc.HasMember("key")) << "string-keyed frame must not have key: " << frame;
    }
  }

  EXPECT_TRUE(sawIntFrame) << "no int-keyed update frame for key=1";
  EXPECT_TRUE(sawStringFrame) << "no string-keyed update frame for id=alpha";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// Cancel-by-ids removes the string-keyed subscription. After cancel, no
// further update frames should fire for that id.
TEST(ClientSessionTest, CancelByIdsRemovesStringKeyedSub) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(
    R"({"type":"subscribe","requests":[{"id":"foo","streamKey":"CANCEL","field":"px"}]})"));

  // Deterministic readiness (L18): wait for the ack so the listener is live.
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "subscribe never acked";

  // Confirm the sub is live by firing a tick and observing an update.
  auto ev1 = std::make_shared<rapidjson::Document>();
  ev1->SetObject();
  ev1->AddMember("px", 1.0, ev1->GetAllocator());
  krn::Event t1;
  t1.type = "tick"; t1.symbol = "CANCEL"; t1.payload = std::move(ev1);
  srv.dispatcher->onTick(t1);

  bool sawPreCancelUpdate = false;
  for (int i = 0; i < 6 && !sawPreCancelUpdate; ++i) {
    auto frame = readFrameBounded(stream, std::chrono::milliseconds(300));
    if (frame.empty()) break;
    rapidjson::Document doc;
    doc.Parse(frame.c_str());
    if (!doc.HasParseError() && doc.IsObject() && doc.HasMember("type") &&
        std::string(doc["type"].GetString()) == "update") {
      sawPreCancelUpdate = true;
    }
  }
  ASSERT_TRUE(sawPreCancelUpdate) << "string-id sub never fired even before cancel";

  // Cancel by ids array. The server emits a "canceled" frame AFTER it removes
  // and shuts down the subscription (ClientSession::handleCancel), so waiting
  // for it is a deterministic barrier (L18) — no fixed sleep/drain needed.
  stream.write(asio::buffer(R"({"type":"cancel","ids":["foo"]})"));
  ASSERT_FALSE(readUntilType(stream, "canceled", std::chrono::seconds(2)).empty())
      << "cancel was never acknowledged with a 'canceled' frame";

  // Fire another tick — no update frame should follow.
  auto ev2 = std::make_shared<rapidjson::Document>();
  ev2->SetObject();
  ev2->AddMember("px", 2.0, ev2->GetAllocator());
  krn::Event t2;
  t2.type = "tick"; t2.symbol = "CANCEL"; t2.payload = std::move(ev2);
  srv.dispatcher->onTick(t2);

  bool sawPostCancelUpdate = false;
  for (int i = 0; i < 4; ++i) {
    auto frame = readFrameBounded(stream, std::chrono::milliseconds(200));
    if (frame.empty()) break;
    rapidjson::Document doc;
    doc.Parse(frame.c_str());
    if (!doc.HasParseError() && doc.IsObject() && doc.HasMember("type") &&
        std::string(doc["type"].GetString()) == "update" &&
        doc.HasMember("requestId") && doc["requestId"].IsString() &&
        std::string(doc["requestId"].GetString()) == "foo") {
      sawPostCancelUpdate = true;
    }
  }

  EXPECT_FALSE(sawPostCancelUpdate)
    << "received update frame for id='foo' after cancel by ids";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ---------------------------------------------------------------------------
// ENC-1280 — the bucket basis on the LIVE serialiser.
//
// SPEC specs/2026-09-20-timestamps-on-the-wire/SPEC.md D9, and its §5
// correction: `src/ws/WSResponder.cpp` is dead code (WsBridge is constructed
// nowhere outside tests/ws/WsBridgeTest.cpp), so a stamp plumbed through it
// would have had no runtime effect — the ENC-813 failure class. The live
// producer is the `sendFn` lambda inside ClientSession::handleSubscribe,
// reached from main.cpp -> WebSocketServer -> ClientSession.
//
// This test refuses to assume that. It boots a REAL WebSocketServer (the same
// class main.cpp constructs), connects a REAL Beast WebSocket client, and
// reads the bytes off the socket. Nothing below touches a node directly.
// ---------------------------------------------------------------------------

namespace {

// ENC-1761 (chart-fill D-f): the windows run on EVENT time, so a test puts a
// tick in a known bucket by the time it stamps on it — no wall clock is read
// and nothing waits for a boundary. kGridT0Ms is on every grid used here.
constexpr std::int64_t kGridT0Ms = 1'789'862'400'000LL;
constexpr std::int64_t kMsNs     = 1'000'000LL;

void sendTick(krn::Dispatcher& d, const char* sym, double px, std::int64_t atMs) {
  auto ev = std::make_shared<rapidjson::Document>();
  ev->SetObject();
  ev->AddMember("px", px, ev->GetAllocator());
  krn::Event tick;
  tick.type        = "tick";
  tick.symbol      = sym;
  tick.payload     = std::move(ev);
  tick.eventTimeNs = atMs * kMsNs;
  d.onTick(tick);
}

} // namespace

// A bucketed pipeline (TumblingWindow -> VectorReducer -> Responder) must put
// an exact, grid-aligned integer `bucketStartMs` on the wire. The
// VectorReducer hop is deliberate: it constructs a new StreamValue, so this
// also proves the stamp survives a value-transforming node on the real path.
TEST(ClientSessionTest, BucketedPipelineStampsBucketStartMsOnTheWire) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  constexpr std::int64_t kPeriodMs = 100;

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"r-bucket","streamKey":"TWLIVE","field":"px",)"
    R"("pipeline":[{"type":"TumblingWindow","periodMs":100},)"
    R"({"type":"VectorReducer","fn":"max"}]}]})";
  stream.write(asio::buffer(req));

  std::string ackPayload = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  ASSERT_FALSE(ackPayload.empty()) << "no 'subscribed' ack received";

  // One tick in the bucket at kGridT0Ms + 300, one in the next to close it.
  sendTick(*srv.dispatcher, "TWLIVE", 7.5, kGridT0Ms + 300 + 42);
  sendTick(*srv.dispatcher, "TWLIVE", 1.0, kGridT0Ms + 400 + 1);

  std::string updatePayload = readUntilType(stream, "update", std::chrono::seconds(3));
  ASSERT_FALSE(updatePayload.empty()) << "no 'update' frame received";

  rapidjson::Document upd;
  upd.Parse(updatePayload.c_str());
  ASSERT_FALSE(upd.HasParseError()) << updatePayload;

  ASSERT_TRUE(upd.HasMember("bucketStartMs"))
      << "the live update frame carries no bucket basis: " << updatePayload;
  // Must be a JSON integer, not a double — a current ms epoch needs 41 bits
  // and the float32 lane D4 rejects would quantise it to ~2-minute steps.
  ASSERT_TRUE(upd["bucketStartMs"].IsInt64())
      << "bucketStartMs must be an exact integer: " << updatePayload;

  const std::int64_t stamp = upd["bucketStartMs"].GetInt64();
  EXPECT_NE(stamp, 0) << "boundary discarded before the wire: " << updatePayload;
  EXPECT_EQ(stamp % kPeriodMs, 0)
      << "stamp is off the grid TumblingWindow aligns to: " << updatePayload;
  EXPECT_EQ(stamp, kGridT0Ms + 300)
      << "the bar must be the event-time bucket the tick landed in: " << updatePayload;

  // The rest of the frame is unchanged.
  EXPECT_STREQ(upd["type"].GetString(), "update");
  EXPECT_TRUE(upd.HasMember("streamKey"));
  EXPECT_TRUE(upd.HasMember("value"));
  EXPECT_TRUE(upd.HasMember("requestId"));

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1763 / chart-fill SPEC D-k — ACCEPTANCE. Subscribing to a time-bucketed
// tree returns, in the `subscribed` ack, a key list with one event-time key and
// its grid, in treaty StreamKey's JSON shape, for the agent to copy into
// StreamSchema.keys.
TEST(ClientSessionTest, BucketedSubscriptionAckReportsItsOneEventTimeKey) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"r-keys","streamKey":"KEYLIVE","field":"px",)"
    R"("name":"bars","pipeline":[{"type":"TumblingWindow","periodMs":60000},)"
    R"({"type":"VectorReducer","fn":"max"}]}]})";
  stream.write(asio::buffer(req));

  const std::string ack = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  EXPECT_EQ(ack,
    R"({"type":"subscribed","requestId":"r-keys","name":"bars","keys":[)"
    R"({"name":"time","dtype":"STREAM_KEY_DTYPE_INT64","kind":"STREAM_KEY_KIND_ORDERED",)"
    R"("grid":{"int64Value":"60000000000"},"eventTime":true,)"
    R"("encoding":{"form":"STREAM_KEY_ENCODING_FORM_FULL"}}]})");

  rapidjson::Document d;
  d.Parse(ack.c_str());
  ASSERT_FALSE(d.HasParseError()) << ack;
  ASSERT_TRUE(d.HasMember("keys") && d["keys"].IsArray()) << ack;
  int eventTimeKeys = 0;
  for (const auto& k : d["keys"].GetArray())
    if (k.HasMember("eventTime") && k["eventTime"].GetBool()) ++eventTimeKeys;
  EXPECT_EQ(eventTimeKeys, 1) << ack;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ---------------------------------------------------------------------------
// ENC-1834 / chart-fill SPEC D-m, M8 — every declared key's VALUE on the
// update frame, in the ack's key order and the key's own units, as exact JSON
// integers / full-precision doubles. The whole frame is pinned byte for byte.
// ---------------------------------------------------------------------------

namespace {

// A plugin's bucketing node, registered from the test (P0: one builder and
// one key declaration, nothing else). It buckets each value on a 100 ms
// event-time grid and on a `price` key, stamping both, as a depth heat map's
// node would: `price` is the value itself, so the test can choose it.
class Enc1834DepthNode : public krn::INode {
public:
  explicit Enc1834DepthNode(std::shared_ptr<krn::INode> ds) : ds_(std::move(ds)) {}
  void onValue(const krn::StreamValue& sv) override {
    krn::StreamValue out = sv;
    const std::int64_t ms = sv.eventTimeNs / kMsNs;
    out.bucketStartMs = ms - ms % 100;
    out.keys = {krn::KeyValue{"price", krn::OutputKeyScalar::ofFloat64(std::get<double>(sv.value))}};
    if (ds_) ds_->onValue(out);
  }
  void shutdown() noexcept override { ds_.reset(); }
private:
  std::shared_ptr<krn::INode> ds_;
};

std::string registerEnc1834Depth() {
  static std::atomic<int> n{0};
  const std::string t = "Enc1834Depth" + std::to_string(n.fetch_add(1));
  krn::engine::NodeTypeRegistry::registerNodeType(t,
    [](const rapidjson::Value&, const std::string&, const krn::tree::Deps&,
       std::shared_ptr<krn::INode> downstream) -> std::shared_ptr<krn::INode> {
      return std::make_shared<Enc1834DepthNode>(std::move(downstream));
    });
  krn::engine::NodeTypeRegistry::declareOutputKeys(t, [](const rapidjson::Value&) {
    krn::OutputKey price;
    price.name  = "price";
    price.dtype = krn::OutputKey::Dtype::Float64;
    price.grid  = krn::OutputKeyScalar::ofFloat64(0.25);
    return std::vector<krn::OutputKey>{krn::OutputKey::eventTimeBucket(100), price};
  });
  return t;
}

} // namespace

// ACCEPTANCE: a TumblingWindow tree's update frame carries the `time` key's
// value in ns, equal to the bucket start, as an exact integer.
TEST(ClientSessionTest, KeyedUpdateFrameCarriesEventTimeKeyInNanoseconds) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"r-kv","streamKey":"KVLIVE","field":"px",)"
    R"("pipeline":[{"type":"TumblingWindow","periodMs":100},)"
    R"({"type":"VectorReducer","fn":"max"}]}]})")));
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty());

  sendTick(*srv.dispatcher, "KVLIVE", 7.5, kGridT0Ms + 342);
  sendTick(*srv.dispatcher, "KVLIVE", 1.0, kGridT0Ms + 401);

  const std::string upd = readUntilType(stream, "update", std::chrono::seconds(3));
  const std::int64_t startMs = kGridT0Ms + 300;
  EXPECT_EQ(upd,
    R"({"type":"update","requestId":"r-kv","streamKey":"KVLIVE","value":7.5,)"
    R"("bucketStartMs":)" + std::to_string(startMs) +
    R"(,"watermarkNs":)" + std::to_string((kGridT0Ms + 342) * kMsNs) +
    R"(,"keyValues":[)" + std::to_string(startMs * kMsNs) + "]}");

  rapidjson::Document d;
  d.Parse(upd.c_str());
  ASSERT_FALSE(d.HasParseError()) << upd;
  ASSERT_TRUE(d["keyValues"].IsArray() && d["keyValues"].Size() == 1u) << upd;
  ASSERT_TRUE(d["keyValues"][0].IsInt64()) << "the ns key must be an exact integer: " << upd;
  EXPECT_EQ(d["keyValues"][0].GetInt64(), startMs * kMsNs);

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ACCEPTANCE: a tree declaring two keys carries both, in the ack's order, each
// in its own dtype: `time` as INT64 ns, `price` as a full-precision double.
TEST(ClientSessionTest, KeyedUpdateFrameCarriesEveryDeclaredKeyInAckOrder) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();
  const std::string depth = registerEnc1834Depth();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(
    R"({"type":"subscribe","requests":[{"id":"r-kv2","streamKey":"KV2LIVE","field":"px",)"
    // The Expr hop proves a one-value transform carries the plugin's key on.
    R"("pipeline":[{"type":")" + depth + R"("},{"type":"Expr","expr":{"ref":"value"}}]}]})"));
  const std::string ack = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  rapidjson::Document a;
  a.Parse(ack.c_str());
  ASSERT_FALSE(a.HasParseError()) << ack;
  ASSERT_TRUE(a.HasMember("keys") && a["keys"].Size() == 2u) << ack;
  EXPECT_STREQ(a["keys"][0]["name"].GetString(), "time") << ack;
  EXPECT_STREQ(a["keys"][1]["name"].GetString(), "price") << ack;

  // A price no float32 (and no short decimal) holds exactly.
  const double price = 0.1 + 0.2;
  sendTick(*srv.dispatcher, "KV2LIVE", price, kGridT0Ms + 1'234);

  const std::string upd = readUntilType(stream, "update", std::chrono::seconds(3));
  const std::int64_t startMs = kGridT0Ms + 1'200;
  EXPECT_EQ(upd,
    R"({"type":"update","requestId":"r-kv2","streamKey":"KV2LIVE","value":0.30000000000000004,)"
    R"("bucketStartMs":)" + std::to_string(startMs) +
    R"(,"watermarkNs":)" + std::to_string((kGridT0Ms + 1'234) * kMsNs) +
    R"(,"keyValues":[)" + std::to_string(startMs * kMsNs) + R"(,0.30000000000000004]})");

  rapidjson::Document d;
  d.Parse(upd.c_str());
  ASSERT_FALSE(d.HasParseError()) << upd;
  ASSERT_TRUE(d["keyValues"].IsArray() && d["keyValues"].Size() == 2u) << upd;
  EXPECT_TRUE(d["keyValues"][0].IsInt64()) << upd;
  ASSERT_TRUE(d["keyValues"][1].IsDouble()) << upd;
  EXPECT_EQ(d["keyValues"][1].GetDouble(), price) << "the double lost precision: " << upd;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// An unkeyed tree's frame keeps its exact shape: no `keyValues`.
TEST(ClientSessionTest, UnkeyedUpdateFrameCarriesNoKeyValues) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"r-raw","streamKey":"RAWKV","field":"px"}]})")));
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty());

  sendTick(*srv.dispatcher, "RAWKV", 2.5, kGridT0Ms + 7);

  const std::string upd = readUntilType(stream, "update", std::chrono::seconds(3));
  EXPECT_EQ(upd,
    R"({"type":"update","requestId":"r-raw","streamKey":"RAWKV","value":2.5,"watermarkNs":)" +
    std::to_string((kGridT0Ms + 7) * kMsNs) + "}");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1763 — ACCEPTANCE. A tree whose output would carry two event-time keys
// (branches on different grids merging into one Pack) is refused at build: an
// error frame naming both branches, no ack, nothing subscribed.
TEST(ClientSessionTest, TwoEventTimeKeysAreRefusedAtBuild) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"r-two","streamKey":"TWOKEY","field":"px",)"
    R"("node":{"type":"Pack","fields":{)"
    R"("a":{"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":60000},{"type":"VectorReducer","fn":"max"}]},)"
    R"("b":{"type":"Chain","stages":[{"type":"TumblingWindow","periodMs":300000},{"type":"VectorReducer","fn":"max"}]}}}}]})";
  stream.write(asio::buffer(req));

  const std::string frame = readFrameBounded(stream, std::chrono::seconds(2));
  rapidjson::Document d;
  d.Parse(frame.c_str());
  ASSERT_FALSE(d.HasParseError()) << frame;
  EXPECT_STREQ(d["type"].GetString(), "error") << frame;
  EXPECT_STREQ(d["where"].GetString(), "build") << frame;
  EXPECT_NE(std::string(d["message"].GetString()).find("two event-time output keys"),
            std::string::npos) << frame;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// The complement, and the compatibility guarantee: a subscription with no
// bucketing declares no basis, so the key is ABSENT — not `0`, which would
// read as a 1970 epoch. Un-bucketed update frames keep the exact four-key
// shape they had before ENC-1280.
TEST(ClientSessionTest, UnbucketedSubscriptionEmitsNoBucketStartMs) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"r-raw","streamKey":"RAWLIVE","field":"px"}]})";
  stream.write(asio::buffer(req));

  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty());

  auto ev = std::make_shared<rapidjson::Document>();
  ev->SetObject();
  ev->AddMember("px", 3.25, ev->GetAllocator());
  krn::Event tick;
  tick.type   = "tick";
  tick.symbol = "RAWLIVE";
  tick.payload = std::move(ev);
  srv.dispatcher->onTick(tick);

  std::string updatePayload = readUntilType(stream, "update", std::chrono::seconds(2));
  ASSERT_FALSE(updatePayload.empty()) << "no 'update' frame received";

  rapidjson::Document upd;
  upd.Parse(updatePayload.c_str());
  ASSERT_FALSE(upd.HasParseError()) << updatePayload;
  EXPECT_FALSE(upd.HasMember("bucketStartMs"))
      << "an un-bucketed stream must declare no basis at all: " << updatePayload;
  // ENC-1762: the tick carried no event time, so the stream has no position
  // in the data and the frame carries no watermark — not a 0.
  EXPECT_FALSE(upd.HasMember("watermarkNs"))
      << "an untimed stream must report no watermark: " << updatePayload;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1700 / SPEC specs/2026-11-30-manifest-view-plan D2, D11 — the bar
// itself on the wire. TumblingWindow -> VectorReducer x4 -> Pack{o,h,l,c}: one
// window (a `Let` binding) feeds four reducers, and the Pack is the terminal.
// The client must receive ONE `update` frame whose `value` is the JSON object
// {o,h,l,c} in that order and whose `bucketStartMs` is the bucket's exact,
// grid-aligned epoch. Only one bucket is driven, so `Pack` completes exactly
// once and the first frame IS the bar (RecordTerminalTest covers the
// multi-bucket emission sequence).
TEST(ClientSessionTest, OhlcPackTerminalPutsTheBarAndItsEpochOnTheWire) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  constexpr std::int64_t kPeriodMs = 200;

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"bars","streamKey":"OHLC","field":"px",)"
    R"("node":{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":200}},)"
    R"("body":{"type":"Pack","fields":{)"
    R"("o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},)"
    R"("h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},)"
    R"("l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},)"
    R"("c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}}]})";
  stream.write(asio::buffer(req));
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "the OHLC Pack request must subscribe (ENC-1700)";

  // All four prices in ONE event-time bucket, then one tick in the next
  // bucket to close it. Only that one bucket closes, so the Pack completes
  // exactly once.
  const std::int64_t bucket = kGridT0Ms;
  std::int64_t off = 10;
  for (double px : {5.0, 9.0, 2.0, 7.0}) sendTick(*srv.dispatcher, "OHLC", px, bucket + (off += 10));
  sendTick(*srv.dispatcher, "OHLC", 99.0, bucket + kPeriodMs + 10);

  const std::string payload = readUntilType(stream, "update", std::chrono::seconds(3));
  ASSERT_FALSE(payload.empty()) << "no 'update' frame carried the bar";

  rapidjson::Document upd;
  upd.Parse(payload.c_str());
  ASSERT_FALSE(upd.HasParseError()) << payload;

  ASSERT_TRUE(upd.HasMember("bucketStartMs") && upd["bucketStartMs"].IsInt64())
      << "the bar must carry its bucket epoch as an exact integer: " << payload;
  EXPECT_EQ(upd["bucketStartMs"].GetInt64(), bucket)
      << "the bar must be stamped with the bucket its prices landed in: " << payload;

  ASSERT_TRUE(upd.HasMember("value") && upd["value"].IsObject())
      << "the bar must arrive as a JSON object: " << payload;
  const auto& v = upd["value"];
  ASSERT_EQ(v.MemberCount(), 4u) << payload;
  const char*  names[]  = {"o", "h", "l", "c"};
  const double values[] = {5.0, 9.0, 2.0, 7.0};
  auto m = v.MemberBegin();
  for (int i = 0; i < 4; ++i, ++m) {
    EXPECT_STREQ(m->name.GetString(), names[i]) << "field order: " << payload;
    ASSERT_TRUE(m->value.IsNumber()) << payload;
    EXPECT_DOUBLE_EQ(m->value.GetDouble(), values[i]) << names[i] << ": " << payload;
  }
  ASSERT_TRUE(upd.HasMember("requestId") && upd["requestId"].IsString()) << payload;
  EXPECT_STREQ(upd["requestId"].GetString(), "bars");
  EXPECT_STREQ(upd["streamKey"].GetString(), "OHLC");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1720 / SPEC specs/2026-11-30-manifest-view-plan D13 — the emit policy
// over a real socket. Same OHLC request as above plus `"emit":"onBucketClose"`,
// driven across TWO buckets. Under the default onUpdate the second bucket put
// four `update` frames on the wire, three of them torn (ENC-1700; one frame
// since ENC-1988); under
// onBucketClose the client must receive exactly one frame per bucket, each the
// true bar stamped with its own bucket, and nothing more.
TEST(ClientSessionTest, OnBucketCloseOhlcPutsExactlyOneBarPerBucketOnTheWire) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  constexpr std::int64_t kPeriodMs = 200;

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  const std::string req =
    R"({"type":"subscribe","requests":[{"id":"bars","emit":"onBucketClose","streamKey":"OHLC2","field":"px",)"
    R"("node":{"type":"Let","bindings":{"w":{"type":"TumblingWindow","periodMs":200}},)"
    R"("body":{"type":"Pack","fields":{)"
    R"("o":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"first"}]},)"
    R"("h":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"max"}]},)"
    R"("l":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"min"}]},)"
    R"("c":{"type":"Chain","stages":[{"type":"Ref","name":"w"},{"type":"VectorReducer","fn":"last"}]}}}}}]})";
  stream.write(asio::buffer(req));
  ASSERT_FALSE(readUntilType(stream, "subscribed", std::chrono::seconds(2)).empty())
      << "the onBucketClose OHLC request must subscribe";

  // Two bursts in consecutive event-time buckets, then one tick to close B.
  const std::int64_t bucketA = kGridT0Ms;
  const std::int64_t bucketB = bucketA + kPeriodMs;
  std::int64_t off = 10;
  for (double px : {5.0, 9.0, 2.0, 7.0}) sendTick(*srv.dispatcher, "OHLC2", px, bucketA + (off += 10));
  off = 10;
  for (double px : {10.0, 12.0, 8.0, 11.0}) sendTick(*srv.dispatcher, "OHLC2", px, bucketB + (off += 10));
  sendTick(*srv.dispatcher, "OHLC2", 99.0, bucketB + kPeriodMs + 10);

  // Read every update until bucket B's bar is in, then one more bounded read
  // that must come back empty: nothing further was driven, so any extra frame
  // is a second record for a bucket.
  std::vector<std::string> updates;
  for (;;) {
    std::string f = readUntilType(stream, "update", std::chrono::seconds(3));
    ASSERT_FALSE(f.empty()) << "bucket B's bar never arrived; got " << updates.size();
    updates.push_back(f);
    rapidjson::Document d;
    d.Parse(f.c_str());
    if (d.IsObject() && d.HasMember("bucketStartMs") && d["bucketStartMs"].IsInt64() &&
        d["bucketStartMs"].GetInt64() == bucketB)
      break;
    ASSERT_LT(updates.size(), 8u) << "runaway updates";
  }
  const std::string extra = readFrameBounded(stream, std::chrono::milliseconds(2 * kPeriodMs));
  EXPECT_TRUE(extra.empty()) << "a further frame after bar B: " << extra;

  ASSERT_EQ(updates.size(), 2u) << "expected exactly one update per bucket";
  struct Bar { std::int64_t bucket; double o, h, l, c; };
  const Bar expected[] = {{bucketA, 5, 9, 2, 7}, {bucketB, 10, 12, 8, 11}};
  for (std::size_t i = 0; i < 2; ++i) {
    rapidjson::Document upd;
    upd.Parse(updates[i].c_str());
    ASSERT_FALSE(upd.HasParseError()) << updates[i];
    EXPECT_EQ(upd["bucketStartMs"].GetInt64(), expected[i].bucket) << updates[i];
    ASSERT_TRUE(upd.HasMember("value") && upd["value"].IsObject()) << updates[i];
    const auto& v = upd["value"];
    EXPECT_DOUBLE_EQ(v["o"].GetDouble(), expected[i].o) << updates[i];
    EXPECT_DOUBLE_EQ(v["h"].GetDouble(), expected[i].h) << updates[i];
    EXPECT_DOUBLE_EQ(v["l"].GetDouble(), expected[i].l) << updates[i];
    EXPECT_DOUBLE_EQ(v["c"].GetDouble(), expected[i].c) << updates[i];
    EXPECT_STREQ(upd["requestId"].GetString(), "bars");
    // ENC-1762 / chart-fill SPEC D-h: every output carries a watermark, an
    // exact integer of event-time ns — here the bar's last tick (bucket + 50
    // ms), since nothing later went out on this stream first.
    ASSERT_TRUE(upd.HasMember("watermarkNs") && upd["watermarkNs"].IsInt64())
        << "the bar must carry its watermark as an exact integer: " << updates[i];
    EXPECT_EQ(upd["watermarkNs"].GetInt64(), (expected[i].bucket + 50) * kMsNs)
        << updates[i];
  }

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ENC-1720: an invalid emit policy rejects that request over the wire, naming
// the field and attributed to the request; the session stays usable.
TEST(ClientSessionTest, SubscribeRejectsInvalidEmitPolicyNamingTheField) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  for (const char* bad : {R"("emit":"sometimes")", R"("emit":7)",
                          R"("emit":"onBucketClose")"}) {   // last: no Pack
    const std::string req =
      R"({"type":"subscribe","requests":[{"id":"bad","streamKey":"EMT","field":"px",)"
      + std::string(bad) + R"(}]})";
    stream.write(asio::buffer(req));
    auto frame = readFrameBounded(stream, std::chrono::seconds(2));
    ASSERT_FALSE(frame.empty()) << "no frame for " << bad;
    auto err = expectErrorFrame(frame);
    EXPECT_NE(err.message.find("'emit'"), std::string::npos)
        << bad << " -> " << err.message;
    EXPECT_TRUE(err.hasRequestId) << bad;
    EXPECT_EQ(err.requestId, "bad");
  }

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"good","emit":"onUpdate","streamKey":"EMT","field":"px"}]})")));
  EXPECT_EQ(readUntilType(stream, "subscribed", std::chrono::seconds(2)),
            R"({"type":"subscribed","requestId":"good"})")
      << "onUpdate is accepted and the ack is unchanged";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ---------------------------------------------------------------------------
// ENC-1396: a rejection must name the request it belongs to.
//
// Before this, `sendError` wrote exactly three keys — type/where/message — while
// every other frame the session writes (`update`, `subscribed`, `canceled`)
// carried the request identity through `writeRequestKeyJSON`. A `subscribe` of N
// requests where one fails to build produced one frame naming neither the failed
// request nor the survivors, so a client had to re-derive which by noticing whose
// `subscribed` ack never arrived.
//
// The batch below is the case that matters: two requests, one good and one that
// throws out of `buildForRequest` (a fan-in placed as a pipeline stage under a
// `node`, the ENC-1336 refusal; this used ENC-1293's Record-terminal reject
// until ENC-1700 removed it). The error frame must
// name key 7, and the surviving request must still be acked — a fix that refused
// the whole batch would pass a weaker assertion.
// ---------------------------------------------------------------------------
TEST(ClientSessionTest, BuildErrorInABatchNamesTheFailingRequest) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // key 6 is well-formed; key 7's misplaced fan-in throws in buildForRequest.
  std::string req =
    R"({"type":"subscribe","requests":[)"
    R"({"key":6,"streamKey":"AAPL","field":"lastPrice"},)"
    R"({"key":7,"streamKey":"AAPL","field":"lastPrice",)"
    R"("node":{"type":"Worker","fn":"last"},)"
    R"("pipeline":[{"type":"Aggregate","arity":2,"inputs":[)"
    R"({"type":"Listener","streamKey":"AAPL","field":"ask"},)"
    R"({"type":"Listener","streamKey":"AAPL","field":"bid"}]}]}]})";
  stream.write(asio::buffer(req));

  // Collect both the error and the ack, in whichever order they arrive.
  ErrorFrame err;
  bool sawError = false, sawAckFor6 = false;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while ((!sawError || !sawAckFor6) && std::chrono::steady_clock::now() < deadline) {
    auto frame = readFrameBounded(stream, std::chrono::milliseconds(600));
    if (frame.empty()) continue;
    rapidjson::Document d;
    d.Parse(frame.c_str());
    ASSERT_FALSE(d.HasParseError()) << "frame is not JSON: " << frame;
    ASSERT_TRUE(d.HasMember("type") && d["type"].IsString()) << frame;
    const std::string type = d["type"].GetString();
    if (type == "error") {
      err = expectErrorFrame(frame);
      sawError = true;
    } else if (type == "subscribed" && d.HasMember("key") && d["key"].IsInt()
               && d["key"].GetInt() == 6) {
      sawAckFor6 = true;
    }
  }

  ASSERT_TRUE(sawError) << "expected an error frame for the misplaced fan-in request";
  EXPECT_EQ(err.where, "build")
      << "the reject is thrown from buildForRequest and caught by the 'build' "
         "catch; got where=" << err.where;

  // The point of the ticket.
  EXPECT_TRUE(err.hasKey)
      << "the error frame carries no request key, so the rejection cannot be "
         "attributed to a subscription (ENC-1396); frame said where=" << err.where
      << " message=" << err.message;
  EXPECT_EQ(err.key, 7)
      << "the error must name the request that FAILED (7), not the one that "
         "succeeded (6); got key=" << err.key;
  EXPECT_FALSE(err.hasRequestId)
      << "an int-keyed subscription renders `key`, never `requestId`";

  // And the batch is not refused wholesale: request 6 still subscribes.
  EXPECT_TRUE(sawAckFor6)
      << "the well-formed request in the same batch must still be acked — "
         "otherwise this test would also pass if the whole batch were refused";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// The string-keyed half: the same rejection on an `id`-carrying request must
// render `requestId`, not `key`. Without this the fix could hardcode `key` and
// still pass the test above, leaving embassy — which reads `requestId` — exactly
// as blind as before (ENC-1387 wired its onError to this frame shape).
TEST(ClientSessionTest, BuildErrorOnStringIdRequestNamesRequestId) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // A misplaced fan-in (ENC-1336) is the build error; this used ENC-1293's
  // Record-terminal reject until ENC-1700 removed it.
  std::string req =
    R"({"type":"subscribe","requests":[)"
    R"({"id":"r-AAPL-packed","streamKey":"AAPL","field":"lastPrice",)"
    R"("node":{"type":"Worker","fn":"last"},)"
    R"("pipeline":[{"type":"Aggregate","arity":2,"inputs":[)"
    R"({"type":"Listener","streamKey":"AAPL","field":"ask"},)"
    R"({"type":"Listener","streamKey":"AAPL","field":"bid"}]}]}]})";
  stream.write(asio::buffer(req));

  auto frame = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(frame.empty()) << "expected an error frame; got nothing";
  auto err = expectErrorFrame(frame);
  EXPECT_EQ(err.where, "build") << "got where=" << err.where;
  EXPECT_TRUE(err.hasRequestId)
      << "a string-keyed subscription must render `requestId` on the error frame "
         "(ENC-1396); message=" << err.message;
  EXPECT_EQ(err.requestId, "r-AAPL-packed");
  EXPECT_FALSE(err.hasKey)
      << "a string-keyed subscription renders `requestId`, never `key`";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// The negative half of the contract: a CONNECTION-level failure has no request
// to name and must keep the original three-key shape. Without this row the fix
// could attach a key unconditionally (defaulting to 0 / ""), which would be
// worse than the defect — a client would attribute a parse failure to request 0.
TEST(ClientSessionTest, ConnectionLevelErrorsCarryNoRequestKey) {
  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  // (a) not JSON at all -> where="parse"
  stream.write(asio::buffer(std::string("{not json")));
  auto f1 = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(f1.empty());
  auto e1 = expectErrorFrame(f1);
  EXPECT_EQ(e1.where, "parse");
  EXPECT_FALSE(e1.hasKey)      << "a parse failure has no request to attribute to";
  EXPECT_FALSE(e1.hasRequestId) << "a parse failure has no request to attribute to";

  // (b) a per-request reject that fires BEFORE a key is parsed. The ticket's
  // enumeration put these in the "key available" group; they are not — the key
  // is precisely what is missing, so they stay keyless.
  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"streamKey":"AAPL","field":"lastPrice"}]})")));
  auto f2 = readFrameBounded(stream, std::chrono::seconds(2));
  ASSERT_FALSE(f2.empty());
  auto e2 = expectErrorFrame(f2);
  EXPECT_EQ(e2.where, "subscribe");
  EXPECT_NE(e2.message.find("missing valid"), std::string::npos)
      << "expected the no-valid-key reject; got: " << e2.message;
  EXPECT_FALSE(e2.hasKey)
      << "this reject fires because there IS no valid key — it cannot name one";
  EXPECT_FALSE(e2.hasRequestId)
      << "this reject fires because there IS no valid key — it cannot name one";

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// ---------------------------------------------------------------------------
// ENC-1715 / SPEC specs/2026-11-30-manifest-view-plan D9, D11: a request may
// carry optional opaque `name` (logical stream name) and `kind` (data type)
// labels. krn validates them, interprets neither, and echoes both in the
// `subscribed` ack so a consumer can recover them from krn itself.
// ---------------------------------------------------------------------------

TEST(ClientSessionTest, SubscribeWithNameAndKindEchoesBothInAck) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"r-bars","streamKey":"LBL","field":"px",)"
    R"("name":"bars","kind":"ohlc-bars"}]})")));

  std::string ackPayload = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  ASSERT_FALSE(ackPayload.empty()) << "no 'subscribed' ack received";

  rapidjson::Document ack; ack.Parse(ackPayload.c_str());
  ASSERT_FALSE(ack.HasParseError()) << ackPayload;
  ASSERT_TRUE(ack.HasMember("requestId") && ack["requestId"].IsString()) << ackPayload;
  EXPECT_STREQ(ack["requestId"].GetString(), "r-bars");
  ASSERT_TRUE(ack.HasMember("name") && ack["name"].IsString()) << ackPayload;
  EXPECT_STREQ(ack["name"].GetString(), "bars");
  ASSERT_TRUE(ack.HasMember("kind") && ack["kind"].IsString()) << ackPayload;
  EXPECT_STREQ(ack["kind"].GetString(), "ohlc-bars");

  // The labels are opaque: the subscription works exactly like an unlabelled
  // one, and the value frame's shape is unchanged (no labels on updates).
  auto ev = std::make_shared<rapidjson::Document>();
  ev->SetObject();
  ev->AddMember("px", 3.25, ev->GetAllocator());
  krn::Event tick;
  tick.type = "tick";
  tick.symbol = "LBL";
  tick.payload = std::move(ev);
  srv.dispatcher->onTick(tick);

  std::string updatePayload = readUntilType(stream, "update", std::chrono::seconds(2));
  ASSERT_FALSE(updatePayload.empty()) << "no 'update' frame received";
  rapidjson::Document upd; upd.Parse(updatePayload.c_str());
  EXPECT_FALSE(upd.HasMember("name")) << updatePayload;
  EXPECT_FALSE(upd.HasMember("kind")) << updatePayload;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// An int-keyed request carries the labels too; either label may appear alone.
TEST(ClientSessionTest, SubscribeWithNameOnlyOnIntKeyEchoesName) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"key":11,"streamKey":"LBL2","field":"px","name":"bars"}]})")));

  std::string ackPayload = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  ASSERT_FALSE(ackPayload.empty()) << "no 'subscribed' ack received";
  rapidjson::Document ack; ack.Parse(ackPayload.c_str());
  ASSERT_TRUE(ack.HasMember("key") && ack["key"].IsInt()) << ackPayload;
  EXPECT_EQ(ack["key"].GetInt(), 11);
  ASSERT_TRUE(ack.HasMember("name") && ack["name"].IsString()) << ackPayload;
  EXPECT_STREQ(ack["name"].GetString(), "bars");
  EXPECT_FALSE(ack.HasMember("kind")) << ackPayload;

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// A request without labels gets the exact ack it got before ENC-1715.
TEST(ClientSessionTest, SubscribeWithoutLabelsAckIsUnchanged) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"r-plain","streamKey":"LBL3","field":"px"}]})")));
  std::string a1 = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  EXPECT_EQ(a1, R"({"type":"subscribed","requestId":"r-plain"})");

  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"key":12,"streamKey":"LBL3","field":"px"}]})")));
  std::string a2 = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  EXPECT_EQ(a2, R"({"type":"subscribed","key":12})");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

// A malformed label rejects that request (attributed to it, naming the
// field) and subscribes nothing; the next request in the batch still runs.
TEST(ClientSessionTest, SubscribeRejectsBadLabelsNamingTheField) {
  krn::registerBuiltinFunctions();
  krn::registerBuiltinNodeTypes();

  struct Case { std::string labels; const char* field; };
  const std::string overLong(4097, 'x');
  const std::vector<Case> cases = {
    {R"("name":42)", "name"},
    {R"("name":null)", "name"},
    {R"("name":"")", "name"},
    {R"("name":")" + overLong + R"(")", "name"},
    {R"("kind":{"a":1})", "kind"},
    {R"("kind":")" + overLong + R"(")", "kind"},
  };

  ServerHarness srv;
  asio::io_context clientIoc;
  auto stream = connect(clientIoc, srv.port());

  for (const auto& c : cases) {
    const std::string req =
      R"({"type":"subscribe","requests":[{"id":"bad","streamKey":"LBL4","field":"px",)"
      + c.labels + R"(}]})";
    stream.write(asio::buffer(req));
    auto frame = readFrameBounded(stream, std::chrono::seconds(2));
    ASSERT_FALSE(frame.empty()) << "no frame for " << c.labels;
    auto err = expectErrorFrame(frame);
    EXPECT_EQ(err.where, "subscribe") << c.labels;
    EXPECT_NE(err.message.find(std::string("'") + c.field + "'"), std::string::npos)
        << "message must name '" << c.field << "': " << err.message;
    EXPECT_TRUE(err.hasRequestId) << "the rejection belongs to the request";
    EXPECT_EQ(err.requestId, "bad");
  }

  // Still a usable session, and nothing was subscribed under "bad": a valid
  // request now acks normally.
  stream.write(asio::buffer(std::string(
    R"({"type":"subscribe","requests":[{"id":"good","streamKey":"LBL4","field":"px","kind":"k"}]})")));
  std::string ack = readUntilType(stream, "subscribed", std::chrono::seconds(2));
  EXPECT_EQ(ack, R"({"type":"subscribed","requestId":"good","kind":"k"})");

  beast::error_code ec;
  stream.close(ws::close_code::normal, ec);
}

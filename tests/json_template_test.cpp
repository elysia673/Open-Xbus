#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/queue.hpp>
#include <cJSON.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>

using namespace xiya::json;
using namespace xiya::bus;
using Node = JsonTemplate::Node;

extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();

#define CHECK(expr) do { if (!(expr)) { \
    std::fprintf(stderr, "line %d: %s\n", __LINE__, #expr); std::abort(); \
} } while (0)

template<class E = std::invalid_argument, class F>
void rejects(F f) {
    try { f(); } catch (const E&) { return; }
    CHECK(false);
}

static void encoding() {
    const auto plan = JsonTemplate::compile({
        {"id", Field::String}, {"data", {{"seq", Field::UInt}, {"temp", Field::Int}}},
        {"\"key", Node::array({Field::Bool, nullptr, "常量\n", 42, false, Node{}})}
    });
    CHECK(plan.field_count() == 4);
    JsonBody body(256);
    const auto text = std::string("中文😊\t\"\\\n\b\f\r\1");
    plan.build_into(body, text, UINT64_MAX, INT64_MIN, true);
    CHECK(body.view() == R"({"id":"中文😊\t\"\\\n\b\f\r\u0001","data":{"seq":18446744073709551615,"temp":-9223372036854775808},"\"key":[true,null,"常量\n",42,false,{}]})");
    auto* root = cJSON_ParseWithOpts(body.c_str(), nullptr, 1);
    CHECK(root && text == cJSON_GetObjectItem(root, "id")->valuestring);
    cJSON_Delete(root);
    const auto scalar = JsonTemplate::compile(Field::String);
    scalar.build_into(body, std::string_view("a\0b", 3));
    CHECK(body.view() == R"("a\u0000b")");
    scalar.build_into(body, body.view());
    CHECK(body.view() == R"("\"a\\u0000b\"")");
    JsonBody other(std::move(body));
    CHECK(!body.size() && other.size());
    rejects([&]{ plan.build_into(other, "bad"); });
    CHECK(!other.size());
    rejects([&]{ plan.build("bad", -1, -2, true); });
    rejects([&]{ plan.build("bad", 1u, -2, 1); });
    rejects([&]{ scalar.build(static_cast<const char*>(nullptr)); });
    rejects([&]{ JsonTemplate::compile({{"k", 1}, {"k", 2}}); });
    rejects([&]{ JsonTemplate::compile({{"\xc0\x80", 1}}); });
    rejects([&]{ JsonTemplate::compile(static_cast<Field>(99)); });
    for (auto invalid : {"\x80", "\xc0\xaf", "\xed\xa0\x80", "\xf0\x90", "\xf4\x90\x80\x80", "\xe0\x80\x89"})
        rejects([&]{ scalar.build(invalid); });
    // Every alignment of a word-sized ASCII run, including the final short tail.
    for (unsigned i = 0; i < 24; ++i) {
        for (unsigned c = 0; c < 256; ++c) {
            std::string s(24, 'A');
            s[i] = static_cast<char>(c);
            if (c >= 128) { rejects([&]{ scalar.build(s); }); continue; }
            auto encoded = scalar.build(s);
            if (!c) { CHECK(encoded.view().find("\\u0000") != std::string_view::npos); continue; }
            auto* item = cJSON_CreateString(s.c_str());
            char* expected = cJSON_PrintUnformatted(item);
            CHECK(encoded.view() == expected);
            cJSON_free(expected);
            cJSON_Delete(item);
        }
    }
    const auto small = JsonTemplate::compile({{"v", Field::String}}, 10);
    CHECK(small.build("\n").size() == 10);
    rejects<std::length_error>([&]{ small.build_into(body, "\n\n"); });
    CHECK(!body.size());
    rejects<std::length_error>([]{ JsonTemplate::compile({{"v", Field::String}}, 7); });
    Node nested = 1;
    for (unsigned i = 0; i < 32; ++i) nested = Node::array({nested});
    CHECK(JsonTemplate::compile(nested).build().size() == 65);
    rejects<std::length_error>([&]{ JsonTemplate::compile(Node::array({nested})); });
}

static void concurrency() {
    const auto plan = JsonTemplate::compile({{"n", Field::Int}, {"s", Field::String}}, 64);
    rejects([&]{ JsonQueue invalid(plan, 0); });
    JsonQueue q(plan, 1);
    CHECK(q.try_push(1, "first"));
    CHECK(!q.try_push(2, "full"));
    rejects([&]{ q.try_consume([](const JsonBody&){ throw std::invalid_argument("retry"); }); });
    CHECK(q.try_consume([](const JsonBody& b){ CHECK(b.view() == R"({"n":1,"s":"first"})"); }));
    rejects<std::length_error>([&]{ q.try_push(0, std::string(100, 'x')); });
    CHECK(!q.try_consume([](const JsonBody&){ CHECK(false); }));
    JsonQueue queue(plan, 7);
    std::thread producer([&] {
        for (int n = 0; n < 50000; ++n)
            while (!queue.try_push(n, "q")) std::this_thread::yield();
    });
    std::thread parallel([&] {
        JsonBody buf(64);
        for (int n = 0; n < 50000; ++n) {
            plan.build_into(buf, n, "other");
            CHECK(buf.view() == "{\"n\":" + std::to_string(n) + ",\"s\":\"other\"}");
        }
    });
    for (int n = 0; n < 50000; ++n) {
        while (!queue.try_consume([&](const JsonBody& b) {
            CHECK(b.view() == "{\"n\":" + std::to_string(n) + ",\"s\":\"q\"}");
        })) std::this_thread::yield();
    }
    producer.join();
    parallel.join();
}

static void rpc() {
    auto* broker = xbus_broker_create();
    CHECK(broker);
    lifecycle_prepare(broker);
    std::thread loop([&]{ xbus_broker_serve(broker); });
    const auto plan = JsonTemplate::compile({{"msg", Field::String}}, 160000);
    const auto normal = plan.build("ping");
    const std::string big(100000, 'x');
    const auto large = plan.build(big);
    std::atomic<int> calls{0}, notices{0};
    Module module("typed", Module::Options{});
    module.on_native("execute", [&](Request& r) -> int {
        if (r.notification()) {
            CHECK(normal.view() == r.body());
            CHECK(r.reply(normal) == XBUS_ERR_INVALID_STATE);
            ++notices;
            return 0;
        }
        ++calls;
        if (large.view() == r.body()) return r.reply(plan.build(big));
        CHECK(normal.view() == r.body() && std::string(r.operation_id()) == "id-1");
        CHECK(r.reply(normal) == XBUS_OK);
        CHECK(r.reply(normal) == XBUS_ERR_INVALID_STATE);
        return 0;
    }).on_native("read", [&](Request& r) {
        const auto reply = r.defer();
        CHECK(reply.send(normal, XBUS_ERR_PERM) == XBUS_OK);
        CHECK(reply.send(normal) == XBUS_ERR_INVALID_STATE);
        return 0;
    });
    module.start();
    Client client({"pair", "test"});
    JsonQueue outbox(JsonTemplate::compile({{"msg", Field::String}}, 128), 2);
    CHECK(outbox.try_push("ping"));
    CHECK(outbox.try_consume([&](const JsonBody& b) {
        CHECK(client.notify("typed", "execute", b).ok());
    }));
    for (int i = 0; i < 2; ++i) {
        const auto result = client.call("typed", "execute", normal, 5000, "id-1");
        CHECK(result.ok() && result.body() == normal.view());
    }
    CHECK(calls == 1 && notices == 1);
    CHECK(client.call("typed", "execute", plan.build("changed"), 5000, "id-1").code()
          == XBUS_ERR_OPERATION_CONFLICT);
    const auto result = client.call("typed", "execute", large);
    CHECK(result.ok() && result.body() == large.view() && calls == 2);
    const auto denied = client.call("typed", "read", normal);
    CHECK(denied.code() == XBUS_ERR_PERM && denied.body() == normal.view());
    CHECK(client.call("typed", "read", "{").code() == XBUS_ERR_INVALID_ARG);
    xbus_message mutable_msg{};
    CHECK(xbus_message_notify(&mutable_msg, "typed", "execute", normal.c_str()) == XBUS_OK);
    mutable_msg.body[1] = '!'; // 用户可改写的 C 消息必须在编码前重新验证。
    CHECK(xbus_channel_write(client.raw(), &mutable_msg) == XBUS_ERR_INVALID_ARG);
    xbus_message_free(&mutable_msg);
    CHECK(client.call("typed", "read", JsonBody(32)).code() == XBUS_ERR_INVALID_ARG);
    CHECK(client.call("typed", "read", normal, 5000, "bad id").code() == XBUS_ERR_INVALID_ARG);
    CHECK(client.notify("", "read", normal).code() == XBUS_ERR_INVALID_ARG);
    client.close();
    CHECK(client.notify("typed", "execute", normal).code() == XBUS_ERR_CLOSED);
    module.stop();
    xbus_broker_stop(broker);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(broker);
}

int main() {
    encoding();
    concurrency();
    rpc();
}

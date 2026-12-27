#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/template.hpp>
#ifdef XBUS_ENABLE_TRACE
#include <xiya/bus/bus_trace.h>
#endif

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <thread>
#include <vector>

using namespace xiya::bus;
using namespace xiya::json;
using namespace std::chrono_literals;
extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();
extern "C" long long xb_now_ms();
extern "C" void xb_hot_maintain(xbus_broker*, long long);
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)

static xbus_hot_stats stats(xbus_broker* b) {
    xbus_hot_stats s{};
    CHECK(xbus_broker_hot_stats(b, &s) == XBUS_OK);
    return s;
}

template<class Predicate>
static void eventually(Predicate pred) {
    auto end = std::chrono::steady_clock::now() + 4s;
    while (!pred()) {
        CHECK(std::chrono::steady_clock::now() < end);
        std::this_thread::sleep_for(1ms);
    }
}

int main(int argc, char**) {
    auto* b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, argc > 1 ? 4 : 1) == XBUS_OK);
    lifecycle_prepare(b);
    std::thread loop([&]{ xbus_broker_serve(b); });
    const auto plan = JsonTemplate::compile({{"n", Field::Int}, {"text", Field::String}}, 32000);
    const auto copied = plan;
    Client client({"pair", "caller"});
    std::atomic<int> executions{0}, active{0};
    std::promise<DeferredReply> late, closing;
    std::promise<void> entered, resume;
    Module::Options opts;
    opts.ready_gate = true;
    Module target("sensor", opts);
    target.on("read", [&](Request& r) {
        CHECK(++active == 1);
        ++executions;
        const std::string body = r.body();
        CHECK(!std::string(r.source()).empty() && std::string(r.raw()->dst) == "sensor");
        if (body == R"({"n":-1,"text":"late"})") late.set_value(r.defer());
        if (body == R"({"n":-2,"text":"close"})") closing.set_value(r.defer());
        if (body == R"({"n":-3,"text":"busy"})") {
            entered.set_value();
            resume.get_future().wait();
            CHECK(body == r.body()); // 超时也不能在 handler 返回前回收或重写正文。
        }
        --active;
        return Result::success(body);
    }).on_native("write", [&](Request& r) {
        const std::string body = r.body();
        auto rc = r.reply(plan.build(7, "reply"), XBUS_ERR_PERM);
        if (body == plan.build(0, "").view()) {
            // 提前回复后仍在使用正文。让下一次同步投递与当前 handler 确定重叠，
            // 验证第二槽已分配、前一槽没有被覆写。
            eventually([&]{ return stats(b).pending != 0; });
            CHECK(body == r.body());
        }
        return rc;
    }).start();
    auto sample = [&](int n, const std::string& text = "传感器") {
        auto body = copied.build(n, text);
        auto result = client.call("sensor", "read", body);
        CHECK(result.ok() && result.body() == body.view());
    };
    CHECK(stats(b).modules && !stats(b).ready);
    CHECK(client.call("sensor", "read", plan.build(0, "")).code() == XBUS_ERR_NOT_READY);
    target.ready();
    eventually([&]{ return stats(b).ready != 0; });
    for (int i = 0; i < 3; ++i) sample(i);
    CHECK(stats(b).routes && !stats(b).bytes && stats(b).hits == 3);
    for (int i = 3; i < 50; ++i) sample(i);
    auto s = stats(b);
    CHECK(s.hits == 50 && s.promotions == 1 && !s.bytes && s.routes && !s.pending);
    sample(51, std::string(3000, 'x'));
    CHECK(stats(b).hits == s.hits + 1 && !stats(b).bytes);
    sample(52, std::string(20000, 'y'));
    CHECK(stats(b).hits == s.hits + 2 && !stats(b).bytes);
    CHECK(xbus_broker_set_hot_enabled(b, 0) == XBUS_OK);
    sample(53);
    CHECK(xbus_broker_set_hot_enabled(b, 1) == XBUS_OK);
    CHECK(stats(b).hits == s.hits + 2);
    const int before = executions;
    for (int i = 0; i < 2; ++i)
        CHECK(client.call("sensor", "read", plan.build(1, "dedup"), 1000, "same").ok());
    CHECK(executions == before + 1 && stats(b).hits == s.hits + 2);
    for (int i = 0; i < 10; ++i) {
        auto rep = client.call("sensor", "write", plan.build(i, ""));
        CHECK(rep.code() == XBUS_ERR_PERM && rep.body() == plan.build(7, "reply").view());
    }
    CHECK(stats(b).promotions == 2);
#ifdef XBUS_ENABLE_TRACE
    const char* names[] = {"sensor"};
    xbus_trace_options opt{names, 1, 64};
    xbus_trace* trace = nullptr;
    CHECK(xbus_trace_subscribe(b, &opt, &trace) == XBUS_OK);
    s = stats(b);
    sample(100);
    CHECK(stats(b).hits == s.hits + 1);
    xbus_trace_event event{};
    CHECK(xbus_trace_next(trace, &event) == 1 && event.kind == XBUS_REQUEST);
    auto route = event.route_id;
    CHECK(route && event.body_size && std::string(event.body) == plan.build(100, "传感器").view());
    CHECK(xbus_trace_next(trace, &event) == 1 && event.kind == XBUS_REPLY && event.route_id == route);
    for (int i = 0; i < XBUS_TRACE_CAPACITY; ++i) sample(i);
    CHECK(xbus_trace_dropped(trace) > 0 && stats(b).hits == s.hits + 1 + XBUS_TRACE_CAPACITY);
    // 本地环已跨过末槽，核对回绕后的请求和回包都保留了名称。
    for (int i = 0; i < XBUS_TRACE_CAPACITY; ++i) {
        CHECK(xbus_trace_next(trace, &event) == 1);
        CHECK(std::string(event.caller) == "caller" && std::string(event.op) == "read");
        CHECK(std::string(event.module) == "sensor");
        CHECK(event.kind == (i % 2 ? XBUS_REPLY : XBUS_REQUEST));
    }
    CHECK(!xbus_trace_next(trace, &event));
    xbus_trace_stop(trace);
    xbus_trace_destroy(trace);
#endif
    // 值不同也用同一模板；结构相近但单独编译的模板分别缓存。
    for (int i = 0; i < 8; ++i) {
        const auto other = JsonTemplate::compile({{"v", Field::Int}});
        CHECK(client.call("sensor", "read", other.build(i)).ok());
    }
    CHECK(stats(b).promotions == 10);
    for (int i = 0; i < 5; ++i) {
        const auto other = JsonTemplate::compile({{"v", Field::Int}});
        for (int j = 0; j < 6; ++j) CHECK(client.call("sensor", "read", other.build(j)).ok());
    }
    s = stats(b);
    CHECK(__builtin_popcountll(s.routes) == 15 && !s.evictions && !s.bytes);
    for (int i = 0; i < 6; ++i) sample(i);
    CHECK(client.call("sensor", "read", plan.build(-1, "late"), 80).code() == XBUS_ERR_TIMEOUT);
    auto old = late.get_future().get();
    sample(60);
    sample(61);
    CHECK(old.send(plan.build(-1, "late")) == XBUS_ERR_CLOSED);
    CHECK(!stats(b).pending && stats(b).timeouts == 1);
    auto slow = std::async(std::launch::async, [&] {
        return client.call("sensor", "read", plan.build(-3, "busy"), 100);
    });
    CHECK(entered.get_future().wait_for(1s) == std::future_status::ready);
    CHECK(slow.get().code() == XBUS_ERR_TIMEOUT);
    resume.set_value();
    sample(62);
    CHECK(stats(b).timeouts == 2);
    // 多个上游可以同名，但不同连接不能复用彼此的在途槽。
    std::vector<std::thread> producers;
    auto initial = stats(b);
    for (int i = 0; i < 4; ++i) producers.emplace_back([&, i] {
        Client c({"pair", "same-client"});
        for (int j = 0; j < 300; ++j) {
            auto body = plan.build(i * 1000 + j, "concurrent");
            auto rep = c.call("sensor", "read", body);
            CHECK(rep.ok() && rep.body() == body.view());
        }
    });
    for (auto& t : producers) t.join();
    CHECK(stats(b).hits > initial.hits + 1100);
    CHECK(stats(b).routes == initial.routes && !stats(b).pending);
    // 模块在自身 worker 内通过独立 Client 发起二跳请求。来源仍为这个客户端。
    {
        Client relay({"pair", "relay-client"});
        Module upstream("relay");
        upstream.on("execute", [&](Request& r) {
            return relay.call("sensor", "read", plan.build(8, r.body()));
        }).start();
        for (int i = 0; i < 16; ++i) {
            auto body = plan.build(i, "relay");
            auto result = client.call("relay", "execute", body);
            CHECK(result.ok() && result.body() == plan.build(8, body.view()).view());
        }
        xbus_hot_station a{}, z{};
        CHECK(xbus_broker_hot_station(b, "relay", &a) == XBUS_OK);
        CHECK(xbus_broker_hot_station(b, "sensor", &z) == XBUS_OK);
        CHECK(a.downstream == (UINT64_C(1) << z.slot));
        CHECK(z.upstream == (UINT64_C(1) << a.slot));
        CHECK(a.outgoing_routes && (z.incoming_routes & a.outgoing_routes) == a.outgoing_routes);
        upstream.stop();
        CHECK(xbus_broker_hot_station(b, "relay", &a) == XBUS_ERR_NO_TARGET);
        CHECK(xbus_broker_hot_station(b, "sensor", &z) == XBUS_OK && !z.upstream);
    }
    const char* read_ops[] = {"read"};
    CHECK(xbus_channel_register(target.raw(), XBUS_VERB_READ, read_ops, 1, 2000) == XBUS_OK);
    CHECK(!stats(b).routes);
    CHECK(client.call("sensor", "write", plan.build(0, "")).code() == XBUS_ERR_NOT_SUPPORTED);
    for (int i = 0; i < 8; ++i) sample(i);
    auto inflight = std::async(std::launch::async, [&] {
        return client.call("sensor", "read", plan.build(-2, "close"));
    });
    auto ticket = closing.get_future().get();
    CHECK(stats(b).pending);
    target.stop();
    CHECK(inflight.get().code() == XBUS_ERR_UNAVAILABLE);
    CHECK(ticket.send(plan.build(0, "")) == XBUS_ERR_CLOSED);
    s = stats(b);
    CHECK(!s.routes && !s.modules && !s.bytes && !s.pending);
    eventually([&]{ return client.call("sensor", "state").code() == XBUS_ERR_NO_TARGET; });
    Module next("sensor");
    next.on("read", [](Request&){ return Result::success(R"({"new":true})"); }).start();
    for (int i = 0; i < 8; ++i)
        CHECK(client.call("sensor", "read", plan.build(i, "")).body() == R"({"new":true})");
    CHECK(stats(b).hits > s.hits && stats(b).promotions == s.promotions + 1);
    client.close();
    CHECK(!stats(b).routes && !stats(b).bytes); // C++ 请求借用 Packet，不分配 C 同步缓冲。
    // 17 个客户端各尝试晋升 4 条边。第 65 条起只能替换空闲边。
    {
        std::vector<Client> callers;
        const std::string large(16000, 'x');
        const auto initial = stats(b);
        for (int i = 0; i < 17; ++i) {
            callers.push_back(Client({"pair", "capacity"}));
            for (int j = 0; j < 4; ++j) {
                auto tmpl = JsonTemplate::compile({{"text", Field::String}});
                auto body = tmpl.build(large);
                for (int k = 0; k < 4; ++k)
                    CHECK(callers.back().call("sensor", "read", body).body() == R"({"new":true})");
            }
        }
        s = stats(b);
        CHECK(s.routes == UINT64_MAX && !s.bytes);
        CHECK(s.evictions == initial.evictions + 4 && !s.pending);
        xb_hot_maintain(b, xb_now_ms() + 10001);
        CHECK(!stats(b).routes && !stats(b).bytes);
    }
    {
        Client regular({"pair", "ordinary"});
        auto prior = stats(b).hits;
        for (int i = 0; i < 8; ++i)
            CHECK(regular.call("sensor", "read", "{}").body() == R"({"new":true})");
        CHECK(stats(b).hits == prior + 8);
        CHECK(regular.call("sensor", "read", std::string("{}\0bad", 6)).code() == XBUS_ERR_INVALID_ARG);
    }
    next.stop();
    xbus_broker_stop(b);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(b);
}

#include <xiya/bus/async.hpp>
#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/template.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <string_view>
#include <thread>
#include <vector>

using namespace xiya::bus;
using namespace xiya::json;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)

template<class F> void expect(int code, F fn) {
    try { fn(); } catch (const error& e) { CHECK(e.code() == code); return; }
    CHECK(false);
}
template<class F> void until(F fn) {
    auto end = Clock::now() + 3s;
    while (!fn()) {
        CHECK(Clock::now() < end);
        std::this_thread::sleep_for(1ms);
    }
}
static xbus_hot_stats stats(xbus_broker* b) {
    xbus_hot_stats s{};
    CHECK(xbus_broker_hot_stats(b, &s) == XBUS_OK);
    return s;
}
static void burst(AsyncClient& c, const std::vector<AsyncCall>& batch, bool overflow) {
    auto a = c.submit_batch(batch);
    auto b = c.submit_batch(batch);
    // 两页可以使用相同的低六位，完整票号必须独立。
    if (overflow) {
        auto extra = c.submit("sensor", "read", "65");
        CHECK(extra != a.front() && (extra & 63) == (a.front() & 63));
        CHECK(c.collect(extra).body() == "65");
    }
    for (auto* bank : {&b, &a}) {
        auto replies = c.collect_batch(*bank);
        CHECK(replies.size() == bank->size());
        for (unsigned k = 0; k < replies.size(); ++k)
            CHECK(replies[k].ok() && replies[k].body() == batch[k].body);
    }
    CHECK(!c.pending());
}
static void ticket_reuse() {
    Client a({"pair", "ticket-a"}), b({"pair", "ticket-b"});
    std::vector<Ticket> pinned, other;
    // 两个客户端占用同一批物理下标。让第二页的一格跨过多个代际段，
    // 其他票一直持有，验证换段不影响旧页、同页或其他客户端。
    for (unsigned i = 0; i < 65; ++i) {
        pinned.push_back(a.group(-1));
        other.push_back(b.group(-1));
    }
    other.push_back(b.group(-1));
    const auto foreign = other.back();
    Ticket stale = 0;
    for (unsigned k = 0; k < 9000; ++k) {
        auto current = a.group(-1);
        CHECK((current & 63) == (foreign & 63) && current != foreign && current != stale);
        if (k == 1 || k == 4096 || k == 8192) {
            expect(XBUS_ERR_INVALID_STATE, [&]{ a.cancel(stale); });
            expect(XBUS_ERR_INVALID_STATE, [&]{ a.try_collect(foreign); });
            expect(XBUS_ERR_INVALID_STATE, [&]{ b.seal(current); });
            CHECK(!a.wait(current, 0));
        }
        a.seal(current);
        CHECK(a.collect(current, 0).ok());
        stale = current;
    }
    expect(XBUS_ERR_INVALID_STATE, [&]{ a.wait(stale, 0); });
    expect(XBUS_ERR_INVALID_STATE, [&]{ a.try_collect(UINT64_MAX); });
    expect(XBUS_ERR_INVALID_STATE, [&]{ a.progress(0); });
    CHECK(a.pending() == pinned.size() && !b.wait(foreign, 0));
    for (auto t : pinned) a.seal(t);
    std::swap(pinned[1], pinned.back());
    CHECK(a.wait_all(pinned, 0) && a.collect_batch(pinned, 0).size() == pinned.size());
    for (auto t : other) b.seal(t);
    CHECK(b.collect_batch(other, 0).size() == other.size());
    CHECK(!a.pending() && !b.pending());
}

static void completion_batches(xbus_broker* b) {
    std::promise<void> start, unblock, at_tail, callback, resumed;
    std::promise<DeferredReply> deferred;
    Module module("completion");
    module.on("read", [&](Request& r) {
        std::string body = r.body();
        if (body == "1") start.get_future().wait();
        if (body == "4") {
            at_tail.set_value();
            unblock.get_future().wait();
            CHECK(body == r.body());
            resumed.set_value();
        }
        if (body == "6") deferred.set_value(r.defer());
        return Result::success(body);
    }).start();
    Client client({"pair", "partial"});
    until([&]{ return __builtin_popcountll(stats(b).ready) >= 2; });
    CHECK(client.call("completion", "read", "0").ok());
    // 同一投递批次横跨两页。末条阻塞时，不调用客户端 API 也必须触发前一页回调。
    std::vector<Ticket> pinned;
    for (int i = 0; i < 62; ++i) pinned.push_back(client.group(-1));
    auto hits = stats(b).pipeline_hits;
    auto ids = client.submit_batch({{"completion", "read", "1"}, {"completion", "read", "2"},
                                    {"completion", "read", "3"}, {"completion", "read", "4"}});
    CHECK(stats(b).pipeline_hits == hits + 4);
    client.on_complete(ids[0], [&](Ticket id, const Result& r) {
        CHECK(id == ids[0] && r.ok() && r.body() == "1");
        callback.set_value();
    });
    start.set_value();
    CHECK(at_tail.get_future().wait_for(1s) == std::future_status::ready);
    CHECK(callback.get_future().wait_for(1s) == std::future_status::ready);
    CHECK(client.wait_all({ids[0], ids[1], ids[2]}, 0) && !client.wait(ids[3], 0));
    CHECK(client.cancel(ids[3]));
    auto replies = client.collect_batch(ids, 1000);
    CHECK(replies.size() == 4 && replies[3].code() == XBUS_ERR_CANCELLED);
    for (int i = 0; i < 3; ++i) CHECK(replies[i].body() == std::to_string(i + 1));
    unblock.set_value();
    CHECK(resumed.get_future().wait_for(1s) == std::future_status::ready);
    // 批尾转为延迟回复。已完成项可以先取走，延迟回复独立唤醒等待者。
    auto pair = client.submit_batch({{"completion", "read", "5"}, {"completion", "read", "6"}});
    auto token = deferred.get_future().get();
    CHECK(client.collect(pair.front(), 1000).body() == "5");
    CHECK(!client.wait(pair.back(), 0));
    CHECK(token.send(Result::success("6")) == XBUS_OK);
    CHECK(client.collect(pair.back(), 1000).body() == "6");
    for (auto id : pinned) client.seal(id);
    CHECK(client.collect_batch(pinned).size() == pinned.size() && !client.pending());
}

static void bitmap_batches(xbus_broker* b) {
    Client c({"pair", "bitmap-batch"});
    auto plan = JsonTemplate::compile({{"n", Field::UInt}, {"s", Field::String}}, 96);
    auto endpoint = c.bind("sensor", "read", plan);
    std::vector<std::tuple<unsigned, std::string>> rows(65, {1, "ok"});

    // 第二页编码失败也不能发布前一页，所有号码和缓存都应立即可复用。
    std::get<1>(rows.back()).assign(100, 'x');
    auto before = stats(b);
    try { c.submit_fields_batch(endpoint, {}, rows); CHECK(false); }
    catch (const std::length_error&) {}
    CHECK(!c.pending() && stats(b).pipeline_hits == before.pipeline_hits);
    xbus_json_cache_stats cache{};
    CHECK(xbus_broker_json_cache_stats(b, "sensor", &cache) == XBUS_OK && !cache.busy);

    // 不取件，连续占用 65 页。第 4097 张票必须落在下一个位图块。
    rows.resize(64);
    std::vector<Ticket> ids;
    for (unsigned page = 0; page < 65; ++page) {
        for (unsigned i = 0; i < rows.size(); ++i) std::get<0>(rows[i]) = page * 64 + i;
        auto part = c.submit_fields_batch(endpoint, {}, rows);
        CHECK(part.size() == 64 && c.wait_all(part, 3000));
        ids.insert(ids.end(), part.begin(), part.end());
    }
    CHECK(!c.pending() && c.wait_any({ids.back(), ids.front()}, 0) == ids.back());
    expect(XBUS_ERR_INVALID_ARG, [&]{ c.collect_batch({ids[0], ids[4096], ids[0]}, 0); });
    std::reverse(ids.begin(), ids.end());
    auto results = c.collect_batch(ids, 0);
    CHECK(results.size() == ids.size());
    for (unsigned i = 0; i < ids.size(); ++i)
        CHECK(results[i].ok() && results[i].body() == plan.build(unsigned(ids.size()-1-i), "ok").view());
    expect(XBUS_ERR_INVALID_STATE, [&]{ c.try_collect(ids.back()); });

    // 模板批次同样继承父组和前驱。关闭预填时仍然完成，不依赖借槽成功。
    CHECK(xbus_broker_set_json_cache_slots(b, 0) == XBUS_OK);
    auto parent = c.group(), gate = c.group();
    rows.resize(9);
    auto children = c.submit_fields_batch(endpoint, {3000, parent, gate}, rows);
    c.seal(parent);
    CHECK(!c.wait_all(children, 1));
    c.seal(gate);
    CHECK(c.collect(parent, 3000).ok() && c.collect(gate).ok());
    CHECK(c.collect_batch(children).size() == rows.size());
    CHECK(xbus_broker_set_json_cache_slots(b, cache.budget) == XBUS_OK);

    // 多个模块 worker 同时写同一页。每轮夹杂两种提交接口，不能丢位或重复领取。
    Module second("second"), third("third");
    auto echo = [](Request& r) { return Result::success(r.body()); };
    second.on("read", echo).start();
    third.on("read", echo).start();
    until([&]{ return __builtin_popcountll(stats(b).ready) >= 3; });
    Client mixed({"pair", "mixed"});
    const char* names[]{"sensor", "second", "third"};
    for (unsigned round = 0; round < 64; ++round) {
        std::vector<AsyncCall> calls;
        for (unsigned i = 0; i < 63; ++i)
            calls.push_back({names[i % 3], "read", std::to_string(round * 64 + i)});
        auto batch = mixed.submit_batch(calls);
        auto single = mixed.submit("third", "read", "true");
        CHECK(mixed.wait_all(batch, 3000) && mixed.wait(single, 3000));
        auto first = mixed.collect_next(0);
        CHECK(first);
        auto rest = mixed.drain_ready();
        CHECK(rest.size() == 63);
        rest.push_back(std::move(*first));
        uint64_t seen = 0;
        for (const auto& item : rest) {
            auto i = unsigned(item.ticket & 63);
            CHECK(!(seen & (UINT64_C(1) << i)));
            seen |= UINT64_C(1) << i;
            CHECK(item.ticket == (i == 63 ? single : batch[i]));
            CHECK(item.result.ok() && item.result.body() == (i == 63 ? "true" : calls[i].body));
        }
        CHECK(seen == UINT64_MAX && !mixed.pending());
    }

    // 同页的无期限请求、短期限请求和结果保留期互不影响。
    Client timed({"pair", "timed"}, 150);
    auto held = timed.group(-1);
    auto short_lived = timed.group(30);
    auto ready = timed.group(-1);
    timed.seal(ready);
    CHECK(timed.collect(short_lived, 1000).code() == XBUS_ERR_TIMEOUT);
    CHECK(!timed.wait(held, 0));
    std::this_thread::sleep_for(180ms);
    expect(XBUS_ERR_INVALID_STATE, [&]{ timed.try_collect(ready); });
    timed.seal(held);
    CHECK(timed.collect(held).ok());
}

static void exercise(xbus_broker* b, bool bench) {
    std::promise<DeferredReply> held[5];
    std::atomic<int> failures{0}, executions{0};
    std::promise<void> entered, resume, blocked, unblock;
    Module sensor("sensor");
    sensor.on("read", [&](Request& r) {
        std::string body = r.body();
        ++executions;
        if (body == "999803" || body == "999804")
            return Result::success(std::string(400000, ' ') + body);
        if (body == "999801") return Result::success("x");
        if (body == "999802") return Result::success(std::string(4096, ' ') + "true");
        if (body == "987654") {
            blocked.set_value();
            unblock.get_future().wait();
        }
        if (body == "123456") {
            entered.set_value();
            resume.get_future().wait();
            CHECK(r.body() == body);
        }
        if (body.size() == 3 && body[0] == '"' && body[1] >= '0' && body[1] <= '4')
            held[body[1] - '0'].set_value(r.defer());
        return Result::success(body);
    }).on("write", [&](Request&) {
        ++failures;
        return Result::failure(XBUS_ERR_PERM);
    }).start();
    until([&]{ return stats(b).ready != 0; });
    AsyncClient c({"pair", "caller"});
    auto plan = JsonTemplate::compile({{"seq", Field::Int}});
    std::vector<AsyncCall> batch;
    for (int i = 0; i < 32; ++i)
        batch.push_back({"sensor", "read", std::string(plan.build(i).view())});
    if (bench) {
        std::puts("round,local,bytes,requests_per_second");
        for (int size : {128, 4096}) {
            for (auto& call : batch) call.body.insert(call.body.size()-1, size-call.body.size(), ' ');
            for (int round = 0; round < 7; ++round) for (int i = 0; i < 2; ++i) {
                int local = (i + round) % 2;
                CHECK(xbus_broker_set_hot_enabled(b, local) == XBUS_OK);
                for (int j = 0; j < 5; ++j) burst(c, batch, false);
                auto start = Clock::now();
                for (int j = 0; j < 80; ++j) burst(c, batch, false);
                std::printf("%d,%d,%d,%.1f\n", round, local, size,
                    5120 / std::chrono::duration<double>(Clock::now() - start).count());
            }
        }
        return;
    }
    auto invalid = batch;
    invalid.back().options.parent = 44;
    expect(XBUS_ERR_INVALID_STATE, [&]{ c.submit_batch(invalid); });
    CHECK(!c.pending() && !stats(b).pipeline_hits);
    expect(XBUS_ERR_INVALID_ARG, [&]{ c.submit("sensor", "read", "{"); });
    expect(XBUS_ERR_INVALID_ARG, [&]{ c.submit("sensor", "read", JsonBody(16)); });
    expect(XBUS_ERR_INVALID_ARG, [&]{ c.submit("sensor", "read", std::string("{}\0", 3)); });
    burst(c, batch, true);
    CHECK(stats(b).pipeline_hits >= 64 && stats(b).pipeline_hits <= 65 && stats(b).pipeline_bytes);
    // 空字符串沿用 C 接口的无正文语义，不能替换成默认的 {}。
    auto empty = c.call("sensor", "read", "");
    CHECK(empty.ok() && empty.body().empty());
    auto replies = c.collect_batch(c.submit_batch({{"sensor", "read", ""}, {"sensor", "read"}}));
    CHECK(replies.size() == 2 && replies[0].ok() && replies[0].body().empty());
    CHECK(replies[1].ok() && replies[1].body() == "{}");
    {
        AsyncClient observer({"pair", "observer"});
        auto stalled = batch;
        stalled[0].body = "987654";
        auto low = c.submit_batch(stalled);
        CHECK(blocked.get_future().wait_for(1s) == std::future_status::ready);
        auto high = c.submit_batch(batch);
        CHECK(stats(b).pipeline_pending == 64);
        auto fallback = observer.submit("sensor", "read", "123");
        CHECK(!observer.wait(fallback, 10));
        CHECK(!stats(b).pipeline_rejected && stats(b).pipeline_pending == 64);
        unblock.set_value();
        CHECK(observer.collect(fallback).body() == "123");
        CHECK(c.collect_batch(low).front().body() == "987654");
        CHECK(c.collect_batch(high).back().body() == batch.back().body);
        auto health = observer.collect(observer.submit("bus", "read", R"({"target":"health"})"));
        CHECK(health.ok() && health.body().find(R"("pipeline_rejected":0)") != std::string::npos);
    }
    {
        // 多个生产者共享一张取件表，结果不能串批或丢失。
        std::vector<std::thread> producers;
        for (int i = 0; i < 4; ++i) producers.emplace_back([&, i] {
            for (int j = 0; j < 50; ++j) {
                std::vector<AsyncCall> calls;
                for (int k = 0; k < 4; ++k)
                    calls.push_back({"sensor", "read", std::to_string(1000 * i + 4 * j + k)});
                auto ids = c.submit_batch(calls);
                CHECK(c.wait_all(ids, 3000));
                auto results = c.collect_batch(ids);
                CHECK(results.size() == calls.size());
                for (unsigned k = 0; k < results.size(); ++k)
                    CHECK(results[k].ok() && results[k].body() == calls[k].body);
            }
        });
        for (auto& p : producers) p.join();
        CHECK(!c.pending() && !stats(b).pipeline_pending);
    }
    CHECK(c.collect(c.submit("sensor", "read", "999801")).code() == XBUS_ERR_INVALID_ARG);
    CHECK(c.collect(c.submit("sensor", "read", "999802")).body() == std::string(4096, ' ') + "true");
    ticket_reuse();
    completion_batches(b);
    bitmap_batches(b);
    auto old = c.submit("sensor", "read", "123456");
    CHECK(entered.get_future().wait_for(1s) == std::future_status::ready);
    CHECK(c.cancel(old) && c.collect(old).code() == XBUS_ERR_CANCELLED);
    auto reused = c.submit("sensor", "read", "654321");
    CHECK((reused & 63) == (old & 63) && reused != old);
    resume.set_value();
    CHECK(c.collect(reused).body() == "654321");
    int before = executions;
    for (int i = 0; i < 2; ++i)
        CHECK(c.collect(c.submit("sensor", "read", "true", {1000, 0, 0, "once"})).ok());
    CHECK(executions == before + 1);
    auto root = c.group();
    auto part = c.group(5000, root);
    auto first = c.submit("sensor", "read", "\"0\"", {5000, part});
    auto late = held[0].get_future().get();
    auto second = c.submit("sensor", "read", plan.build(42), {5000, part, first});
    c.seal(part);
    auto parallel = c.submit("sensor", "read", "[]", {5000, root});
    c.seal(root);
    CHECK(c.wait_any({second, parallel}, 1000) == parallel);
    CHECK(!c.wait_any({first, root}, 1));
    CHECK(!c.wait_all({first, parallel}, 1));
    CHECK(c.collect_batch({parallel, second}, 1).empty());
    expect(XBUS_ERR_INVALID_ARG, [&]{ c.collect_batch({parallel, parallel}); });
    CHECK(c.wait(parallel, 1000) && c.try_collect(parallel)->body() == "[]");
    CHECK(!c.wait(root, 1) && !c.try_collect(second));
    CHECK(c.collect(first, 1).code() == XBUS_ERR_TIMEOUT);
    CHECK(c.progress(root).finished == 1 && c.progress(part).parent == root);
    std::promise<Ticket> callback;
    c.on_complete(root, [&](Ticket t, const Result& r) {
        CHECK(r.ok() && c.progress(t).ready);
        callback.set_value(t);
    });
    CHECK(late.send(Result::success("true")) == XBUS_OK);
    CHECK(callback.get_future().get() == root);
    CHECK(c.wait_all({root, part, second, first}, 1000));
    CHECK(c.progress(root).finished == 2 && c.collect(root).ok());
    CHECK(c.collect(part).ok() && c.collect(second).body() == plan.build(42).view());
    CHECK(c.collect(first).body() == "true");
    expect(XBUS_ERR_INVALID_STATE, [&]{ c.try_collect(first); });
    burst(c, batch, true); // 强制复用已回调的槽。
    auto err = c.group();
    auto fail = c.submit("sensor", "write", "{}", {1000, err});
    auto skip = c.submit("sensor", "write", "{}", {1000, err, fail});
    c.seal(err);
    for (auto id : {fail, skip, err}) CHECK(c.collect(id).code() == XBUS_ERR_PERM);
    CHECK(failures == 1);
    for (int i : {1, 2, 3}) {
        CHECK(xbus_broker_set_hot_enabled(b, i != 3) == XBUS_OK);
        auto parent = c.group(i == 2 ? 150 : 5000);
        auto child = c.submit("sensor", "read", "\"" + std::to_string(i) + "\"", {5000, parent});
        auto token = held[i].get_future().get();
        c.seal(parent);
        if (i != 2) CHECK(c.cancel(parent) && !c.cancel(parent));
        for (auto t : {child, parent})
            CHECK(c.collect(t).code() == (i == 2 ? XBUS_ERR_TIMEOUT : XBUS_ERR_CANCELLED));
        until([&]{
            xbus_broker_stats s{};
            return xbus_broker_stats_get(b, &s) == XBUS_OK && !s.pending;
        });
        (void)token.send(Result::success("false"));
        CHECK(c.collect(c.submit("sensor", "read", "true")).body() == "true");
    }
    auto hits = stats(b).pipeline_hits;
    burst(c, batch, true);
    CHECK(stats(b).pipeline_hits == hits);
    CHECK(c.collect(c.submit("missing", "read")).code() == XBUS_ERR_NO_TARGET);
    // 同一条帧连接交错上传、下载多个窗口。小请求也可能触发大回复。
    for (bool upload : {true, false}) {
        int prior = executions;
        std::vector<AsyncCall> calls;
        for (auto v : {"999803", "999804"})
            calls.push_back({"sensor", "read", std::string(upload ? 400000 : 0, ' ') + v});
        auto results = c.collect_batch(c.submit_batch(calls), 4000);
        CHECK(results.size() == 2 && executions == prior + 2);
        for (size_t k = 0; k < results.size(); ++k) {
            auto expected = std::string(400000, ' ') + (k ? "999804" : "999803");
            CHECK(results[k].ok() && results[k].body() == expected);
        }
    }
    CHECK(xbus_broker_set_hot_enabled(b, 1) == XBUS_OK);
    AsyncClient other({"pair", "other"}, 30);
    auto id = other.group();
    other.seal(id);
    expect(XBUS_ERR_INVALID_STATE, [&]{ c.wait(id); });
    std::this_thread::sleep_for(70ms);
    auto newer = other.group();
    CHECK(newer != id);
    expect(XBUS_ERR_INVALID_STATE, [&]{ other.collect(id); });
    auto waiting = std::async(std::launch::async, [&]{ return other.collect(newer); });
    CHECK(waiting.wait_for(5ms) == std::future_status::timeout);
    other.close();
    CHECK(waiting.wait_for(1s) == std::future_status::ready);
    CHECK(waiting.get().code() == XBUS_ERR_CLOSED);
    other.close();
    {
        Client expiring({"pair", "closing"}, 60);
        auto a = expiring.group(), z = expiring.group();
        expiring.seal(a);
        expiring.close();
        CHECK(expiring.collect(z).code() == XBUS_ERR_CLOSED);
        std::this_thread::sleep_for(100ms);
        expect(XBUS_ERR_INVALID_STATE, [&]{ expiring.collect(a); });
        CHECK(expiring.drain_ready().empty());
    }
    auto t = c.submit("sensor", "read", "\"4\"");
    auto lost = held[4].get_future().get();
    sensor.stop();
    CHECK(c.collect(t).code() == XBUS_ERR_UNAVAILABLE);
    CHECK(lost.send(Result::success()) != XBUS_OK);
    c.close();
    expect(XBUS_ERR_CLOSED, [&]{ c.submit("sensor", "read"); });
}
// 4 个 Reactor，每个客户端对应一个模块。所有线程预热完成后统一起跑。
static void governance(xbus_broker* b) {
    xbus_module_policy policy{};
    policy.max_pending = 4;
    policy.max_pending_per_caller = 3;
    policy.fair_quantum_bytes = 256;
    CHECK(xbus_broker_set_module_policy(b, "limited", &policy) == XBUS_OK);
    std::promise<void> entered, release, slow, resume;
    Module module("limited");
    module.on("read", [&](Request& r) {
        std::string body = r.body();
        if (body == "1") {
            entered.set_value();
            release.get_future().wait();
        } else if (body == "3") {
            slow.set_value();
            resume.get_future().wait();
        }
        return Result::success(body);
    }).start();
    Client a({"pair", "same"}), z({"pair", "same"});
    auto ids = a.submit_batch({{"limited", "read", "1"}, {"limited", "read", "2"},
                               {"limited", "read", "3"}, {"limited", "read", "4"}});
    CHECK(entered.get_future().wait_for(2s) == std::future_status::ready);
    CHECK(a.collect(ids[3], 1000).code() == XBUS_ERR_UNAVAILABLE);
    // 两条同名连接独立计费。第二个调用者仍能占用最后一个槽。
    auto other = z.submit_batch({{"limited", "read", "5"}, {"limited", "read", "6"}});
    CHECK(z.collect(other[1], 1000).code() == XBUS_ERR_UNAVAILABLE);
    release.set_value();
    CHECK(slow.get_future().wait_for(2s) == std::future_status::ready);
    // 第三条 handler 等待期间前两条回复必须可见。
    CHECK(a.collect(ids[0], 1000).body() == "1" && a.collect(ids[1], 1000).body() == "2");
    CHECK(!a.wait(ids[2], 0));
    resume.set_value();
    CHECK(a.collect(ids[2], 1000).body() == "3" && z.collect(other[0], 1000).body() == "5");
    CHECK(a.call("limited", "read", "7").body() == "7");
    CHECK(!a.pending() && !z.pending());

    policy.caller_rate = policy.caller_burst = 1;
    CHECK(xbus_broker_set_module_policy(b, "paced", &policy) == XBUS_OK);
    Module paced("paced");
    paced.on("read", [](Request& r) { return Result::success(r.body()); }).start();
    auto pair = a.submit_batch({{"paced", "read", "8"}, {"paced", "read", "9"}});
    CHECK(a.collect(pair[0], 1000).body() == "8");
    CHECK(a.collect(pair[1], 1000).code() == XBUS_ERR_UNAVAILABLE);
    CHECK(z.call("paced", "read", "10").body() == "10");
    CHECK(a.call("limited", "read", "11").body() == "11");
}

// 所有客户端共享一个模块，按调用者测量从提交到整批取完的墙钟耗时。
static void latency(xbus_broker* b) {
    CHECK(xbus_broker_set_hot_enabled(b, 0) == XBUS_OK);
    Module module("shared");
    module.on("read", [](Request& r) {
        if (std::string_view(r.body()) == "true") std::this_thread::sleep_for(1ms);
        return Result::success(r.body());
    }).start();
    std::puts("clients,batch,mixed,rpc_per_second,batch_p50_us,batch_p99_us");
    for (unsigned mode = 0; mode < 3; ++mode) {
        const unsigned count = mode ? 4 : 1, batch = mode ? 8 : 1;
        std::vector<double> samples[4];
        std::atomic<unsigned> ready{0};
        std::promise<void> start;
        auto gate = start.get_future().share();
        std::vector<std::thread> threads;
        Clock::time_point done[4];
        for (unsigned i = 0; i < count; ++i) threads.emplace_back([&, i] {
            Client client({"pair", "caller" + std::to_string(i)});
            std::vector<AsyncCall> calls(batch, {"shared", "read", "false"});
            for (unsigned n = 0; n < 20; ++n)
                CHECK(client.collect_batch(client.submit_batch(calls), 3000).back().ok());
            samples[i].reserve(1000);
            ++ready;
            gate.wait();
            for (unsigned n = 0; n < 1000; ++n) {
                calls.back().body = mode == 2 && (n + i * 4) % 16 == 0 ? "true" : "false";
                auto t = Clock::now();
                auto replies = client.collect_batch(client.submit_batch(calls), 3000);
                samples[i].push_back(std::chrono::duration<double, std::micro>(Clock::now() - t).count());
                CHECK(replies.size() == batch);
                for (unsigned k = 0; k < batch; ++k)
                    CHECK(replies[k].ok() && replies[k].body() == calls[k].body);
            }
            done[i] = Clock::now();
        });
        until([&]{ return ready == count; });
        auto begin = Clock::now();
        start.set_value();
        for (auto& t : threads) t.join();
        double elapsed = std::chrono::duration<double>(*std::max_element(done, done + count) - begin).count();
        std::vector<double> all;
        for (auto& v : samples) all.insert(all.end(), v.begin(), v.end());
        std::sort(all.begin(), all.end());
        std::printf("%u,%u,%u,%.1f,%.1f,%.1f\n", count, batch, mode == 2 ? 1u : 0u,
                    all.size() * batch / elapsed, all[all.size()/2 - 1], all[all.size()*99/100 - 1]);
    }
}

static void scale(xbus_broker* b, unsigned count) {
    CHECK(count == 1 || count == 2 || count == 4);
    std::unique_ptr<Module> modules[4];
    std::unique_ptr<AsyncClient> clients[4];
    std::vector<AsyncCall> calls[4];
    for (unsigned i = 0; i < count; ++i) {
        auto suffix = std::to_string(i);
        modules[i] = std::make_unique<Module>("sensor" + suffix);
        modules[i]->on("read", [](Request& r){ return Result::success(r.body()); }).start();
        clients[i] = std::make_unique<AsyncClient>(ClientOptions{"pair", "caller" + suffix});
        for (int k = 0; k < 32; ++k) {
            std::string body = R"({"client":)" + suffix + R"(,"seq":)" + std::to_string(k) + "}";
            body.insert(body.size() - 1, 128 - body.size(), ' ');
            calls[i].push_back({"sensor" + suffix, "read", body});
        }
    }
    until([&]{ return unsigned(__builtin_popcountll(stats(b).ready)) == count; });
    std::puts("round,local,bytes,requests_per_second");
    for (unsigned round = 0; round < 7; ++round) for (unsigned k = 0; k < 2; ++k) {
        unsigned local = (round + k) % 2;
        CHECK(xbus_broker_set_hot_enabled(b, local) == XBUS_OK);
        std::promise<void> gate;
        auto go = gate.get_future().share();
        std::atomic<unsigned> ready{0};
        std::vector<std::thread> runners;
        for (unsigned i = 0; i < count; ++i) runners.emplace_back([&, i] {
            for (int n = 0; n < 6; ++n) burst(*clients[i], calls[i], false);
            ++ready;
            go.wait();
            for (int n = 0; n < 200; ++n) burst(*clients[i], calls[i], false);
        });
        until([&]{ return ready == count; });
        auto before = stats(b).pipeline_hits;
        auto start = Clock::now();
        gate.set_value();
        for (auto& t : runners) t.join();
        double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
        CHECK(stats(b).pipeline_hits - before == local * 12800 * count);
        std::printf("%u,%u,128,%.1f\n", round, local, 12800 * count / elapsed);
    }
}

// 同一组连接持续运行。每个请求使用独立序号，跨批次复用取件槽也要核对正文。
static void soak(xbus_broker* b, bool local, bool batched = false) {
    constexpr unsigned count = 4, batch = 64;
    CHECK(xbus_broker_set_hot_enabled(b, local) == XBUS_OK);
    std::unique_ptr<Module> modules[count];
    std::unique_ptr<Client> clients[count];
    std::string names[count];
    for (unsigned i = 0; i < count; ++i) {
        names[i] = "sensor" + std::to_string(i);
        modules[i] = std::make_unique<Module>(names[i]);
        modules[i]->on("read", [](Request& r){ return Result::success(r.body()); }).start();
        clients[i] = std::make_unique<Client>(ClientOptions{"pair", "caller" + std::to_string(i)});
    }
    until([&]{ return unsigned(__builtin_popcountll(stats(b).ready)) == count; });
    const std::string prefix = R"({"seq":)";
    const std::string tail = R"(,"pad":")";
    const std::string pad(128 - prefix.size() - 13 - tail.size() - 2, 'x');
    const auto plan = JsonTemplate::compile({{"seq", Field::UInt}, {"pad", pad}}, 128);
    auto cache = [&] {
        xbus_json_cache_stats total{};
        for (const auto& name : names) {
            xbus_json_cache_stats row{};
            CHECK(xbus_broker_json_cache_stats(b, name.c_str(), &row) == XBUS_OK);
            total.hits += row.hits;
            total.misses += row.misses;
        }
        return total;
    };
    std::promise<void> gate;
    auto go = gate.get_future().share();
    std::atomic<unsigned> ready{0};
    Clock::time_point stop;
    uint64_t completed[count]{};
    std::vector<std::thread> runners;
    for (unsigned i = 0; i < count; ++i) runners.emplace_back([&, i] {
        auto& c = *clients[i];
        auto endpoint = c.bind(names[i], "read", plan);
        uint64_t seq = (i + 1) * 1000000000000ULL;
        std::vector<Ticket> tickets;
        tickets.reserve(batch);
        std::vector<std::tuple<uint64_t>> rows(batch / 2);
        std::string expected = prefix + std::to_string(seq) + tail + pad + R"("})";
        CHECK(expected.size() == 128);
        auto run = [&] {
            tickets.clear();
            if (batched) {
                for (unsigned half = 0; half < 2; ++half) {
                    for (unsigned j = 0; j < rows.size(); ++j)
                        std::get<0>(rows[j]) = seq + half * rows.size() + j;
                    auto part = c.submit_fields_batch(endpoint, {}, rows);
                    tickets.insert(tickets.end(), part.begin(), part.end());
                }
            } else {
                for (unsigned j = 0; j < batch; ++j)
                    tickets.push_back(c.submit_fields(endpoint, {}, seq + j));
            }
            auto replies = c.collect_batch(tickets, 5000);
            CHECK(replies.size() == batch && !c.pending());
            for (const auto& reply : replies) {
                expected.replace(prefix.size(), 13, std::to_string(seq++));
                CHECK(reply.ok() && reply.body() == expected);
            }
        };
        for (int n = 0; n < 6; ++n) run();
        ++ready;
        go.wait();
        auto first = seq;
        while (Clock::now() < stop) run();
        completed[i] = seq - first;
    });
    until([&]{ return ready == count; });
    auto initial = cache();
    auto before = stats(b);
    auto start = Clock::now();
    stop = start + 30s;
    gate.set_value();
    for (auto& t : runners) t.join();
    double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    uint64_t total = 0;
    for (auto n : completed) total += n;
    auto after = stats(b);
    auto final = cache();
    std::puts("seconds,verified,requests_per_second,direct,rejected,timeouts,cache_hits,cache_misses");
    std::printf("%.4f,%llu,%.1f,%llu,%llu,%llu,%llu,%llu\n", elapsed,
                (unsigned long long)total, total / elapsed,
                (unsigned long long)(after.pipeline_hits - before.pipeline_hits),
                (unsigned long long)(after.pipeline_rejected - before.pipeline_rejected),
                (unsigned long long)(after.timeouts - before.timeouts),
                (unsigned long long)(final.hits - initial.hits),
                (unsigned long long)(final.misses - initial.misses));
    CHECK(total && !after.pipeline_pending && after.pipeline_hits - before.pipeline_hits == (local ? total : 0));
    until([&] {
        xbus_broker_stats s{};
        return xbus_broker_stats_get(b, &s) == XBUS_OK && !s.pending;
    });
}

// 同一端点每次处理 64 条。用未封组的票占住前几页，单独控制取件页号，
// 不靠增加模块邮箱压力来触发跨页，也不把预占和还号算入计时。
static void ticket_bench(xbus_broker* b) {
    Module module("echo");
    module.on("read", [](Request& r){ return Result::success(r.body()); }).start();
    until([&]{ return stats(b).ready != 0; });
    std::vector<AsyncCall> calls;
    for (unsigned i = 0; i < 64; ++i) {
        std::string body = std::to_string(1000 + i);
        body.append(128 - body.size(), ' ');
        calls.push_back({"echo", "read", body});
    }
    std::puts("held,round,verified,requests_per_second");
    for (unsigned held : {0u, 32u, 64u, 4096u}) {
        Client c({"pair", "tickets" + std::to_string(held)});
        std::vector<Ticket> pinned;
        for (unsigned i = 0; i < held; ++i) pinned.push_back(c.group(-1));
        auto run = [&] {
            auto ids = c.submit_batch(calls);
            auto results = c.collect_batch(ids, 3000);
            CHECK(results.size() == calls.size());
            for (unsigned i = 0; i < results.size(); ++i)
                CHECK(results[i].ok() && results[i].body() == calls[i].body);
        };
        for (int k = 0; k < 80; ++k) run();
        for (int round = 0; round < 7; ++round) {
            const auto before = stats(b).pipeline_hits;
            const auto start = Clock::now();
            constexpr int iterations = 800;
            for (int k = 0; k < iterations; ++k) run();
            double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
            const auto count = iterations * calls.size();
            CHECK(stats(b).pipeline_hits - before == count && c.pending() == held);
            std::printf("%u,%d,%zu,%.1f\n", held, round, count, count / elapsed);
        }
        for (auto id : pinned) c.seal(id);
        if (held) CHECK(c.collect_batch(pinned).size() == held);
    }
}

int main(int argc, char** argv) {
    bool bench = argc > 1 && std::string(argv[1]) == "bench";
    auto* b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, argc > 1 && !bench ? 4 : 1) == XBUS_OK);
    lifecycle_prepare(b);
    std::thread loop([&]{ xbus_broker_serve(b); });
    if (argc == 3 && std::string(argv[1]) == "scale") scale(b, std::atoi(argv[2]));
    else if (argc == 2 && std::string(argv[1]) == "governance") governance(b);
    else if (argc == 2 && std::string(argv[1]) == "latency") latency(b);
    else if (argc == 2 && std::string(argv[1]) == "soak") soak(b, true);
    else if (argc == 2 && std::string(argv[1]) == "soak-frame") soak(b, false);
    else if (argc == 2 && std::string(argv[1]) == "soak-batch") soak(b, true, true);
    else if (argc == 2 && std::string(argv[1]) == "tickets") ticket_bench(b);
    else exercise(b, bench);
    xbus_broker_stop(b);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(b);
}

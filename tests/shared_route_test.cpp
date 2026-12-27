// exec 真实模块，只有连接建立改为预建的 Unix socketpair。
#include <xiya/bus/bus.hpp>
#include <xiya/bus/async.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/template.hpp>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <spawn.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace xiya::bus;
using namespace xiya::json;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
extern char** environ;
extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();
extern "C" xbus_code lifecycle_connect(const char*, int*, long long);
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)

static bool child;
extern "C" xbus_code shared_test_connect(const char* path, int* fd, long long deadline) {
    if (!child) return lifecycle_connect(path, fd, deadline);
    static std::atomic<int> next{0};
    int i = next++;
    if (i > 1) return XBUS_ERR_UNAVAILABLE;
    *fd = i ? 3 : STDIN_FILENO;
    return XBUS_OK;
}

template<class F> void until(F f) {
    auto end = Clock::now() + 4s;
    while (!f()) {
        CHECK(Clock::now() < end);
        std::this_thread::sleep_for(1ms);
    }
}
static xbus_hot_stats stats(xbus_broker* b) {
    xbus_hot_stats s{};
    CHECK(xbus_broker_hot_stats(b, &s) == XBUS_OK);
    return s;
}

// 留出足够的正文长度，避免短命令误走小包路径。
static std::string padded(const char* command) {
    return std::string(command) + std::string(2040, '.');
}

static int run_worker(bool relay) {
    child = true;
    pid_t parent = getppid();
    auto plan = JsonTemplate::compile({{"v", Field::String}});
    const auto hold = plan.build(padded("hold"));
    const auto release = plan.build(padded("release"));
    const auto via_relay = plan.build(padded("relay"));
    std::vector<DeferredReply> held;
    std::unique_ptr<Client> link;
    Module m(relay ? "relay" : "sensor");
    m.on("read", [&](Request& r) {
        if (relay) {
            if (!link) link = std::make_unique<Client>(ClientOptions{"pair", "via-relay"});
            return link->call("sensor", "read", plan.build(padded("relay")));
        }
        std::string body = r.body();
        if (body == via_relay.view()) CHECK(std::string(r.source()) == "via-relay");
        if (body == plan.build(padded("large")).view())
            return Result::success(std::string(300000, ' ') + "true");
        if (body == "1234") return Result::success(std::to_string(held.size()));
        if (body == hold.view()) held.push_back(r.defer());
        if (body == release.view()) {
            for (auto& ticket : held) CHECK(ticket.send(plan.build("released")) == XBUS_OK);
            held.clear();
        }
        return Result::success(std::move(body));
    }).start();
    while (m.running() && getppid() == parent) std::this_thread::sleep_for(20ms);
    m.stop();
    return 0;
}

struct Worker {
    pid_t pid = -1;
    Worker(char* file, bool relay = false) {
        posix_spawn_file_actions_t actions;
        CHECK(!posix_spawn_file_actions_init(&actions));
        int fds[2]{-1,-1};
        for (int i = 0; i <= int(relay); ++i) {
            CHECK(lifecycle_connect("", &fds[i], 0) == XBUS_OK);
            CHECK(!posix_spawn_file_actions_adddup2(&actions, fds[i], i ? 3 : STDIN_FILENO));
        }
        char mode[] = "worker", mode2[] = "relay";
        char* args[] = {file, relay ? mode2 : mode, nullptr};
        CHECK(!posix_spawn(&pid, file, &actions, nullptr, args, environ));
        posix_spawn_file_actions_destroy(&actions);
        for (int fd : fds) if (fd >= 0) close(fd);
    }
    Worker(const Worker&) = delete;
    void stop() {
        if (pid < 0) return;
        CHECK(!kill(pid, SIGKILL));
        int status;
        while (waitpid(pid, &status, 0) < 0) CHECK(errno == EINTR);
        CHECK(WIFSIGNALED(status));
        pid = -1;
    }
    ~Worker() { stop(); }
};

static void benchmark(xbus_broker* b, Client& c) {
    std::puts("bytes,round,shared,ns");
    for (int size : {128, 512, 1024, 2048, 4096, 8192, 16384}) {
        std::string pad(size - 8, 'a');
        auto plan = JsonTemplate::compile({{"v", Field::String}});
        JsonBody body(size);
        for (int round = 0; round < 7; ++round) {
            for (int run = 0; run < 2; ++run) {
                int shared = (round + run) % 2;
                CHECK(xbus_broker_set_hot_enabled(b, shared) == XBUS_OK);
                xbus_hot_stats before{};
                Clock::time_point start;
                for (int i = -300; i < 1500; ++i) {
                    if (i == 0) {
                        before = stats(b); // 预热请求不计入计时段命中数。
                        start = Clock::now();
                    }
                    pad[0] = char('a' + (i + 300) % 26);
                    plan.build_into(body, pad);
                    auto reply = c.call("sensor", "read", body);
                    CHECK(reply.ok() && reply.body() == body.view());
                }
                double ns = std::chrono::duration<double, std::nano>(Clock::now() - start).count() / 1500;
                auto after = stats(b);
                auto hits = after.shared_hits - before.shared_hits;
                CHECK(shared ? hits == 1500 : !hits);
                CHECK(after.shared_replies - before.shared_replies == hits);
                if (shared) CHECK(after.shared_fallbacks == before.shared_fallbacks);
                std::printf("%d,%d,%d,%.2f\n", size, round, shared, ns);
            }
        }
    }
}

int main(int argc, char** argv) {
    if (argc > 1 && !std::strcmp(argv[1], "worker")) return run_worker(false);
    if (argc > 1 && !std::strcmp(argv[1], "relay")) return run_worker(true);
    bool bench = argc > 1 && !std::strcmp(argv[1], "bench");
    auto* b = xbus_broker_create();
    CHECK(b && xbus_broker_set_reactors(b, argc > 1 && !bench ? 4 : 1) == XBUS_OK);
    lifecycle_prepare(b);
    std::thread loop([&]{ xbus_broker_serve(b); });
    {
        Worker sensor(argv[0]);
        Client client({"pair", "parent"});
        until([&]{ return stats(b).shared_modules != 0; });
        if (bench) benchmark(b, client);
        else {
            auto plan = JsonTemplate::compile({{"v", Field::String}});
            auto echo = [&](Client& c, const std::string& value) {
                auto body = plan.build(value);
                auto result = c.call("sensor", "read", body);
                CHECK(result.ok() && result.body() == body.view());
            };
            for (int i = 0; i < 5; ++i) echo(client, std::string(2039, 'x'));
            CHECK(stats(b).shared_hits == 5);
            for (int i = 0; i < 3; ++i) echo(client, std::string(2040, 'x'));
            CHECK(stats(b).shared_hits == 8);
            echo(client, padded("中文\"\n"));
            echo(client, std::string(16384 - 8, 'x'));
            echo(client, std::string(16384 - 7, 'y'));
            CHECK(stats(b).shared_hits == 10 && stats(b).shared_replies == 10);
            CHECK(client.call("sensor", "read", plan.build(padded("id")), 1000, "dedup").ok());
            CHECK(stats(b).shared_hits == 10);
            CHECK(client.call("sensor", "read", "{}").ok());
            CHECK(stats(b).shared_hits == 11);
            CHECK(xbus_broker_set_hot_enabled(b, 0) == XBUS_OK);
            echo(client, padded("off"));
            CHECK(stats(b).shared_hits == 11);
            CHECK(xbus_broker_set_hot_enabled(b, 1) == XBUS_OK);
            auto big = client.call("sensor", "read", plan.build(padded("large")));
            CHECK(big.ok() && big.body() == std::string(300000, ' ') + "true");
            {
                Worker relay(argv[0], true);
                until([&]{ return __builtin_popcountll(stats(b).shared_modules) == 2; });
                for (int i = 0; i < 10; ++i)
                    CHECK(client.call("relay", "read", plan.build(padded("go"))).body() == plan.build(padded("relay")).view());
                xbus_hot_station a{}, z{};
                CHECK(xbus_broker_hot_station(b, "relay", &a) == XBUS_OK);
                CHECK(xbus_broker_hot_station(b, "sensor", &z) == XBUS_OK);
                CHECK(a.downstream == (UINT64_C(1) << z.slot));
                CHECK(z.upstream == (UINT64_C(1) << a.slot));
            }
            until([&]{ return __builtin_popcountll(stats(b).shared_modules) == 1; });
            {
                AsyncClient async({"pair", "pipeline"});
                // 保留第一页，验证带页号的票经过共享环、大包和普通帧后仍能取回结果。
                std::vector<Ticket> pinned;
                for (int i = 0; i < 64; ++i) pinned.push_back(async.group(-1));
                auto frame = async.submit("sensor", "read", "123", {3000, 0, 0, "page-two"});
                CHECK(async.collect(frame).body() == "123");
                for (int i = 0; i < 5; ++i)
                    CHECK(async.collect(async.submit("sensor", "read", plan.build(padded("warm")))).ok());
                auto large = async.collect(async.submit("sensor", "read", plan.build(padded("large"))));
                CHECK(large.ok() && large.body() == big.body());
                auto prior = stats(b);
                auto hold_body = plan.build(padded("hold"));
                std::vector<AsyncCall> batch(32, {"sensor", "read", std::string(hold_body.view())});
                auto a = async.submit_batch(batch), z = async.submit_batch(batch);
                until([&]{ return stats(b).ring_pending == 64; });
                // 满环时 release 会走普通帧。两个 fd 间没有顺序保证，等模块确认已收到全部请求。
                until([&]{ return client.call("sensor", "read", "1234").body() == "64"; });
                CHECK(stats(b).ring_wakes == prior.ring_wakes + 2);
                echo(client, padded("release"));
                CHECK(stats(b).ring_wakes == prior.ring_wakes + 2);
                for (auto bank : {a, z}) {
                    auto replies = async.collect_batch(bank, 2000);
                    CHECK(replies.size() == 32);
                    for (auto& r : replies) CHECK(r.ok() && r.body() == plan.build("released").view());
                }
                CHECK(!stats(b).shared_pending && !stats(b).ring_pending);
                CHECK(async.collect(async.submit("sensor", "read", "true")).body() == "true");
                CHECK(stats(b).ring_wakes == prior.ring_wakes + 3);
                for (auto t : pinned) async.seal(t);
                CHECK(async.collect_batch(pinned).size() == pinned.size() && !async.pending());
            }
            {
                std::vector<std::thread> producers;
                for (int i = 0; i < 4; ++i) producers.emplace_back([&, i] {
                    AsyncClient producer({"pair", "writer" + std::to_string(i)});
                    for (int j = 0; j < 40; ++j) {
                        std::vector<AsyncCall> calls;
                        for (int k = 0; k < 5; ++k)
                            calls.push_back({"sensor", "read", std::to_string(1000*i + 5*j + k)});
                        auto replies = producer.collect_batch(producer.submit_batch(calls), 3000);
                        CHECK(replies.size() == calls.size());
                        for (unsigned k = 0; k < replies.size(); ++k) {
                            if (!replies[k].ok() || replies[k].body() != calls[k].body)
                                std::fprintf(stderr, "input=%s output=%s code=%d rejected=%llu\n",
                                    calls[k].body.c_str(), replies[k].body().c_str(), replies[k].code(),
                                    (unsigned long long)stats(b).pipeline_rejected);
                            CHECK(replies[k].ok() && replies[k].body() == calls[k].body);
                        }
                    }
                });
                for (auto& p : producers) p.join();
                CHECK(!stats(b).ring_pending);
            }
            std::vector<Client> clients;
            for (int i = 0; i < 4; ++i) {
                clients.push_back(Client({"pair", "concurrent"}));
                for (int j = 0; j < 5; ++j) echo(clients.back(), padded("warm"));
            }
            std::vector<std::future<Result>> pending;
            for (auto& c : clients) pending.push_back(std::async(std::launch::async, [&c, &plan]{
                return c.call("sensor", "read", plan.build(padded("hold")), 3000);
            }));
            until([&]{ return __builtin_popcountll(stats(b).shared_pending) == 4; });
            until([&]{ return client.call("sensor", "read", "1234").body() == "4"; });
            auto full = stats(b);
            echo(client, padded("release"));
            CHECK(stats(b).shared_hits == full.shared_hits + 1);
            for (auto& result : pending) CHECK(result.get().body() == plan.build("released").view());
            CHECK(!stats(b).shared_pending);
            CHECK(client.call("sensor", "read", plan.build(padded("hold")), 60).code() == XBUS_ERR_TIMEOUT);
            echo(client, padded("release"));
            echo(client, padded("new"));
            CHECK(!stats(b).shared_pending);
            auto lost = std::async(std::launch::async, [&]{
                return client.call("sensor", "read", plan.build(padded("hold")), 2000);
            });
            until([&]{ return stats(b).shared_pending != 0; });
            sensor.stop();
            CHECK(lost.get().code() == XBUS_ERR_UNAVAILABLE);
            until([&]{ return !stats(b).shared_modules; });
            CHECK(!stats(b).shared_routes && !stats(b).shared_pending && !stats(b).shared_bytes);
            Worker next(argv[0]);
            until([&]{ return stats(b).shared_modules != 0; });
            auto before = stats(b);
            for (int i = 0; i < 8; ++i) echo(client, padded("restart"));
            CHECK(stats(b).shared_hits == before.shared_hits + 8);
        }
    }
    xbus_broker_stop(b);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(b);
}

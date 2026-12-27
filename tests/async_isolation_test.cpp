// 使用独立 socketpair 检查同一进程内不同连接与不同 Broker 的隔离。
#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/template.hpp>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <future>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace xiya::bus;
using namespace xiya::json;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)
extern "C" int lifecycle_pair(xbus_broker*);
extern "C" xbus_code xb_frame_encode_message_version(const xbus_message*, uint16_t, uint8_t*, size_t, size_t*);

static int peers[6];
static std::atomic<unsigned> next_peer{0};
extern "C" xbus_code isolation_connect(const char*, int* fd, long long) {
    unsigned i = next_peer++;
    CHECK(i < 6);
    *fd = peers[i];
    return XBUS_OK;
}

// 前驱完成后，事件循环在慢连接上投递后继。即使写到半帧，另一连接也应按时处理定时器。
static void backpressure(Client& other, int peer) {
    Client slow({"pair", "slow"});
    char buf[4096];
    CHECK(read(peer, buf, sizeof buf) > 0);
    auto first = slow.submit("sensor", "read", "1");
    CHECK(read(peer, buf, sizeof buf) > 0);
    auto next = slow.submit("sensor", "read", std::string(60000, ' ') + "true", {1500, 0, first});
    xbus_message reply{};
    reply.kind = XBUS_REPLY;
    reply.req_id = first;
    reply.body = const_cast<char*>("1");
    size_t len = 0;
    CHECK(xb_frame_encode_message_version(&reply, XBUS_PROTOCOL_VERSION, (uint8_t*)buf,
                                           sizeof buf, &len) == XBUS_OK);
    CHECK(write(peer, buf, len) == (ssize_t)len);
    pollfd input{peer, POLLIN, 0};
    CHECK(poll(&input, 1, 1000) == 1);
    auto start = Clock::now();
    CHECK(other.collect(other.group(60)).code() == XBUS_ERR_TIMEOUT);
    CHECK(Clock::now() - start < 600ms);
    CHECK(slow.collect(first).body() == "1");
    auto cancelled = slow.submit("sensor", "read", "2");
    CHECK(slow.cancel(cancelled));
    CHECK(slow.collect(cancelled).code() == XBUS_ERR_CANCELLED);
    auto notice = std::async(std::launch::async, [&]{ return slow.notify("sensor", "read", "3"); });
    CHECK(notice.wait_for(20ms) == std::future_status::timeout);
    // 对端恢复读取后应从原偏移继续写，后续通知也应完整送达。
    auto read_frame = [&] {
        std::string bytes(12, '\0');
        CHECK(recv(peer, bytes.data(), bytes.size(), MSG_WAITALL) == 12);
        size_t length = 0;
        for (int i = 8; i < 12; ++i) length = length * 256 + (unsigned char)bytes[i];
        CHECK(length > 12 && length <= XBUS_MAX_MESSAGE);
        bytes.resize(length);
        CHECK(recv(peer, bytes.data() + 12, length - 12, MSG_WAITALL) == (ssize_t)length - 12);
        return bytes;
    };
    CHECK(read_frame().find(std::string(60000, ' ') + "true") != std::string::npos);
    CHECK(read_frame().back() == '3');
    CHECK(notice.get().ok());
    CHECK(slow.cancel(next));
    slow.close();
}

static void exercise(xbus_broker* b, int peer) {
    Client link({"pair", "via-relay"}), caller({"pair", "caller"});
    Module idle("idle"), sensor("sensor"), relay("relay");
    idle.on("read", [](Request&) { return Result::failure(XBUS_ERR_INTERNAL); }).start();
    auto reply = JsonTemplate::compile({{"value", Field::String}});
    sensor.on("read", [](Request& r){ return Result::success(r.body()); })
          .on_native("write", [&](Request& r){ return r.reply_fields(reply, 0, r.body()); }).start();
    relay.on("read", [&](Request& r){ return link.call("sensor", "read", r.body()); }).start();
    CHECK(idle.module_id() == relay.module_id());
    CHECK(caller.call("relay", "read", "42").body() == "42");
    xbus_hot_station i{}, s{};
    CHECK(xbus_broker_hot_station(b, "idle", &i) == XBUS_OK);
    CHECK(xbus_broker_hot_station(b, "sensor", &s) == XBUS_OK);
    CHECK(!idle.activity().calls && !i.downstream && !s.upstream && s.incoming_routes);

    auto plan = JsonTemplate::compile({{"n", Field::Int}, {"s", Field::String}});
    auto read = link.bind("sensor", "read", plan);
    auto write = link.bind("sensor", "write", plan);
    for (int k = 0; k < 100; ++k) {
        CHECK(xbus_broker_set_json_cache_slots(b, k % 4) == XBUS_OK);
        std::string str(k % 8, 'x');
        auto expected = plan.build(k, str);
        CHECK(link.call_fields(read, 1000, k, str).body() == expected.view());
        auto t = link.submit_fields(write, {1000}, k, str);
        CHECK(link.collect(t).body() == reply.build(expected.view()).view());
        xbus_json_cache_stats cache{};
        CHECK(xbus_broker_json_cache_stats(b, "sensor", &cache) == XBUS_OK);
        CHECK(cache.budget == size_t(k % 4) && cache.prepared <= cache.budget);
        if (cache.budget) CHECK(cache.prepared && cache.hits && cache.end == cache.budget);
        else CHECK(!cache.templates && !cache.prepared);
    }
    backpressure(link, peer);
}

int main() {
    auto *a = xbus_broker_create(), *b = xbus_broker_create();
    CHECK(a && b);
    peers[0] = lifecycle_pair(b);
    peers[1] = lifecycle_pair(a);
    peers[2] = lifecycle_pair(b);
    peers[3] = lifecycle_pair(b);
    peers[4] = lifecycle_pair(a);
    std::thread la([&]{ xbus_broker_serve(a); }), lb([&]{ xbus_broker_serve(b); });
    int pair[2], cap = 4096;
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    CHECK(setsockopt(pair[0], SOL_SOCKET, SO_SNDBUF, &cap, sizeof cap) == 0);
    CHECK(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0);
    const char ack[] = "{\"xbus\":1,\"ok\":true,\"mid\":0,\"feat\":32}\n";
    CHECK(write(pair[1], ack, sizeof ack - 1) == sizeof ack - 1);
    peers[5] = pair[0];
    exercise(b, pair[1]);
    close(pair[1]);
    xbus_broker_stop(a);
    xbus_broker_stop(b);
    la.join();
    lb.join();
    xbus_broker_destroy(a);
    xbus_broker_destroy(b);
}

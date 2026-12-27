// 手动对比正文组装与同步 RPC。除建连使用 socketpair，均走当前 SDK 和 Broker。
#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>
#include <xiya/json/template.hpp>
#include <cJSON.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <thread>

using namespace xiya::json;
using namespace xiya::bus;
using Clock = std::chrono::steady_clock;
extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();
#define CHECK(x) do { if (!(x)) { std::fprintf(stderr, "line %d: %s\n", __LINE__, #x); std::abort(); } } while (0)

namespace {
struct Input {
    std::string id, name, pad;
    int seq, temp;
};

std::vector<Input> samples(int size, bool dynamic) {
    const char* names[] = {"line-A", "a\"b\\c", "tick\nrow", "测试字符", "\b\f\r\t", "\x01" "abc", "", "old\\new\""};
    std::vector<Input> rows;
    std::mt19937 rnd(42);
    for (int i = 0; i < 512; ++i) {
        char id[17];
        std::snprintf(id, sizeof(id), "%016llx", static_cast<unsigned long long>(i) * 11400714819323198485ull);
        std::string pad(size - 96, 'x');
        if (dynamic) {
            pad.resize(pad.size() - 16);
            for (auto& c : pad) c = static_cast<char>('a' + rnd() % 26);
            for (int k = 0; k < 16; ++k) pad[k * 241] = k % 2 ? '\\' : '"';
        }
        rows.push_back({id, names[i % 8], std::move(pad), int(rnd() % 1000000), int(rnd() % 4001) - 2000});
    }
    return rows;
}

struct Tree {
    cJSON* root = cJSON_CreateObject();
    cJSON *id, *seq, *temp, *name, *pad;
    explicit Tree(const Input& row) {
        cJSON_AddNumberToObject(root, "ok", 0);
        id = cJSON_AddStringToObject(root, "id", row.id.c_str());
        auto* data = cJSON_AddObjectToObject(root, "data");
        seq = cJSON_AddNumberToObject(data, "seq", row.seq);
        temp = cJSON_AddNumberToObject(data, "temp", row.temp);
        name = cJSON_AddStringToObject(data, "name", row.name.c_str());
        pad = cJSON_AddStringToObject(data, "pad", row.pad.c_str());
    }
    ~Tree() { cJSON_Delete(root); }
    void update(const Input& row, bool dynamic) {
        CHECK(cJSON_SetValuestring(id, row.id.c_str()));
        CHECK(cJSON_SetValuestring(name, row.name.c_str()));
        if (dynamic) CHECK(cJSON_SetValuestring(pad, row.pad.c_str()));
        cJSON_SetNumberValue(seq, row.seq);
        cJSON_SetNumberValue(temp, row.temp);
    }
    void print(char* out) { CHECK(cJSON_PrintPreallocated(root, out, 4608, 0)); }
};

void benchmark(xbus_broker* broker, Client& client, int size, bool dynamic) {
    auto rows = samples(size, dynamic);
    const auto plan = JsonTemplate::compile({
        {"ok", 0}, {"id", Field::String},
        {"data", {{"seq", Field::Int}, {"temp", Field::Int}, {"name", Field::String},
                  {"pad", dynamic ? JsonTemplate::Node(Field::String) : JsonTemplate::Node(rows.front().pad)}}}
    }, 4608);
    JsonBody buf(4608);
    auto build = [&](const Input& r) {
        if (dynamic) plan.build_into(buf, r.id, r.seq, r.temp, r.name, r.pad);
        else plan.build_into(buf, r.id, r.seq, r.temp, r.name);
    };
    Tree reuse(rows.front());
    char raw[4608];
    for (const auto& r : rows) {
        build(r);
        Tree(r).print(raw);
        CHECK(buf.view() == raw);
        reuse.update(r, dynamic);
        reuse.print(raw);
        CHECK(buf.view() == raw);
    }
    enum Method { Fresh, Reuse, Plan, Hot };
    std::array<Method, 4> order{Fresh, Reuse, Plan, Hot};
    std::mt19937 rng(2026);
    for (bool rpc : {false, true}) {
        const int count = rpc ? 3000 : size == 128 ? 200000 : 20000;
        for (int round = 0; round < 7; ++round) {
            std::shuffle(order.begin(), order.end(), rng);
            for (Method method : order) {
                if (method == Hot && !rpc) continue;
                CHECK(xbus_broker_set_hot_enabled(broker, method == Hot) == XBUS_OK);
                xbus_hot_stats before{}, after{};
                CHECK(xbus_broker_hot_stats(broker, &before) == XBUS_OK);
                std::size_t sum = 0;
                Clock::time_point start;
                for (int i = -count / 5; i < count; ++i) {
                    if (!i) start = Clock::now();
                    const auto& r = rows[static_cast<unsigned>(i) % rows.size()];
                    if (method == Fresh) Tree(r).print(raw);
                    if (method == Reuse) { reuse.update(r, dynamic); reuse.print(raw); }
                    if (method >= Plan) build(r);
                    std::string_view view = method >= Plan ? buf.view() : std::string_view(raw);
                    sum += view.size() + static_cast<unsigned char>(view[static_cast<unsigned>(i) % view.size()]);
                    if (rpc) {
                        auto rep = method >= Plan ? client.call("echo", "read", buf)
                                                  : client.call("echo", "read", raw);
                        CHECK(rep.ok() && rep.body() == view);
                    }
                }
                const auto ns = std::chrono::duration<double, std::nano>(Clock::now() - start).count() / count;
                CHECK(xbus_broker_hot_stats(broker, &after) == XBUS_OK);
                CHECK(method == Hot ? after.hits - before.hits >= static_cast<unsigned>(count)
                                    : after.hits == before.hits);
                std::printf("%s,%d,%d,%d,%s,%.2f,%zu\n", rpc ? "rpc" : "build", size, dynamic,
                            round, method == Fresh ? "fresh" : method == Reuse ? "reuse" : method == Hot ? "hot" : "plan", ns, sum);
            }
        }
    }
}
} // namespace

int main() {
    auto* broker = xbus_broker_create();
    CHECK(broker);
    lifecycle_prepare(broker);
    std::thread loop([&]{ xbus_broker_serve(broker); });
    Module echo("echo");
    echo.on("read", [](Request& r){ return Result::success(r.body()); }).start();
    Client client({"pair", "bench"});
    std::puts("case,bytes,dynamic,round,method,ns,checksum");
    benchmark(broker, client, 128, false);
    benchmark(broker, client, 4096, false);
    benchmark(broker, client, 4096, true);
    client.close();
    echo.stop();
    xbus_broker_stop(broker);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(broker);
}

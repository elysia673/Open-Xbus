// examples/xiya/discovery_test.cpp — search/read 独立自检 (UDP 信封 op 封闭为 {search,read})
#include <xiya/biz/xiya/discovery.hpp>

#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <thread>

using namespace xiya::biz::xiya::discovery;

static int bad = 0;

static void check(bool ok, const char* what) {
    if (ok) {
        std::printf("[discovery-test] ok   %s\n", what);
    } else {
        std::printf("[discovery-test] FAIL %s\n", what);
        ++bad;
    }
}

int main() {
    /* ---- 编解码 & 匹配 ---- */
    {
        std::string text = encode_request("search", "ali");
        check(!text.empty(), "encode search request");
        std::string op, device, err;
        check(decode_request(text, &op, &device, &err) && op == "search" && device == "ali",
              "decode search request");
    }
    {
        /* 封闭词表: 单播详情用 verb read (旧 systeminfo 已废) */
        std::string read_text = encode_request("read", "ali");
        check(!read_text.empty(), "encode read request");
        std::string op, device, err;
        check(decode_request(read_text, &op, &device, &err) && op == "read" && device == "ali",
              "decode read request");
    }
    check(device_matches("alice", "ali"), "device 前缀匹配");
    check(!device_matches("bob", "ali"), "device 不匹配");
    check(device_matches("alice", ""), "空 device 匹配全部");
    check(encode_request("bad", "").empty(), "非法 op 编码失败");

    device_info info;
    info.device = "alice";
    info.version = "1.0.0";
    info.port = 9000;
    info.ips = {"127.0.0.1"};
    info.modules = {"clock"};
    info.capabilities = {"read", "write"};
    {
        std::string text = encode_response(info);
        device_info parsed;
        int code = -1;
        std::string err;
        check(!text.empty(), "encode response");
        check(decode_response(text, &parsed, &code, &err) && parsed.device == "alice" &&
                  parsed.port == 9000 && parsed.modules.size() == 1,
              "decode response");
    }
    for (const char* invalid_port : {"-1", "65536", "1.5"}) {
        const std::string text =
            std::string("{\"status\":true,\"code\":0,\"data\":{\"device\":\"alice\",\"port\":") +
            invalid_port + "}}";
        device_info parsed;
        int code = -1;
        std::string err;
        check(!decode_response(text, &parsed, &code, &err),
              (std::string("非法端口被拒绝: ") + invalid_port).c_str());
    }

    /* ---- 服务端 + 单播 read ---- */
    discovery_server server(info, 7799);
    check(server.start(), "server start");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    search_client client(500);
    client.set_port(server.port());

    {
        xiya::biz::xiya::discovery::query q;
        q.op = "search";
        q.device = "ali";
        q.port = server.port();
        q.timeout_ms = 500;
        std::string json, err;
        check(xiya::biz::xiya::discovery::query_json(q, &json, &err), "query_json search");
        check(json.find("\"device\":\"alice\"") != std::string::npos &&
                  json.find("\"address\":") != std::string::npos &&
                  json.find("\"port\":9000") != std::string::npos,
              "query_json search 字段");
        q.op = "read";
        q.address = "127.0.0.1";
        check(xiya::biz::xiya::discovery::query_json(q, &json, &err), "query_json read");
        check(json.find("\"version\":\"1.0.0\"") != std::string::npos,
              "query_json read 字段");
    }

    try {
        device_info got = client.systeminfo("127.0.0.1", "ali");
        check(got.device == "alice" && got.port == 9000 && got.version == "1.0.0",
              "udp read 命中");
        check(got.modules.size() == 1 && got.modules[0] == "clock", "udp read modules");
        check(got.capabilities.size() == 2, "udp read capabilities");
    } catch (const std::exception& e) {
        std::printf("[discovery-test] FAIL udp read: %s\n", e.what());
        ++bad;
    }

    try {
        (void)client.systeminfo("127.0.0.1", "bob");
        check(false, "device 不匹配不应回复");
    } catch (const std::exception&) {
        check(true, "device 不匹配不应回复");
    }

    /* ---- 广播 search ---- */
    {
        std::vector<reply> found = client.search("ali");
        check(!found.empty(), "search 广播收到回复");
        if (!found.empty()) {
            check(found.front().from == "127.0.0.1" || !found.front().from.empty(), "search 带来源 IP");
            check(found.front().info.device == "alice", "search 返回 device");
        }
    }

    server.stop();
    check(true, "server stop");

    if (bad == 0) {
        std::printf("[discovery-test] ALL PASS\n");
        return 0;
    }
    std::printf("[discovery-test] FAILED bad=%d\n", bad);
    return 1;
}

// examples/xiya/server_device_test.cpp — Device 模块单步测试
#include <xiya/biz/xiya/discovery.hpp>
#include <xiya/biz/xiya/device.hpp>
#include <xiya/bus/bus.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <pthread.h>
#include <stdexcept>
#include <thread>

using namespace xiya::biz::xiya;

static int bad = 0;

static void check(bool ok, const char* what) {
    if (ok) {
        std::printf("[server-device-test] ok   %s\n", what);
    } else {
        std::printf("[server-device-test] FAIL %s\n", what);
        ++bad;
    }
}

static int echo_like(xbus_request* r) {
    xbus_request_set_body(r, "{}");
    return 0;
}

static void* serve_th(void* a) {
    xbus_broker_serve(static_cast<xbus_broker*>(a));
    return nullptr;
}

int main() {
    Device::config cfg;
    cfg.device = "alice";
    cfg.version = "1.0.0";
    cfg.http_port = 9000;
    cfg.udp_port = 7799;
    cfg.modules = {"clock", "motor"};
    cfg.capabilities = {"read", "write", "start", "stop"};

    Device server(cfg);
    check(!server.running(), "初始未启动");
    check(server.start(), "start");
    check(server.running(), "running()");
    check(server.udp_port() == 7799, "udp 端口");

    discovery::search_client client(500);
    client.set_port(server.udp_port());

    check(!server.set_modules({"x"}), "运行中拒绝改 modules");
    check(!server.set_http_port(1), "运行中拒绝改 http_port");

    try {
        /* discovery UDP 的 read (旧 systeminfo): C++ 方法名保留, wire op 已是 read */
        discovery::device_info info = client.systeminfo("127.0.0.1", "ali");
        check(info.device == "alice", "udp read device");
        check(info.version == "1.0.0", "udp read version");
        check(info.port == 9000, "udp read http_port");
        check(info.modules.size() == 2 && info.modules[0] == "clock", "udp read modules");
        check(info.capabilities.size() == 4, "udp read capabilities");
        check(!info.ips.empty(), "udp read ips");
    } catch (const std::exception& e) {
        std::printf("[server-device-test] FAIL udp read: %s\n", e.what());
        ++bad;
    }

    {
        std::vector<discovery::reply> found = client.search("ali");
        check(found.size() == 1, "search 按设备去重后一台");
        if (!found.empty()) {
            check(found.front().info.device == "alice", "search device");
            check(found.front().info.port == 9000, "search http_port");
            check(!found.front().from.empty(), "search from");
        }
    }

    {
        std::vector<discovery::reply> none = client.search("bob");
        check(none.empty(), "search 不匹配不回复");
    }

    try {
        (void)client.systeminfo("127.0.0.1", "bob");
        check(false, "udp read 不匹配不回复");
    } catch (const std::exception&) {
        check(true, "udp read 不匹配不回复");
    }

    /* query_json 的 search 行里 port 必须是数字, 与 encode_response/encode_info 一致 */
    {
        std::string json;
        std::string err;
        discovery::query q;
        q.op = "search";
        q.device = "ali";
        q.port = 7799;
        q.timeout_ms = 1500;
        const bool okq = discovery::query_json(q, &json, &err);
        check(okq && json.find("\"port\":9000") != std::string::npos,
              "search NDJSON 的 port 是数字 (与 wire 形态一致)");
    }

    server.stop();
    check(!server.running(), "stop 后 running()=false");
    {
        std::vector<discovery::reply> none = client.search("ali");
        check(none.empty(), "stop 后不再回复");
    }

    /* 允许 stop 后重新改配置并再启动 */
    check(server.set_modules({"clock"}), "stop 后改 modules");
    check(server.set_http_port(9001), "stop 后改 http_port");
    check(server.start(), "再次 start");
    try {
        discovery::device_info info = client.systeminfo("127.0.0.1", "alice");
        check(info.port == 9001 && info.modules.size() == 1, "重启后配置生效");
    } catch (const std::exception& e) {
        std::printf("[server-device-test] FAIL restart: %s\n", e.what());
        ++bad;
    }
    server.stop();

    /* ---- 总线面: 同一份设备数据也能经总线 read 读到 (结束双事实来源) ---- */
    {
        const char* bsock = "/tmp/xbus_dev_test.sock";
        xbus_broker* b = xbus_broker_create();
        pthread_t tid{};
        xbus_channel* cli = nullptr;
        std::remove(bsock);
        check(b != nullptr && xbus_broker_listen(b, bsock) == XBUS_OK, "bus: broker listen");
        pthread_create(&tid, nullptr, serve_th, b);
        /* 条件等待而不是固定 sleep: listen() 之后 connect 就能成功 (backlog 已建),
         * 但只有 serve 线程真的 accept 并完成握手才说明总线可用。并行门禁下 80ms
         * 的固定等待会被负载击穿, 表现为 attach/open 偶发失败。 */
        {
            xbus_channel* probe = nullptr;
            bool serving = false;
            for (int i = 0; i < 150 && !serving; ++i) {
                if (xbus_client_open(bsock, "devprobe", &probe) == XBUS_OK && probe != nullptr) {
                    serving = true;
                    xbus_channel_close(probe);
                } else {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
            }
            check(serving, "bus: serve 线程已就绪");
        }

        Device dev(Device::config{"carol", "2.0.0", 9100, 7801, {"clock"}, {"read"}});
        check(dev.attach_to_bus(b, bsock), "bus: attach_to_bus 成功");
        check(!dev.attach_to_bus(b, bsock), "bus: 重复 attach 被拒");
        check(dev.attached_to_bus(), "bus: attached_to_bus()=true");
        check(dev.bus_module_id() != 0, "bus: device 有 broker 分配的 mid");
        check(xbus_client_open(bsock, "devcli", &cli) == XBUS_OK && cli != nullptr,
              "bus: client open");

        if (cli != nullptr) {
            auto call = [cli](const char* op, const char* body, xbus_message* rep) {
                xbus_message req;
                xbus_code rc;
                xbus_message_init(&req);
                xbus_message_init(rep);
                rc = xbus_message_request(&req, "device", op, body);
                if (rc == XBUS_OK) rc = xbus_channel_call(cli, &req, 2000, rep);
                xbus_message_free(&req);
                return rc;
            };
            {
                xbus_message req, rep;
                xbus_message_init(&req);
                xbus_message_init(&rep);
                const std::string body = "{\"target\":\"module\",\"name\":\"device\"}";
                /* ops 表精确等于 ["read","execute.info"], 顺序即 method_id */
                check(xbus_message_request(&req, "bus", "read", body.c_str()) == XBUS_OK &&
                          xbus_channel_call(cli, &req, 2000, &rep) == XBUS_OK &&
                          rep.error_code == 0 && rep.body != nullptr &&
                          strstr(rep.body, "\"mid\":") != nullptr &&
                          strstr(rep.body, "\"verbs\":1028") != nullptr &&
                          strstr(rep.body, "\"ops\":[\"read\",\"execute.info\"]") != nullptr,
                      "bus: device 的 ops 表可在 bus.read{target:module} 内省");
                xbus_message_free(&req);
                xbus_message_free(&rep);
            }
            {
                /* 数值寻址: device mid + method_id=1 (read), 不靠字符串 */
                xbus_message req, rep;
                xbus_message_init(&req);
                xbus_message_init(&rep);
                check(xbus_message_request(&req, "device", "read", R"({"v":1})") == XBUS_OK,
                      "bus: 数值寻址请求构造");
                req.dst_id = dev.bus_module_id();
                req.method_id = 1;
                check(xbus_channel_call(cli, &req, 2000, &rep) == XBUS_OK && rep.error_code == 0 &&
                          rep.body != nullptr && strstr(rep.body, "\"device\":\"carol\"") != nullptr,
                      "bus: dst_id + method_id=1 走数值寻址");
                xbus_message_free(&req);
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
                check(call("read", R"({"v":1})", &rep) == XBUS_OK && rep.error_code == 0,
                      "bus: device.read 成功");
                check(rep.body != nullptr && strstr(rep.body, "\"device\":\"carol\"") != nullptr &&
                          strstr(rep.body, "\"port\":9100") != nullptr,
                      "bus: read 内容与 config 一致");
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
#if defined(__linux__)
                check(call("execute.info", R"({"v":1})", &rep) == XBUS_OK && rep.error_code == 0 &&
                          rep.body != nullptr && strstr(rep.body, "\"hostname\":\"") != nullptr &&
                          strstr(rep.body, "\"os_version\":\"") != nullptr &&
                          strstr(rep.body, "\"kernel_version\":\"") != nullptr &&
                          strstr(rep.body, "\"architecture\":\"") != nullptr &&
                          strstr(rep.body, "\"memory_display\":\"") != nullptr &&
                          strstr(rep.body, "\"disk_display\":\"") != nullptr &&
                          strstr(rep.body, "\"memory_percent\":") != nullptr &&
                          strstr(rep.body, "\"memory_used_bytes\":") != nullptr &&
                          strstr(rep.body, "\"memory_total_bytes\":") != nullptr &&
                          strstr(rep.body, "\"disk_percent\":") != nullptr &&
                          strstr(rep.body, "\"disk_used_bytes\":") != nullptr &&
                          strstr(rep.body, "\"disk_total_bytes\":") != nullptr,
                      "bus: execute.info 返回系统信息、用量摘要和原始数值");
#else
                check(call("execute.info", R"({"v":1})", &rep) == XBUS_OK &&
                          rep.error_code == XBUS_ERR_UNAVAILABLE,
                      "bus: 非 Linux 的 execute.info 返回 UNAVAILABLE");
#endif
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
                check(call("read", "{}", &rep) == XBUS_OK &&
                          rep.error_code == XBUS_ERR_INVALID_ARG,
                      "bus: 缺 body.v -> INVALID_ARG");
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
                check(call("read", R"({"v":2})", &rep) == XBUS_OK &&
                          rep.error_code == XBUS_ERR_NOT_SUPPORTED,
                      "bus: 未注册版本 -> NOT_SUPPORTED");
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
                check(call("search", R"({"v":1,"device":"car"})", &rep) == XBUS_OK &&
                          rep.error_code == XBUS_ERR_NOT_SUPPORTED,
                      "bus: device.search 已移除");
                xbus_message_free(&rep);
            }
            {
                xbus_message rep;
                check(call("nosuch", "{}", &rep) == XBUS_OK &&
                          rep.error_code == XBUS_ERR_NOT_SUPPORTED,
                      "bus: 未知 op 回 NOT_SUPPORTED");
                xbus_message_free(&rep);
            }
            /* UDP 面与总线面读同一份 config */
            check(dev.start(), "bus: UDP discovery start");
            {
                discovery::search_client c2(1500);
                c2.set_port(7801);
                discovery::device_info ui = c2.systeminfo("127.0.0.1", "carol");
                xbus_message rep;
                check(call("read", R"({"v":1})", &rep) == XBUS_OK, "bus: 两面同读");
                check(ui.port == 9100 && rep.body != nullptr &&
                          strstr(rep.body, "\"port\":9100") != nullptr,
                      "bus: UDP 面与总线面同源 (port 一致)");
                xbus_message_free(&rep);
            }
        }
        /* 活注册表: 之后新注册的模块应立即出现在 discovery 宣告里 */
        {
            xbus_module em = XBUS_MODULE_INIT;
            xbus_channel *ech = nullptr;
            em.name = "extra1";
            em.handler = echo_like;
            em.user = nullptr;
            check(xbus_module_open(bsock, &em, &ech) == XBUS_OK, "bus: 额外模块注册");
            {
                discovery::device_info li = dev.info();
                bool has_extra = false, has_device = false;
                for (const std::string& mn : li.modules) {
                    if (mn == "extra1") has_extra = true;
                    if (mn == "device") has_device = true;
                }
                check(has_extra && has_device,
                      "bus: discovery 宣告活注册表 (含后注册的 extra1 与 device)");
            }
            if (ech != nullptr) xbus_channel_close(ech);
        }
        /* REGISTER 之后 UDP 广播也要反映活注册表 (旧实现是 start() 时的静态快照) */
        {
            xbus_module em2 = XBUS_MODULE_INIT;
            xbus_channel *ech2 = nullptr;
            em2.name = "extra2";
            em2.handler = echo_like;
            em2.user = nullptr;
            check(xbus_module_open(bsock, &em2, &ech2) == XBUS_OK, "bus: extra2 注册 (start 之后)");
            discovery::search_client c3(1500);
            c3.set_port(7801);
            bool udp_live = false;
            try {
                discovery::device_info ui = c3.systeminfo("127.0.0.1", "carol");
                for (const std::string& mn : ui.modules) {
                    if (mn == "extra2") udp_live = true;
                }
            } catch (const std::exception& e) {
                std::printf("[server-device-test] udp live: %s\n", e.what());
            }
            check(udp_live, "bus: UDP 应答反映 start 之后注册的模块 (活 provider, 非静态快照)");
            if (ech2 != nullptr) xbus_channel_close(ech2);
        }
        dev.stop(); /* 注销模块 + 停 UDP */
        check(!dev.attached_to_bus(), "bus: stop 后已注销");
        check(dev.bus_module_id() == 0, "bus: stop 后 mid 清零");
        {
            /* 脱离后 info() 只报静态 config: 旧实现 stop() 不清 bus_b, 这里仍会合并
             * 活注册表 (broker 若先析构则是悬空指针) */
            const discovery::device_info si = dev.info();
            check(si.modules.size() == 1 && si.modules[0] == "clock",
                  "stop: 脱离后 info() 只报静态 config (不再摸活注册表)");
        }
        if (cli != nullptr) {
            xbus_message req;
            xbus_message rep;
            int ecode = 0;
            bool got = false;
            /* 路由错误在 rep.error_code 里 (call 本身返回传输码); 注销摘表有几毫秒窗口 */
            for (int i = 0; i < 50 && !got; ++i) {
                xbus_message_init(&req);
                xbus_message_init(&rep);
                xbus_message_request(&req, "device", "read", R"({"v":1})");
                if (xbus_channel_call(cli, &req, 500, &rep) == XBUS_OK) {
                    ecode = rep.error_code;
                    got = (ecode == XBUS_ERR_NO_TARGET);
                }
                xbus_message_free(&req);
                xbus_message_free(&rep);
                if (!got) std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            check(got, "bus: 注销后 device 模块不可达 (NO_TARGET)");
            xbus_channel_close(cli);
        }
        xbus_broker_stop(b);
        pthread_join(tid, nullptr);
        xbus_broker_destroy(b);
    }

    if (bad == 0) {
        std::printf("[server-device-test] ALL PASS\n");
        return 0;
    }
    std::printf("[server-device-test] FAILED bad=%d\n", bad);
    return 1;
}

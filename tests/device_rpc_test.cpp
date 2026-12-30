#include <xiya/biz/xiya/device.hpp>
#include <xiya/bus/client.hpp>
#include <cJSON.h>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>

extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_cleanup();
#define CHECK(expr) do { if (!(expr)) { std::fprintf(stderr, "%d: %s\n", __LINE__, #expr); std::abort(); } } while (0)

int main(int argc, char** argv) {
    CHECK(argc == 2);
    auto* broker = xbus_broker_create();
    CHECK(broker);
    lifecycle_prepare(broker);
    std::thread loop(xbus_broker_serve, broker);
    {
        xiya::biz::xiya::Device device;
        std::string error;
        device.configure({{"file", argv[1]}, {"discovery", "false"}}, &error);
        CHECK(error.empty());
        device.attach_broker(broker);
        device.set_probe_source("health-check");
        device.open("pair");
        CHECK(device.attached_to_bus() && device.running() && !device.udp_port());
        {
            xiya::bus::Client probe({"pair", "health-check"});
            CHECK(probe.call("device", "read", R"({"v":1})").ok());
            CHECK(device.activity().calls == 0);
        }
        xiya::bus::Client client({"pair", "reader"});
        auto result = client.call("device", "read", R"({"v":1})");
        CHECK(result.ok());
        CHECK(device.activity().calls == 1);
        std::unique_ptr<cJSON, decltype(&cJSON_Delete)> root(cJSON_Parse(result.body().c_str()), cJSON_Delete);
        CHECK(cJSON_IsObject(root.get()));
        auto field = [&](const char* key) { return cJSON_GetObjectItemCaseSensitive(root.get(), key); };
        CHECK(cJSON_IsString(field("device")) && std::string(field("device")->valuestring) == "demo-01");
        CHECK(cJSON_IsNumber(field("discovery_port")) && field("discovery_port")->valueint == 0);
        CHECK(cJSON_IsArray(field("modules")));
        CHECK(client.call("device", "read", "{}").code() == XBUS_ERR_INVALID_ARG);
        CHECK(client.call("device", "read", R"({"v":2})").code() == XBUS_ERR_NOT_SUPPORTED);
        auto system = client.call("device", "read.system", R"({"v":1})");
#if defined(__linux__)
        CHECK(system.ok() && system.body().find("\"hostname\"") != std::string::npos);
#else
        CHECK(system.code() == XBUS_ERR_UNAVAILABLE);
#endif
        client.close();
        device.close();
    }
    xbus_broker_stop(broker);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(broker);
}

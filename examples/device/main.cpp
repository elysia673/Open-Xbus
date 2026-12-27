#include <xiya/biz/xiya/device.hpp>
#include <xiya/bus/bus.h>
#include <iostream>
#include <memory>
#include <pthread.h>
#include <signal.h>
#include <string>
#include <thread>

int main(int argc, char** argv) try {
    if ((argc != 3 && argc != 4) || (argc == 4 && std::string(argv[3]) != "--discover")) {
        std::cerr << "Usage: xbus-device SOCKET DEVICE.json [--discover]\n";
        return 2;
    }
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &signals, nullptr)) return 1;

    std::unique_ptr<xbus_broker, decltype(&xbus_broker_destroy)> broker(
        xbus_broker_create(), xbus_broker_destroy);
    if (!broker) return 1;
    xiya::biz::xiya::Device device;
    std::string error;
    device.configure({{"file", argv[2]}, {"discovery", argc == 4 ? "true" : "false"}}, &error);
    if (!error.empty()) {
        std::cerr << error << '\n';
        return 1;
    }
    device.attach_broker(broker.get());
    const auto rc = xbus_broker_listen(broker.get(), argv[1]);
    if (rc != XBUS_OK) {
        std::cerr << "Cannot listen on " << argv[1] << ": " << xbus_code_text(rc) << '\n';
        return 1;
    }

    std::thread loop(xbus_broker_serve, broker.get());
    int result = 0;
    try {
        device.open(argv[1]);
        std::cout << "Device ready on " << argv[1] << ", discovery port " << device.udp_port() << std::endl;
        int signal = 0;
        if (sigwait(&signals, &signal)) result = 1;
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        result = 1;
    }
    device.close();
    xbus_broker_stop(broker.get());
    loop.join();
    return result;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

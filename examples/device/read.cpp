#include <xiya/bus/client.hpp>
#include <iostream>

int main(int argc, char** argv) try {
    if (argc < 2 || argc > 4) {
        std::cerr << "Usage: xbus-read SOCKET [OP [MODULE]]\n";
        return 2;
    }
    xiya::bus::Client client({argv[1], "device-reader"});
    auto result = client.call(argc == 4 ? argv[3] : "device", argc >= 3 ? argv[2] : "read", R"({"v":1})");
    if (!result.ok()) {
        std::cerr << result.message() << '\n';
        return 1;
    }
    std::cout << result.body() << '\n';
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

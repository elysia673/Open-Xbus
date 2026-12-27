#include <xiya/bus/async.hpp>
#include <xiya/json/template.hpp>
#include <iostream>

int main(int argc, char** argv) try {
    using namespace xiya::json;
    const auto message = JsonTemplate::compile({
        {"seq", Field::Int}, {"data", {{"text", Field::String}}}
    });
    xiya::bus::AsyncClient client;
    JsonBody body(256);
    for (int i = 1; i < argc; ++i) {
        message.build_into(body, i, argv[i]);
        const auto reply = client.collect(client.submit("echo", "read", body));
        if (!reply.ok()) {
            std::cerr << reply.message() << '\n';
            return 1;
        }
        if (reply.body() != body.view()) return 2;
        std::cout << reply.body() << '\n';
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

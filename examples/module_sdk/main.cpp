#include <xiya/bus/module_runner.hpp>

class Echo final : public xiya::bus::ModuleService {
public:
    const char* name() const override { return "echo"; }

private:
    std::string module_version() const override { return "1.0.0"; }
    std::string contract_json() const override {
        return R"({"read":{"description":"Return the request body unchanged"}})";
    }

    void on_bind(Endpoint& bus) override {
        bus.on("read", [](Request& request) {
            return xiya::bus::Result::success(request.body());
        });
    }
};

int main(int argc, char** argv) {
    Echo echo;
    return xiya::bus::ModuleRunner::run(echo, argc, argv);
}

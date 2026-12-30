#include <xiya/bus/module_runner.hpp>

#include "facade_common.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <system_error>
#include <thread>
#include <unistd.h>

namespace xiya::bus {
namespace {
static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> stopping{false};
std::atomic_flag running = ATOMIC_FLAG_INIT;
void request_stop(int) { stopping.store(true, std::memory_order_relaxed); }

struct Signal {
    int number;
    struct sigaction previous{};
    Signal(int n, void (*handler)(int)) : number(n) {
        struct sigaction action{};
        action.sa_handler = handler;
        sigemptyset(&action.sa_mask);
        action.sa_flags = SA_RESTART;
        if (sigaction(n, &action, &previous))
            throw std::system_error(errno, std::generic_category(), "sigaction");
    }
    ~Signal() { sigaction(number, &previous, nullptr); }
};

// 监督模式下 stdout 原本是就绪管道。先分离管道，避免业务初始化日志冒充就绪字节。
struct ReadyPipe {
    int fd = -1;
    explicit ReadyPipe(bool supervised) {
        if (!supervised) return;
        fd = fcntl(STDOUT_FILENO, F_DUPFD_CLOEXEC, 3);
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "ready pipe");
        if (dup2(STDERR_FILENO, STDOUT_FILENO) < 0) {
            const int code = errno;
            close(fd);
            throw std::system_error(code, std::generic_category(), "redirect stdout");
        }
    }
    void ready() const {
        if (fd < 0) return;
        ssize_t n;
        do { n = write(fd, "R", 1); } while (n < 0 && errno == EINTR);
        if (n != 1) throw std::system_error(errno, std::generic_category(), "send ready");
    }
    ~ReadyPipe() {
        if (fd < 0) return;
        std::fflush(stdout);
        dup2(fd, STDOUT_FILENO);
        close(fd);
    }
};
} // namespace

int ModuleRunner::run(ModuleService& service, int argc, char* argv[]) {
    return run(service, argc, argv, {});
}

int ModuleRunner::run(ModuleService& service, int argc, char* argv[], const std::function<void()>& observe) {
    if (argc < 1 || argc > 4 || !argv || !argv[0] || (argc > 1 && !argv[1]) ||
        (argc >= 3 && !argv[2]) || (argc == 4 && !argv[3])) return 2;
    const char* slash = std::strrchr(argv[0], '/');
    const char* program = slash ? slash + 1 : argv[0];
    const bool supervised = argc >= 3 && std::strcmp(argv[1], "--supervised") == 0 && *argv[2];
    const bool help = argc == 2 && std::strcmp(argv[1], "--help") == 0;
    if (help || (argc >= 3 && !supervised) || (argc == 2 && (!*argv[1] || argv[1][0] == '-'))) {
        std::fprintf(help ? stdout : stderr, "Usage: %s [socket-path]\nDefault: XIYA_SOCKET or /tmp/xiya.sock\n", program);
        return help ? 0 : 2;
    }
    if (argc == 4 && (!*argv[3] || !service.name() || std::strcmp(service.name(), argv[3]))) {
        std::fprintf(stderr, "%s: package module name mismatch, expected %s\n", program, argv[3]);
        return 2;
    }
    if (service.state() != Module::State::Stopped || running.test_and_set()) return 1;
    struct Release { ~Release() { running.clear(); } } release;
    stopping = false;
    const auto path = facade::socket_path_or_default(supervised ? argv[2] : argc > 1 ? argv[1] : "");
    try {
        Signal ignore(SIGPIPE, SIG_IGN), interrupt(SIGINT, request_stop), terminate(SIGTERM, request_stop);
        ReadyPipe pipe(supervised);
        struct Cleanup {
            ModuleService& service;
            ~Cleanup() { service.close(); }
        } cleanup{service};
        service.open(path.c_str());
        if (stopping) return 0;
        if (service.state() != Module::State::Ready) throw error(XBUS_ERR_NOT_READY);
        pipe.ready();
        std::fprintf(stderr, "%s: registered on %s (mid=%u)\n", program, path.c_str(), service.module_id());
        while (!stopping && service.valid()) {
            if (observe) observe();
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        if (stopping) return 0;
        std::fprintf(stderr, "%s: lost connection to %s\n", program, path.c_str());
    } catch (const error& e) {
        std::fprintf(stderr, "%s: %s (%d) on %s\n", program, e.what(), e.code(), path.c_str());
        if (e.code() == XBUS_ERR_NAME_TAKEN) {
            std::fprintf(stderr, "Disable the built-in module or stop the other instance first.\n");
            return 2;
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "%s: %s\n", program, e.what());
    } catch (...) {
        std::fprintf(stderr, "%s: module startup failed\n", program);
    }
    return 1;
}

} // namespace xiya::bus

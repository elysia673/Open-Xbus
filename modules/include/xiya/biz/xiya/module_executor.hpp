#pragma once

#include <xiya/bus/module.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace xiya::biz::xiya {

struct ModuleExecution {
    enum class Mode { Inline, Shared, Local };
    Mode mode = Mode::Inline;
    bool shared() const noexcept { return mode == Mode::Shared; }
    bool local() const noexcept { return mode == Mode::Local; }
    unsigned concurrency = 1;
    unsigned queue_capacity = 64;
};

class ModuleExecutor final {
public:
    struct Options {
        unsigned workers = 4;
        unsigned queue_capacity = 1024;
        bool operator==(const Options& other) const noexcept {
            return workers == other.workers && queue_capacity == other.queue_capacity;
        }
    };
    static constexpr unsigned max_workers = 256;
    static constexpr unsigned max_queue = 65536;
    struct Stats {
        std::size_t active = 0, queued = 0;
        std::uint64_t completed = 0, rejected = 0, expired = 0, cancelled = 0;
    };
    class Queue : public ::xiya::bus::Module::Executor {
    public:
        virtual Stats stats() const = 0;
    };

    explicit ModuleExecutor(Options options);
    ~ModuleExecutor();
    ModuleExecutor(const ModuleExecutor&) = delete;
    ModuleExecutor& operator=(const ModuleExecutor&) = delete;
    std::shared_ptr<Queue> make_queue(const ModuleExecution& execution);
    Stats stats() const;
    Options options() const noexcept;

private:
    struct Pool;
    struct Lane;
    std::shared_ptr<Pool> pool_;
};

} // namespace xiya::biz::xiya

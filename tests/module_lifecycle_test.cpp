#include <xiya/bus/bus.hpp>
#include <xiya/bus/module.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <sys/socket.h>
#include <thread>

using namespace xiya::bus;
using namespace std::chrono_literals;
using State = Module::State;
extern "C" void lifecycle_prepare(xbus_broker*);
extern "C" void lifecycle_fail_next();
extern "C" int lifecycle_connections();
extern "C" void lifecycle_cleanup();

#define CHECK(expr) do { if (!(expr)) { \
    std::fprintf(stderr, "line %d: %s\n", __LINE__, #expr); std::abort(); \
} } while (0)

template<typename F>
void wait_for(F predicate) {
    auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!predicate()) {
        CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::sleep_for(1ms);
    }
}

int main(int argc, char** argv) {
    auto* broker = xbus_broker_create();
    CHECK(broker);
    if (argc > 1) CHECK(xbus_broker_set_reactors(broker, std::atoi(argv[1])) == XBUS_OK);
    lifecycle_prepare(broker);
    std::thread loop([&] { xbus_broker_serve(broker); });
    Client client({"pair", "caller"});
    auto ok = [](Request&) { return Result::success("{}"); };
    {
        std::string order;
        Module::Options opts;
        opts.on_start = [&] { order += 'A'; throw std::runtime_error("setup"); };
        opts.on_stopping = [&] { order += 'B'; };
        opts.on_stop = [&] { order += 'C'; };
        Module broken("broken", opts);
        broken.on("read", ok);
        lifecycle_fail_next();
        try { broken.start(); CHECK(false); }
        catch (const error& e) { CHECK(e.code() == XBUS_ERR_UNAVAILABLE); }
        CHECK(order.empty());
        try { broken.start(); CHECK(false); }
        catch (const std::runtime_error& e) { CHECK(std::string(e.what()) == "setup"); }
        broken.stop();
        CHECK(order == "ABC" && broken.state() == State::Stopped);

        Module* owner = nullptr;
        opts.on_start = [&] { owner->stop(); };
        Module cancelled("cancelled", opts);
        owner = &cancelled;
        cancelled.on("read", ok);
        try { cancelled.start(); CHECK(false); }
        catch (const error& e) { CHECK(e.code() == XBUS_ERR_CLOSED); }
        CHECK(order == "ABCBC" && !cancelled.running());
    }
    {
        int starts = 0, stops = 0, retries = 0;
        Module::Options opts;
        opts.ready_gate = true;
        opts.on_start = [&] { ++starts; };
        opts.on_reconnect = [&] { ++retries; };
        opts.on_stop = [&] { ++stops; };
        Module m("manual", opts);
        std::promise<DeferredReply> token;
        m.on("read", ok).on("execute", [&](Request& r) {
            token.set_value(r.defer());
            return Result::success();
        }).on("execute.fail", [](Request& r) -> Result {
            (void)r.defer();
            throw error(XBUS_ERR_INVALID_ARG);
        }).on("stop", [&](Request& r) {
            CHECK(r.notification());
            m.stop();
            return Result::success();
        });
        m.start();
        CHECK(m.state() == State::Registered && m.module_id());
        CHECK(client.call(m.name(), "state").code() == XBUS_ERR_NOT_READY);
        m.ready();
        wait_for([&] { return client.call(m.name(), "read").ok(); });
        CHECK(client.call(m.name(), "execute.fail").code() == XBUS_ERR_INVALID_ARG);
        auto call = [&] { return client.call(m.name(), "execute", "{}", 2000); };
        auto pending = std::async(std::launch::async, call);
        auto ticket = token.get_future().get();
        auto copy = ticket;
        CHECK(ticket.send(Result::success("{}")) == XBUS_OK);
        CHECK(copy.send(Result::success()) == XBUS_ERR_INVALID_STATE);
        CHECK(pending.get().body() == "{}");

        token = std::promise<DeferredReply>();
        pending = std::async(std::launch::async, call);
        auto stale = token.get_future().get();
        CHECK(!shutdown(xbus_channel_fd(m.raw()), SHUT_RDWR));
        wait_for([&] { return m.state() == State::Disconnected; });
        CHECK(!pending.get().ok() && !m.raw() && !m.module_id());
        lifecycle_fail_next();
        try { m.start(); CHECK(false); }
        catch (const error& e) { CHECK(e.code() == XBUS_ERR_UNAVAILABLE); }
        m.start();
        CHECK(m.state() == State::Ready && starts == 1 && stops == 0 && retries == 1);
        CHECK(m.activity().reconnects == 1 && m.activity().failures == 1);
        CHECK(stale.send(Result::success()) == XBUS_ERR_CLOSED);
        CHECK(client.call(m.name(), "read").ok());
        CHECK(client.notify(m.name(), "stop").ok());
        wait_for([&] { return m.state() == State::Stopped; });
        m.stop();
        CHECK(stops == 1);
        m.start();
        CHECK(m.state() == State::Registered);
        std::thread a([&] { m.stop(); });
        std::thread b([&] { m.stop(); });
        a.join();
        b.join();
        CHECK(starts == 2 && stops == 2 && !m.running());
    }
    {
        std::atomic<int> stops{0};
        Module::Options opts;
        opts.reconnect_ms = 10;
        opts.on_stop = [&] { ++stops; };
        Module m("automatic", opts);
        m.on("read", ok).start();
        const int before = lifecycle_connections();
        lifecycle_fail_next();
        CHECK(!shutdown(xbus_channel_fd(m.raw()), SHUT_RDWR));
        wait_for([&] { return lifecycle_connections() > before && m.running(); });
        CHECK(client.call(m.name(), "read").ok());
        CHECK(m.activity().reconnects == 1 && m.activity().calls == 1);
        Module replacement("replacement");
        replacement.on("read", ok).start();
        m = std::move(replacement);
        CHECK(stops == 1 && !replacement.running() && m.running());
    }
    {
        std::atomic<bool> entered{false}, left{false}, drained{false};
        Module::Options opts;
        opts.on_stop = [&] { drained = left.load(); };
        Module m("streaming", opts);
        m.on_stream("read", [&](Request&, StreamView& stream) {
            entered = true;
            char byte;
            try { stream.read(&byte, 1); } catch (const error&) {}
            left = true;
            return 0;
        }).start();
        auto stream = client.stream(m.name(), "read");
        wait_for([&] { return entered.load(); });
        CHECK(m.activity().active_streams == 1);
        m.stop();
        CHECK(drained && m.activity().active_streams == 0);
    }
    client.close();
    xbus_broker_stop(broker);
    loop.join();
    lifecycle_cleanup();
    xbus_broker_destroy(broker);
}

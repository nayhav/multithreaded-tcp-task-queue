#include "cli.hpp"
#include "protocol.hpp"
#include "task_queue.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <csignal>
#endif

#include <condition_variable>
#include <deque>
#include <iostream>
#include <system_error>
#include <thread>
#include <vector>

namespace {

using namespace std::chrono_literals;

static_assert(std::atomic<bool>::is_always_lock_free);
std::atomic<bool> stop_requested{false};

#ifdef _WIN32
BOOL WINAPI console_handler(DWORD event) {
    if (event == CTRL_C_EVENT || event == CTRL_BREAK_EVENT) {
        stop_requested.store(true, std::memory_order_relaxed);
        return TRUE;
    }
    return FALSE;
}

void install_stop_handler() {
    if (!SetConsoleCtrlHandler(console_handler, TRUE)) {
        throw std::runtime_error("could not install console control handler");
    }
}
#else
void signal_handler(int) { stop_requested.store(true, std::memory_order_relaxed); }

void install_stop_handler() {
    if (std::signal(SIGINT, signal_handler) == SIG_ERR ||
        std::signal(SIGTERM, signal_handler) == SIG_ERR) {
        throw std::runtime_error("could not install signal handlers");
    }
}
#endif

void log(std::string_view level, std::string_view message) {
    std::cerr << level << ' ' << message << '\n';
}

struct Config {
    cli::Endpoint endpoint{"127.0.0.1", 5555, 5000ms};
    std::size_t workers = 4;
    std::size_t pending_capacity = 16;
    std::size_t task_capacity = 256;
};

constexpr std::string_view usage =
    "usage: queue_server [--host HOST] [--port PORT] [--workers N]\n"
    "                    [--pending-capacity N] [--task-capacity N] [--timeout-ms N]\n";

Config parse_config(int argc, char* argv[]) {
    Config config;
    for (int index = 1; index < argc; ++index) {
        const std::string_view option = argv[index];
        const auto value = cli::option_value(index, argc, argv);
        if (cli::set_endpoint_option(config.endpoint, option, value, 0)) {
            continue;
        }
        if (option == "--workers") {
            config.workers = cli::number(option, value, 1, 64);
        } else if (option == "--pending-capacity") {
            config.pending_capacity = cli::number(option, value, 1, 1024);
        } else if (option == "--task-capacity") {
            config.task_capacity = cli::number(option, value, 1, 10000);
        } else {
            throw std::invalid_argument("unknown option " + std::string(option));
        }
    }
    return config;
}

std::string respond(TaskQueue& tasks, wire::Request request) {
    switch (request.command) {
    case wire::Command::push:
        return tasks.try_push(request.task) ? "Q1 OK PUSHED" : "Q1 ERR FULL";
    case wire::Command::pop:
        if (const auto task = tasks.try_pop()) {
            return "Q1 OK TASK " + *task;
        }
        return "Q1 OK EMPTY";
    case wire::Command::stats: {
        const auto stats = tasks.stats();
        return "Q1 OK STATS " + std::to_string(stats.depth) + " " + std::to_string(stats.capacity);
    }
    case wire::Command::bad_request:
        return "Q1 ERR BAD_REQUEST";
    case wire::Command::bad_version:
        return "Q1 ERR VERSION";
    }
    throw std::logic_error("unhandled request command");
}

class WorkerPool {
public:
    WorkerPool(const Config& config, TaskQueue& tasks)
        : capacity_(config.pending_capacity), timeout_(config.endpoint.timeout), tasks_(tasks) {
        workers_.reserve(config.workers);
        try {
            for (std::size_t index = 0; index < config.workers; ++index) {
                workers_.emplace_back(&WorkerPool::run_worker, this);
            }
        } catch (...) {
            stop();
            throw;
        }
    }

    ~WorkerPool() { stop(); }

    bool try_submit(net::Socket& client) {
        {
            std::lock_guard lock(mutex_);
            if (stopping_.load() || pending_.size() == capacity_) {
                return false;
            }
            pending_.push_back(std::move(client));
        }
        available_.notify_one();
        return true;
    }

    void stop() {
        {
            std::lock_guard lock(mutex_);
            if (stopping_.exchange(true)) {
                return;
            }
            pending_.clear();
        }
        available_.notify_all();
        for (auto& worker : workers_) {
            worker.join();
        }
    }

    std::string connection_summary() const {
        return "framing_errors=" + std::to_string(framing_errors_.load(std::memory_order_relaxed)) +
               " read_timeouts=" + std::to_string(read_timeouts_.load(std::memory_order_relaxed)) +
               " io_failures=" + std::to_string(io_failures_.load(std::memory_order_relaxed)) +
               " worker_errors=" + std::to_string(worker_errors_.load(std::memory_order_relaxed));
    }

private:
    net::Socket take_connection() {
        std::unique_lock lock(mutex_);
        available_.wait(lock, [this] { return stopping_.load() || !pending_.empty(); });
        if (stopping_.load()) {
            return {};
        }
        auto client = std::move(pending_.front());
        pending_.pop_front();
        return client;
    }

    bool send(const net::Socket& client, std::string_view message) {
        const auto result = wire::write_line(client, message, net::Clock::now() + timeout_, &stopping_);
        if (result != net::IoStatus::ok && result != net::IoStatus::stopped) {
            io_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        return result == net::IoStatus::ok;
    }

    void serve(const net::Socket& client) {
        if (stopping_.load() || !send(client, "Q1 OK READY")) {
            return;
        }
        wire::LineReader reader;
        for (;;) {
            const auto line = reader.read(client, net::Clock::now() + timeout_, &stopping_);
            switch (line.status) {
            case wire::LineStatus::complete:
                if (!send(client, respond(tasks_, wire::parse_request(line.text)))) {
                    return;
                }
                break;
            case wire::LineStatus::too_long:
                framing_errors_.fetch_add(1, std::memory_order_relaxed);
                send(client, "Q1 ERR LINE_TOO_LONG");
                return;
            case wire::LineStatus::truncated:
                framing_errors_.fetch_add(1, std::memory_order_relaxed);
                send(client, "Q1 ERR TRUNCATED");
                return;
            case wire::LineStatus::timeout:
                read_timeouts_.fetch_add(1, std::memory_order_relaxed);
                send(client, "Q1 ERR TIMEOUT");
                return;
            case wire::LineStatus::eof:
            case wire::LineStatus::stopped:
                return;
            }
        }
    }

    void run_worker() {
        while (auto client = take_connection()) {
            try {
                serve(client);
            } catch (const std::system_error&) {
                io_failures_.fetch_add(1, std::memory_order_relaxed);
            } catch (const std::exception&) {
                worker_errors_.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    const std::size_t capacity_;
    const std::chrono::milliseconds timeout_;
    TaskQueue& tasks_;
    std::mutex mutex_;
    std::condition_variable available_;
    std::deque<net::Socket> pending_;
    std::atomic<bool> stopping_{false};
    std::atomic<std::uint64_t> framing_errors_{0};
    std::atomic<std::uint64_t> read_timeouts_{0};
    std::atomic<std::uint64_t> io_failures_{0};
    std::atomic<std::uint64_t> worker_errors_{0};
    std::vector<std::thread> workers_;
};

void run(const Config& config) {
    net::Runtime runtime;
    install_stop_handler();
    auto listener = net::listen_on(config.endpoint.host, config.endpoint.port);
    TaskQueue tasks(config.task_capacity);
    WorkerPool workers(config, tasks);
    log("INFO", "listening port=" + std::to_string(listener.port) +
                " host=" + config.endpoint.host + " workers=" + std::to_string(config.workers) +
                " pending_capacity=" + std::to_string(config.pending_capacity) +
                " task_capacity=" + std::to_string(config.task_capacity) +
                " timeout_ms=" + std::to_string(config.endpoint.timeout.count()));

    std::uint64_t busy_rejections = 0;
    std::uint64_t busy_write_failures = 0;
    std::uint64_t accept_resource_retries = 0;
    std::uint64_t accept_setup_failures = 0;
    while (!stop_requested.load(std::memory_order_relaxed)) {
        auto accepted = net::accept(listener.socket, net::Clock::now() + 100ms);
        if (stop_requested.load(std::memory_order_relaxed)) {
            break;
        }
        if (accepted.status == net::AcceptStatus::resource_pressure) {
            ++accept_resource_retries;
            std::this_thread::sleep_for(100ms);
        } else if (accepted.status == net::AcceptStatus::setup_failed) {
            ++accept_setup_failures;
        } else if (accepted.socket && !workers.try_submit(accepted.socket)) {
            ++busy_rejections;
            try {
                const auto result = wire::write_line(accepted.socket, "Q1 ERR BUSY", net::Clock::now() + 50ms,
                                                     &stop_requested);
                if (result != net::IoStatus::ok && result != net::IoStatus::stopped) {
                    ++busy_write_failures;
                }
            } catch (const std::system_error&) {
                ++busy_write_failures;
            }
        }
    }
    listener.socket.reset();
    workers.stop();
    log("INFO", "stopped busy_rejections=" + std::to_string(busy_rejections) +
                " busy_write_failures=" + std::to_string(busy_write_failures) +
                " accept_resource_retries=" + std::to_string(accept_resource_retries) +
                " accept_setup_failures=" + std::to_string(accept_setup_failures) +
                " " + workers.connection_summary());
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << usage;
        return 0;
    }
    try {
        run(parse_config(argc, argv));
        return 0;
    } catch (const std::invalid_argument& error) {
        log("ERROR", error.what());
        std::cerr << usage;
    } catch (const std::exception& error) {
        log("ERROR", error.what());
    }
    return 1;
}

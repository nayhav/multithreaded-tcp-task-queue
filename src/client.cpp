#include "cli.hpp"
#include "protocol.hpp"

#include <algorithm>
#include <iostream>
#include <utility>

namespace {

using namespace std::chrono_literals;

constexpr std::string_view usage =
    "usage: queue_client [--host HOST] [--port PORT] [--timeout-ms N] push TEXT\n"
    "       queue_client [--host HOST] [--port PORT] [--timeout-ms N] pop|stats\n";

struct Invocation {
    cli::Endpoint endpoint{"127.0.0.1", 5555, 10000ms};
    std::string request;
    wire::Command command = wire::Command::bad_request;
};

Invocation parse_arguments(int argc, char* argv[]) {
    Invocation invocation;
    int index = 1;
    for (; index < argc; ++index) {
        const std::string_view option = argv[index];
        if (option.substr(0, 2) != "--") {
            break;
        }
        const auto value = cli::option_value(index, argc, argv);
        if (!cli::set_endpoint_option(invocation.endpoint, option, value, 1)) {
            throw std::invalid_argument("unknown option " + std::string(option));
        }
    }

    if (index == argc) {
        throw std::invalid_argument("expected push, pop, or stats");
    }
    const std::string_view command = argv[index++];
    if (command == "push" && index == argc - 1) {
        const std::string_view task = argv[index];
        if (!wire::is_task(task)) {
            throw std::invalid_argument("task must contain 1 to 4000 printable ASCII bytes");
        }
        invocation.request = "Q1 PUSH " + std::string(task);
        invocation.command = wire::Command::push;
    } else if (command == "pop" && index == argc) {
        invocation.request = "Q1 POP";
        invocation.command = wire::Command::pop;
    } else if (command == "stats" && index == argc) {
        invocation.request = "Q1 STATS";
        invocation.command = wire::Command::stats;
    } else {
        throw std::invalid_argument("expected push TEXT, pop, or stats");
    }
    return invocation;
}

std::string read_reply(wire::LineReader& reader, const net::Socket& socket,
                       std::chrono::milliseconds timeout) {
    auto line = reader.read(socket, net::Clock::now() + timeout);
    switch (line.status) {
    case wire::LineStatus::complete:
        if (!wire::is_printable(line.text)) {
            throw std::runtime_error("server response contains nonprintable bytes");
        }
        return std::move(line.text);
    case wire::LineStatus::eof:
        throw std::runtime_error("server closed before sending a response");
    case wire::LineStatus::truncated:
        throw std::runtime_error("server response was truncated");
    case wire::LineStatus::too_long:
        throw std::runtime_error("server response exceeded the line limit");
    case wire::LineStatus::timeout:
        throw std::runtime_error("server response timed out");
    case wire::LineStatus::stopped:
        throw std::runtime_error("response read was interrupted");
    }
    throw std::logic_error("unhandled response status");
}

bool is_error(std::string_view line) {
    constexpr std::string_view prefix = "Q1 ERR ";
    if (line.size() <= prefix.size() || line.substr(0, prefix.size()) != prefix) {
        return false;
    }
    const auto code = line.substr(prefix.size());
    return std::all_of(code.begin(), code.end(), [](char byte) {
        return (byte >= 'A' && byte <= 'Z') || byte == '_';
    });
}

bool valid_success(wire::Command command, std::string_view reply) {
    switch (command) {
    case wire::Command::push:
        return reply == "Q1 OK PUSHED";
    case wire::Command::pop: {
        constexpr std::string_view prefix = "Q1 OK TASK ";
        return reply == "Q1 OK EMPTY" ||
               (reply.substr(0, prefix.size()) == prefix && wire::is_task(reply.substr(prefix.size())));
    }
    case wire::Command::stats: {
        constexpr std::string_view prefix = "Q1 OK STATS ";
        if (reply.substr(0, prefix.size()) != prefix) {
            return false;
        }
        const auto counts = reply.substr(prefix.size());
        const auto separator = counts.find(' ');
        int depth = 0;
        int capacity = 0;
        return separator != std::string_view::npos && cli::parse_int(counts.substr(0, separator), depth) &&
               cli::parse_int(counts.substr(separator + 1), capacity) &&
               depth >= 0 && capacity > 0 && depth <= capacity;
    }
    case wire::Command::bad_request:
    case wire::Command::bad_version:
        return false;
    }
    return false;
}

int run(const Invocation& invocation) {
    net::Runtime runtime;
    const auto& endpoint = invocation.endpoint;
    const auto socket = net::connect_to(endpoint.host, endpoint.port, endpoint.timeout);
    wire::LineReader reader;
    const auto greeting = read_reply(reader, socket, endpoint.timeout);
    if (is_error(greeting)) {
        std::cerr << greeting << '\n';
        return 2;
    }
    if (greeting != "Q1 OK READY") {
        throw std::runtime_error("invalid server greeting");
    }
    if (wire::write_line(socket, invocation.request, net::Clock::now() + endpoint.timeout) != net::IoStatus::ok) {
        throw std::runtime_error("could not send complete request");
    }
    const auto reply = read_reply(reader, socket, endpoint.timeout);
    if (is_error(reply)) {
        std::cerr << reply << '\n';
        return 2;
    }
    if (!valid_success(invocation.command, reply)) {
        throw std::runtime_error("invalid server response for command");
    }
    std::cout << reply << '\n';
    return 0;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << usage;
        return 0;
    }
    try {
        return run(parse_arguments(argc, argv));
    } catch (const std::invalid_argument& error) {
        std::cerr << "ERROR " << error.what() << '\n' << usage;
    } catch (const std::exception& error) {
        std::cerr << "ERROR " << error.what() << '\n';
    }
    return 1;
}

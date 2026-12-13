#include "protocol.hpp"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>

namespace wire {

Line LineReader::read(const net::Socket& socket, net::Deadline deadline,
                      const std::atomic<bool>* stop) {
    std::array<char, max_line_size> chunk;
    std::size_t search_from = 0;
    for (;;) {
        if (stop && stop->load()) {
            return {LineStatus::stopped};
        }
        const auto lf = buffered_.find('\n', search_from);
        if (lf != std::string::npos) {
            if (lf > max_line_size) {
                return {LineStatus::too_long};
            }
            auto line = buffered_.substr(0, lf);
            buffered_.erase(0, lf + 1);
            return {LineStatus::complete, std::move(line)};
        }
        if (buffered_.size() > max_line_size) {
            return {LineStatus::too_long};
        }

        const auto received = net::receive(socket, chunk.data(), chunk.size(), deadline, stop);
        switch (received.status) {
        case net::IoStatus::ok:
            search_from = buffered_.size();
            buffered_.append(chunk.data(), received.size);
            break;
        case net::IoStatus::eof:
            return {buffered_.empty() ? LineStatus::eof : LineStatus::truncated};
        case net::IoStatus::timeout:
            return {LineStatus::timeout};
        case net::IoStatus::stopped:
            return {LineStatus::stopped};
        }
    }
}

net::IoStatus write_line(const net::Socket& socket, std::string_view line, net::Deadline deadline,
                         const std::atomic<bool>* stop) {
    if (line.size() > max_line_size || !is_printable(line)) {
        throw std::logic_error("invalid outgoing protocol line");
    }
    std::string frame(line);
    frame += '\n';
    return net::send_all(socket, frame, deadline, stop);
}

bool is_printable(std::string_view text) {
    return std::all_of(text.begin(), text.end(), [](unsigned char byte) {
        return byte >= 0x20 && byte <= 0x7e;
    });
}

bool is_task(std::string_view text) {
    return !text.empty() && text.size() <= max_task_size && is_printable(text);
}

Request parse_request(std::string_view line) {
    if (line.empty() || !is_printable(line)) {
        return {Command::bad_request};
    }
    const auto space = line.find(' ');
    if (line.substr(0, space) != "Q1") {
        return {Command::bad_version};
    }
    if (space == std::string_view::npos) {
        return {Command::bad_request};
    }
    const auto command = line.substr(space + 1);
    if (command == "POP") {
        return {Command::pop};
    }
    if (command == "STATS") {
        return {Command::stats};
    }
    constexpr std::string_view push_prefix = "PUSH ";
    if (command.substr(0, push_prefix.size()) == push_prefix) {
        const auto task = command.substr(push_prefix.size());
        if (is_task(task)) {
            return {Command::push, task};
        }
    }
    return {Command::bad_request};
}

} // namespace wire

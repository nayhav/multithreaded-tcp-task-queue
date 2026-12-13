#pragma once

#include "net.hpp"

namespace wire {

inline constexpr std::size_t max_line_size = 4096;
inline constexpr std::size_t max_task_size = 4000;

enum class LineStatus { complete, eof, truncated, too_long, timeout, stopped };

struct Line {
    LineStatus status;
    std::string text = {};
};

class LineReader {
public:
    Line read(const net::Socket& socket, net::Deadline deadline,
              const std::atomic<bool>* stop = nullptr);

private:
    std::string buffered_;
};

net::IoStatus write_line(const net::Socket& socket, std::string_view line, net::Deadline deadline,
                         const std::atomic<bool>* stop = nullptr);
bool is_printable(std::string_view text);
bool is_task(std::string_view text);

enum class Command { push, pop, stats, bad_request, bad_version };

struct Request {
    Command command;
    std::string_view task = {};
};

Request parse_request(std::string_view line);

} // namespace wire

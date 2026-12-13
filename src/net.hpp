#pragma once

#ifdef _WIN32
#include <winsock2.h>
#endif

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace net {

#ifdef _WIN32
using Handle = SOCKET;
inline constexpr Handle invalid_handle = INVALID_SOCKET;
#else
using Handle = int;
inline constexpr Handle invalid_handle = -1;
#endif

using Clock = std::chrono::steady_clock;
using Deadline = Clock::time_point;

class Runtime {
public:
    Runtime();
    ~Runtime();
    Runtime(const Runtime&) = delete;
    Runtime& operator=(const Runtime&) = delete;
};

class Socket {
public:
    Socket() = default;
    explicit Socket(Handle handle) noexcept : handle_(handle) {}
    ~Socket();
    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    Handle get() const noexcept { return handle_; }
    explicit operator bool() const noexcept { return handle_ != invalid_handle; }
    void reset() noexcept;

private:
    Handle handle_ = invalid_handle;
};

struct Listener {
    Socket socket;
    std::uint16_t port;
};

enum class AcceptStatus { ready, retry, resource_pressure, setup_failed };

struct AcceptResult {
    Socket socket;
    AcceptStatus status = AcceptStatus::retry;
};

enum class IoStatus { ok, eof, timeout, stopped };

struct ReceiveResult {
    IoStatus status;
    std::size_t size = 0;
};

Listener listen_on(const std::string& host, std::uint16_t port);
Socket connect_to(const std::string& host, std::uint16_t port, std::chrono::milliseconds timeout);
AcceptResult accept(const Socket& listener, Deadline deadline);
ReceiveResult receive(const Socket& socket, char* data, std::size_t size, Deadline deadline,
                      const std::atomic<bool>* stop);
IoStatus send_all(const Socket& socket, std::string_view data, Deadline deadline,
                  const std::atomic<bool>* stop);

} // namespace net

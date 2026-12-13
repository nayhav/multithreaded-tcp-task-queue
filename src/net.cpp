#include "net.hpp"

#ifdef _WIN32
#include <ws2tcpip.h>
#else
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <csignal>
#endif

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace net {
namespace {

using namespace std::chrono_literals;

#ifdef _WIN32
using AddressLength = int;
#else
using AddressLength = socklen_t;
#endif

int last_error() {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

std::system_error socket_error(const char* operation, int code = last_error()) {
    return std::system_error(code, std::system_category(), operation);
}

bool interrupted(int code) {
#ifdef _WIN32
    return code == WSAEINTR;
#else
    return code == EINTR;
#endif
}

bool would_block(int code) {
#ifdef _WIN32
    return code == WSAEWOULDBLOCK;
#else
    return code == EAGAIN || code == EWOULDBLOCK;
#endif
}

bool connection_pending(int code) {
#ifdef _WIN32
    return would_block(code) || code == WSAEINPROGRESS;
#else
    return code == EINPROGRESS || code == EINTR;
#endif
}

bool accept_connection_failed(int code) {
#ifdef _WIN32
    return code == WSAECONNRESET || code == WSAECONNABORTED;
#elif defined(__linux__)
    // Linux accept can report a network error from the incoming socket.
    return code == ECONNABORTED || code == ENETDOWN || code == EPROTO ||
           code == ENOPROTOOPT || code == EHOSTDOWN || code == ENONET ||
           code == EHOSTUNREACH || code == EOPNOTSUPP || code == ENETUNREACH;
#else
    return code == ECONNABORTED;
#endif
}

bool accept_resource_pressure(int code) {
#ifdef _WIN32
    return code == WSAEMFILE || code == WSAENOBUFS;
#else
    return code == EMFILE || code == ENFILE || code == ENOBUFS || code == ENOMEM;
#endif
}

void set_nonblocking(Handle handle) {
#ifdef _WIN32
    unsigned long enabled = 1;
    if (ioctlsocket(handle, FIONBIO, &enabled) != 0) {
#else
    const int flags = fcntl(handle, F_GETFL, 0);
    if (flags == -1 || fcntl(handle, F_SETFL, flags | O_NONBLOCK) == -1) {
#endif
        throw socket_error("set nonblocking mode");
    }
}

using Addresses = std::unique_ptr<addrinfo, decltype(&freeaddrinfo)>;

Addresses resolve(const std::string& host, std::uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    addrinfo* addresses = nullptr;
    const int code = getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &addresses);
    if (code != 0) {
#ifdef _WIN32
        const char* message = gai_strerrorA(code);
#else
        const char* message = gai_strerror(code);
#endif
        throw std::runtime_error("resolve " + host + ": " + message);
    }
    return Addresses(addresses, freeaddrinfo);
}

Socket open_socket(const addrinfo& address) {
    Socket socket(::socket(address.ai_family, address.ai_socktype, address.ai_protocol));
    if (!socket) {
        throw socket_error("socket");
    }
    set_nonblocking(socket.get());
    return socket;
}

enum class Interest { read, write };

IoStatus wait_for(Handle handle, Interest interest, Deadline deadline,
                  const std::atomic<bool>* stop = nullptr) {
    for (;;) {
        if (stop && stop->load()) {
            return IoStatus::stopped;
        }
        auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
        if (remaining <= 0ms) {
            return IoStatus::timeout;
        }
        if (stop) {
            remaining = std::min(remaining, 100ms);
        }
        const auto milliseconds = static_cast<int>(remaining.count());
#ifdef _WIN32
        fd_set ready{};
        fd_set errors{};
        FD_SET(handle, &ready);
        FD_SET(handle, &errors);
        timeval timeout{milliseconds / 1000, (milliseconds % 1000) * 1000};
        const int result = interest == Interest::read
            ? select(0, &ready, nullptr, &errors, &timeout)
            : select(0, nullptr, &ready, &errors, &timeout);
#else
        pollfd entry{handle, static_cast<short>(interest == Interest::read ? POLLIN : POLLOUT), 0};
        const int result = poll(&entry, 1, milliseconds);
#endif
        if (result > 0) {
            return IoStatus::ok;
        }
        if (result < 0) {
            const int code = last_error();
            if (!interrupted(code)) {
                throw socket_error("wait for socket", code);
            }
        }
    }
}

} // namespace

Runtime::Runtime() {
#ifdef _WIN32
    WSADATA data{};
    const int code = WSAStartup(MAKEWORD(2, 2), &data);
    if (code != 0) {
        throw socket_error("WSAStartup", code);
    }
#else
    if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
        throw socket_error("ignore SIGPIPE");
    }
#endif
}

Runtime::~Runtime() {
#ifdef _WIN32
    WSACleanup();
#endif
}

Socket::~Socket() { reset(); }

Socket::Socket(Socket&& other) noexcept : handle_(std::exchange(other.handle_, invalid_handle)) {}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        reset();
        handle_ = std::exchange(other.handle_, invalid_handle);
    }
    return *this;
}

void Socket::reset() noexcept {
    if (*this) {
#ifdef _WIN32
        closesocket(handle_);
#else
        close(handle_);
#endif
        handle_ = invalid_handle;
    }
}

Listener listen_on(const std::string& host, std::uint16_t port) {
    const auto addresses = resolve(host, port);
    std::string failure = "no usable local address";
    for (auto* address = addresses.get(); address; address = address->ai_next) {
        try {
            auto socket = open_socket(*address);
            const int enabled = 1;
#ifdef _WIN32
            const int bind_option = SO_EXCLUSIVEADDRUSE;
#else
            const int bind_option = SO_REUSEADDR;
#endif
            if (setsockopt(socket.get(), SOL_SOCKET, bind_option,
                           reinterpret_cast<const char*>(&enabled), sizeof(enabled)) != 0) {
                throw socket_error("set listener bind option");
            }
            if (address->ai_family == AF_INET6 &&
                setsockopt(socket.get(), IPPROTO_IPV6, IPV6_V6ONLY,
                           reinterpret_cast<const char*>(&enabled), sizeof(enabled)) != 0) {
                throw socket_error("set IPv6-only mode");
            }
            if (bind(socket.get(), address->ai_addr, static_cast<AddressLength>(address->ai_addrlen)) != 0) {
                throw socket_error("bind");
            }
            if (listen(socket.get(), 128) != 0) {
                throw socket_error("listen");
            }
            sockaddr_storage local{};
            auto length = static_cast<AddressLength>(sizeof(local));
            if (getsockname(socket.get(), reinterpret_cast<sockaddr*>(&local), &length) != 0) {
                throw socket_error("getsockname");
            }
            const auto bound_port = local.ss_family == AF_INET6
                ? reinterpret_cast<const sockaddr_in6*>(&local)->sin6_port
                : reinterpret_cast<const sockaddr_in*>(&local)->sin_port;
            return {std::move(socket), ntohs(bound_port)};
        } catch (const std::system_error& error) {
            failure = error.what();
        }
    }
    throw std::runtime_error("listen on " + host + ": " + failure);
}

Socket connect_to(const std::string& host, std::uint16_t port, std::chrono::milliseconds timeout) {
    const auto addresses = resolve(host, port);
    const auto deadline = Clock::now() + timeout;
    std::string failure = "no usable remote address";
    for (auto* address = addresses.get(); address; address = address->ai_next) {
        if (Clock::now() >= deadline) {
            failure = "connect timed out";
            break;
        }
        try {
            auto socket = open_socket(*address);
            if (connect(socket.get(), address->ai_addr, static_cast<AddressLength>(address->ai_addrlen)) == 0) {
                return socket;
            }
            int code = last_error();
            if (!connection_pending(code)) {
                throw socket_error("connect", code);
            }
            if (wait_for(socket.get(), Interest::write, deadline) == IoStatus::timeout) {
                failure = "connect timed out";
                break;
            }
            auto length = static_cast<AddressLength>(sizeof(code));
            if (getsockopt(socket.get(), SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&code), &length) != 0) {
                throw socket_error("get connect status");
            }
            if (code != 0) {
                throw socket_error("connect", code);
            }
            return socket;
        } catch (const std::system_error& error) {
            failure = error.what();
        }
    }
    throw std::runtime_error("connect to " + host + ": " + failure);
}

AcceptResult accept(const Socket& listener, Deadline deadline) {
    if (wait_for(listener.get(), Interest::read, deadline) != IoStatus::ok) {
        return {};
    }
    Socket client(::accept(listener.get(), nullptr, nullptr));
    if (!client) {
        const auto code = last_error();
        if (interrupted(code) || would_block(code) || accept_connection_failed(code)) {
            return {};
        }
        if (accept_resource_pressure(code)) {
            return {{}, AcceptStatus::resource_pressure};
        }
        throw socket_error("accept", code);
    }
    try {
        set_nonblocking(client.get());
    } catch (const std::system_error&) {
        return {{}, AcceptStatus::setup_failed};
    }
    return {std::move(client), AcceptStatus::ready};
}

ReceiveResult receive(const Socket& socket, char* data, std::size_t size, Deadline deadline,
                      const std::atomic<bool>* stop) {
    for (;;) {
        const auto ready = wait_for(socket.get(), Interest::read, deadline, stop);
        if (ready != IoStatus::ok) {
            return {ready};
        }
        const auto count = recv(socket.get(), data, static_cast<int>(size), 0);
        if (count > 0) {
            return {IoStatus::ok, static_cast<std::size_t>(count)};
        }
        if (count == 0) {
            return {IoStatus::eof};
        }
        const int code = last_error();
        if (!would_block(code) && !interrupted(code)) {
            throw socket_error("recv", code);
        }
    }
}

IoStatus send_all(const Socket& socket, std::string_view data, Deadline deadline,
                  const std::atomic<bool>* stop) {
    while (!data.empty()) {
        const auto ready = wait_for(socket.get(), Interest::write, deadline, stop);
        if (ready != IoStatus::ok) {
            return ready;
        }
        const auto count = send(socket.get(), data.data(), static_cast<int>(data.size()), 0);
        if (count > 0) {
            data.remove_prefix(static_cast<std::size_t>(count));
        } else if (count == 0) {
            return IoStatus::eof;
        } else {
            const int code = last_error();
            if (!would_block(code) && !interrupted(code)) {
                throw socket_error("send", code);
            }
        }
    }
    return IoStatus::ok;
}

} // namespace net

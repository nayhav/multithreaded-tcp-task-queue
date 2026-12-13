#pragma once

#include <charconv>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace cli {

struct Endpoint {
    std::string host = "127.0.0.1";
    std::uint16_t port = 5555;
    std::chrono::milliseconds timeout;
};

inline bool parse_int(std::string_view value, int& parsed) {
    if (value.empty()) {
        return false;
    }
    const auto* end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, parsed);
    return result.ec == std::errc{} && result.ptr == end;
}

inline int number(std::string_view option, std::string_view value, int minimum, int maximum) {
    int parsed = 0;
    if (!parse_int(value, parsed) || parsed < minimum || parsed > maximum) {
        throw std::invalid_argument(std::string(option) + " must be an integer from " +
                                    std::to_string(minimum) + " to " + std::to_string(maximum));
    }
    return parsed;
}

inline std::string_view option_value(int& index, int argc, char* argv[]) {
    const std::string_view option = argv[index];
    if (++index == argc || std::string_view(argv[index]).substr(0, 2) == "--") {
        throw std::invalid_argument("missing value for " + std::string(option));
    }
    return argv[index];
}

inline bool set_endpoint_option(Endpoint& endpoint, std::string_view option, std::string_view value,
                                int minimum_port) {
    if (option == "--host") {
        if (value.empty()) {
            throw std::invalid_argument("--host requires an address or hostname");
        }
        endpoint.host = value;
    } else if (option == "--port") {
        endpoint.port = static_cast<std::uint16_t>(number(option, value, minimum_port, 65535));
    } else if (option == "--timeout-ms") {
        endpoint.timeout = std::chrono::milliseconds(number(option, value, 1, 60000));
    } else {
        return false;
    }
    return true;
}

} // namespace cli

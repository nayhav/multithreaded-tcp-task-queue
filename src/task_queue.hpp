#pragma once

#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

class TaskQueue {
public:
    struct Stats {
        std::size_t depth;
        std::size_t capacity;
    };

    explicit TaskQueue(std::size_t capacity) : capacity_(capacity) {}

    bool try_push(std::string_view task) {
        std::lock_guard lock(mutex_);
        if (tasks_.size() == capacity_) {
            return false;
        }
        tasks_.emplace_back(task);
        return true;
    }

    std::optional<std::string> try_pop() {
        std::lock_guard lock(mutex_);
        if (tasks_.empty()) {
            return std::nullopt;
        }
        auto task = std::move(tasks_.front());
        tasks_.pop_front();
        return task;
    }

    Stats stats() const {
        std::lock_guard lock(mutex_);
        return {tasks_.size(), capacity_};
    }

private:
    const std::size_t capacity_;
    mutable std::mutex mutex_;
    std::deque<std::string> tasks_;
};

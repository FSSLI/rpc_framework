// src/network/callback_executor.cc
#include "network/callback_executor.h"

namespace rpc {

CallbackExecutor::CallbackExecutor(int numThreads, const std::string& name)
    : name_(name), numThreads_(numThreads > 0 ? numThreads : 1) {
}

CallbackExecutor::~CallbackExecutor() {
    shutdown();
}

void CallbackExecutor::start() {
    std::lock_guard<std::mutex> lock(startMutex_);
    if (started_.load(std::memory_order_relaxed) ||
        shutdownDone_.load(std::memory_order_relaxed)) {
        return;
    }
    stopped_.store(false, std::memory_order_relaxed);
    for (int i = 0; i < numThreads_; ++i) {
        workers_.emplace_back([this]() { workerLoop(); });
    }
    started_.store(true, std::memory_order_release);
}

void CallbackExecutor::submit(Task task) {
    if (!task) return;
    if (!started_.load(std::memory_order_acquire)) start();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopped_.load(std::memory_order_acquire)) return;
        queue_.push_back(std::move(task));
    }
    cv_.notify_one();
}

void CallbackExecutor::shutdown() {
    std::lock_guard<std::mutex> lock(startMutex_);
    if (shutdownDone_.load(std::memory_order_relaxed)) return;
    shutdownDone_.store(true, std::memory_order_release);
    {
        std::lock_guard<std::mutex> qLock(mutex_);
        stopped_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
    for (auto& worker : workers_) {
        if (worker.joinable()) worker.join();
    }
    workers_.clear();
    started_.store(false, std::memory_order_release);
}

void CallbackExecutor::workerLoop() {
    for (;;) {
        Task task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this]() {
                return stopped_.load(std::memory_order_acquire) || !queue_.empty();
            });
            if (stopped_.load(std::memory_order_acquire) && queue_.empty()) return;
            task = std::move(queue_.front());
            queue_.pop_front();
        }
        try {
            if (task) task();
        } catch (...) {
            // 用户回调异常不得杀死 worker 线程
        }
    }
}

} // namespace rpc

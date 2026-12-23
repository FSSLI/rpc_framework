// src/network/callback_executor.h
#ifndef RPC_CALLBACK_EXECUTOR_H
#define RPC_CALLBACK_EXECUTOR_H

#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace rpc {

// 业务回调线程池，与 EventLoopThreadPool 的 IO 线程分离。
// IO 线程只做协议编解码、连接管理和 pending 表维护；用户 ResponseCallback
// 投递到本线程池执行，避免单个慢回调队头阻塞同一 EventLoop 上的其它连接。
// 可由多个 RpcAsyncClient 注入共享（非拥有，调用方保证比 client 活得久）。
class CallbackExecutor {
public:
    using Task = std::function<void()>;

    explicit CallbackExecutor(int numThreads = 2, const std::string& name = "RpcBiz");
    ~CallbackExecutor();

    CallbackExecutor(const CallbackExecutor&) = delete;
    CallbackExecutor& operator=(const CallbackExecutor&) = delete;

    void start();               // 幂等、线程安全
    void submit(Task task);     // 任意线程安全；未 start 时自动懒启动
    void shutdown();            // 幂等；停止接收新任务并等待已提交任务执行完毕

    bool started() const { return started_.load(std::memory_order_acquire); }
    int threadCount() const { return numThreads_; }

private:
    void workerLoop();

    std::string name_;
    int numThreads_;
    std::atomic<bool> started_{false};
    std::atomic<bool> stopped_{false};
    std::atomic<bool> shutdownDone_{false};  // shutdown 后不再允许重启

    std::mutex startMutex_;     // 保护 start/shutdown 的线程创建与 join
    std::mutex mutex_;          // 保护 queue_ 与 stopped_
    std::condition_variable cv_;
    std::deque<Task> queue_;
    std::vector<std::thread> workers_;
};

} // namespace rpc

#endif

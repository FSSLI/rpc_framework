// src/network/event_loop_thread_pool.h
#ifndef EVENT_LOOP_THREAD_POOL_H
#define EVENT_LOOP_THREAD_POOL_H

#include <vector>
#include <memory>
#include <string>
#include <functional>
#include <atomic>
#include <cstddef>
#include <mutex>

namespace rpc {

class EventLoop;
class EventLoopThread;

class EventLoopThreadPool {
public:
    using ThreadInitCallback = std::function<void(EventLoop*)>;  //初始化时注册初始化回调函数，和EvEventLoopThreadPool 把回调传给每个 EventLoopThread

    EventLoopThreadPool(EventLoop* baseLoop, const std::string& name);  //主 EventLoop，也叫 accept loop。TcpServer 的构造函数里：
    // 纯客户端共享 IO 池：没有 baseLoop，必须 setThreadNum > 0 且 start() 后 getNextLoop() 才有效
    explicit EventLoopThreadPool(int numThreads, const std::string& name = "ClientIO");
    ~EventLoopThreadPool();

    EventLoopThreadPool(const EventLoopThreadPool&) = delete;
    EventLoopThreadPool& operator=(const EventLoopThreadPool&) = delete;

    void setThreadNum(int numThreads) { numThreads_ = numThreads; }  //线程池线程数量
    void start(const ThreadInitCallback& cb = ThreadInitCallback()); //启动

    EventLoop* getNextLoop();  // 原子轮询选 loop，可从任意线程安全调用
    EventLoop* getLoopForHash(size_t hashCode);  // 哈希均衡，可从任意线程安全调用

    bool started() const { return started_.load(std::memory_order_acquire); }
    const std::string& name() const { return name_; }  //线程池名称

private:
    EventLoop* baseLoop_;  //主循环
    std::string name_;  //名字
    std::atomic<bool> started_;  //是否启动（release 发布 loops_，acquire 读取）
    std::mutex startMutex_;  // 使 start() 幂等且线程安全，支持多个 client 并发注入共享池
    int numThreads_;  //线程数
    std::atomic<size_t> next_;  // 原子轮询索引，对齐 Netty EventExecutorChooser 的跨线程安全选法
    std::vector<std::unique_ptr<EventLoopThread>> threads_;  //线程池对象
    std::vector<EventLoop*> loops_;  // 子 EventLoop 指针数组，getNextLoop 从这里选
};

} // namespace rpc

#endif
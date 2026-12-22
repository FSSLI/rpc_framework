// src/network/event_loop_thread_pool.cc
#include "event_loop_thread_pool.h"
#include "event_loop_thread.h"
#include "event_loop.h"
#include <algorithm>

namespace rpc {

EventLoopThreadPool::EventLoopThreadPool(EventLoop* baseLoop, const std::string& name)
    : baseLoop_(baseLoop),
      name_(name),
      started_(false),
      numThreads_(0),  //默认为一个主线程处理
      next_(0) {
}

EventLoopThreadPool::EventLoopThreadPool(int numThreads, const std::string& name)
    : baseLoop_(nullptr),
      name_(name),
      started_(false),
      numThreads_(std::max(1, numThreads)),
      next_(0) {
}

EventLoopThreadPool::~EventLoopThreadPool() {  //这里不操作吗？
    // ~EventLoopThreadPool() 时，unique_ptr 自动 delete 每个 EventLoopThread
    // EventLoopThread 的析构函数会 quit + join
}

void EventLoopThreadPool::start(const ThreadInitCallback& cb) { //没看懂
    if (started_.load(std::memory_order_acquire)) return;  // 幂等：共享池可被多个 client 重复 start
    std::lock_guard<std::mutex> lock(startMutex_);
    if (started_.load(std::memory_order_relaxed)) return;  // double-check
    if (baseLoop_ == nullptr && numThreads_ <= 0) {
        numThreads_ = 1;  // 纯客户端共享池至少要有 1 个 IO 线程
    }

    // 创建 numThreads_ 个子线程
    for (int i = 0; i < numThreads_; ++i) {
        char buf[name_.size() + 32];
        snprintf(buf, sizeof(buf), "%s%d", name_.c_str(), i);  // 线程名：如 "IOThread0"
        EventLoopThread* t = new EventLoopThread(cb);  // 创建线程对象
        threads_.push_back(std::unique_ptr<EventLoopThread>(t));  // unique_ptr 管理
        loops_.push_back(t->startLoop());    // 启动线程，返回 EventLoop 指针
    }

    if (numThreads_ == 0 && cb) {  // 单线程模式：直接在 baseLoop 执行初始化回调
        cb(baseLoop_);
    }

    // release 发布 loops_，与 getNextLoop 的 acquire 配对
    started_.store(true, std::memory_order_release);
}

EventLoop* EventLoopThreadPool::getNextLoop() {
    // next_ 为原子索引，loops_ 在 start() 后只读，因此任意线程（含客户端业务线程、
    // watch 回调线程）都可安全调用，无需绑定 baseLoop 线程。
    // relaxed 足够：仅用于均匀分配，不承载其他数据的同步语义。
    if (!started_.load(std::memory_order_acquire)) return baseLoop_;  // 纯客户端池可能为 nullptr

    EventLoop* loop = baseLoop_;  // 默认返回 baseLoop

    if (!loops_.empty()) {
        size_t idx = next_.fetch_add(1, std::memory_order_relaxed);
        loop = loops_[idx % loops_.size()];
    }
    return loop;
}

EventLoop* EventLoopThreadPool::getLoopForHash(size_t hashCode) {
    EventLoop* loop = baseLoop_;

    if (!loops_.empty()) {
        loop = loops_[hashCode % loops_.size()];
    }
    return loop;
}

} // namespace rpc
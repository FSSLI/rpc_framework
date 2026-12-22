// tests/test_event_loop_pool_concurrent.cc
// 验证 EventLoopThreadPool::getNextLoop / getLoopForHash 可被任意线程安全调用
// （修复前 getNextLoop 有 assertInLoopThread()，从非 baseLoop 线程调用会直接 abort）
#include "network/event_loop.h"
#include "network/event_loop_thread_pool.h"

#include <cassert>
#include <iostream>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace rpc;

int main() {
    {
        EventLoop baseLoop;
        EventLoopThreadPool pool(&baseLoop, "ConcurrentPool");
        pool.setThreadNum(4);
        pool.start();

        const int kThreads = 4;
        const int kCallsPerThread = 10000;
        std::mutex mu;
        std::unordered_map<EventLoop*, int> counts;
        std::vector<std::thread> workers;

        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&]() {
                std::unordered_map<EventLoop*, int> local;
                for (int i = 0; i < kCallsPerThread; ++i) {
                    EventLoop* loop = pool.getNextLoop();
                    assert(loop != nullptr && loop != &baseLoop);
                    local[loop]++;

                    EventLoop* hashed = pool.getLoopForHash(static_cast<size_t>(i));
                    assert(hashed != nullptr && hashed != &baseLoop);
                }
                std::lock_guard<std::mutex> lock(mu);
                for (const auto& kv : local) {
                    counts[kv.first] += kv.second;
                }
            });
        }
        for (auto& w : workers) {
            w.join();
        }

        // 原子轮询保证严格均匀：总调用 40000 次，4 个 loop 各 10000 次
        assert(counts.size() == 4);
        for (const auto& kv : counts) {
            assert(kv.second == kThreads * kCallsPerThread / 4);
        }
        std::cout << "Concurrent getNextLoop: 4 threads x 10000 calls, balanced across "
                  << counts.size() << " loops" << std::endl;
    }

    {
        // numThreads_ == 0 退化为单线程模式：任意线程调用都返回 baseLoop
        EventLoop baseLoop;
        EventLoopThreadPool pool(&baseLoop, "SinglePool");
        pool.start();

        std::thread worker([&]() {
            for (int i = 0; i < 1000; ++i) {
                assert(pool.getNextLoop() == &baseLoop);
                assert(pool.getLoopForHash(static_cast<size_t>(i)) == &baseLoop);
            }
        });
        worker.join();
        std::cout << "Single-loop fallback from non-baseLoop thread: OK" << std::endl;
    }

    std::cout << "PASS: EventLoopThreadPool concurrent selection" << std::endl;
    return 0;
}

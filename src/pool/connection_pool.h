// src/pool/connection_pool.h
#ifndef CONNECTION_POOL_H
#define CONNECTION_POOL_H

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <atomic>
#include <netinet/in.h>

#include "network/event_loop_thread_pool.h"

namespace rpc {

class TcpClient;
class EventLoop;

class ConnectionPool {
public:
    using TcpClientPtr = std::shared_ptr<TcpClient>;

    // ioThreads: 共享 IO 线程池大小（锚定 CPU 核数，默认 4）
    explicit ConnectionPool(int ioThreads = 4);
    ~ConnectionPool();

    ConnectionPool(const ConnectionPool&) = delete;
    ConnectionPool& operator=(const ConnectionPool&) = delete;

    // 为指定端点创建固定大小的连接池，所有连接预建立
    // 返回 false 表示有连接未能成功建立
    bool createPool(const std::string& host, uint16_t port, int poolSize);

    // 轮询获取一个 TcpClient，调用者不需释放
    TcpClientPtr acquire(const std::string& host, uint16_t port);

    // 归还一条连接（可选）：清回调 + 主动探活，让下一次 acquire 拿到可用连接。
    // 不调用也没关系——RpcAsyncClient 析构时会自动 releaseClaim。
    void release(const TcpClientPtr& client);

    // 获取池中客户端数量
    int poolSize(const std::string& host, uint16_t port) const;

private:
    struct EndpointPool {
        std::vector<TcpClientPtr> clients;
        std::atomic<size_t> nextIndex{0};
    };

    EventLoop* ensureIoLoop();  // 懒启动共享 IO 池并原子轮询取一个 loop

    // ioPool_ 声明在 pools_ 之前 → 析构时 pools_ 先释放所有 TcpClient，
    // ioPool_ 最后停线程，保证 ~TcpClient 访问 EventLoop 时线程仍存活
    std::unique_ptr<EventLoopThreadPool> ioPool_;
    int ioThreads_ = 4;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::unique_ptr<EndpointPool>> pools_;

    static std::string makeKey(const std::string& host, uint16_t port);
};

} // namespace rpc

#endif

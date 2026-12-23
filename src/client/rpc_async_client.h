// src/client/rpc_async_client.h
#ifndef RPC_ASYNC_CLIENT_H
#define RPC_ASYNC_CLIENT_H

#include <string>
#include <memory>
#include <future>
#include <mutex>
#include <unordered_map>
#include <atomic>
#include <functional>
#include <random>

#include "network/tcp_client.h"
#include "network/tcp_connection.h"
#include "network/event_loop.h"
#include "network/event_loop_thread_pool.h"
#include "network/callback_executor.h"
#include "codec/rpc_codec.h"
#include "protocol/rpc_service.pb.h"
#include "discovery/service_registry.h"
#include "loadbalance/consistent_hash.h"
#include "interceptor/interceptor.h"

namespace rpc {

class ServiceRegistry;
class CircuitBreaker;
class TokenBucket;

enum class LBPolicy { RR, CONSISTENT_HASH };

class RpcAsyncClient {
public:
    using ResponseCallback = std::function<void(const RpcResponse&)>;
    using ResponseFuture = std::future<RpcResponse>;
    using ResponsePromise = std::promise<RpcResponse>;

    // ioThreads: 客户端独享 IO 线程池大小（未注入共享池时生效，默认 4）
    // sharedIoPool: 可选进程级共享 IO 池（非拥有，必须比 client 活得久）；
    //               注入后所有连接从该池取 loop，ioThreads 被忽略
    // callbackExecutor: 可选业务回调线程池（非拥有，必须比 client 活得久）；
    //                   未注入时懒启 client 自有 2 线程业务池，用户回调不在 IO 线程执行
    RpcAsyncClient(const std::string& host, uint16_t port, int ioThreads = 4,
                   EventLoopThreadPool* sharedIoPool = nullptr,
                   CallbackExecutor* callbackExecutor = nullptr);
    RpcAsyncClient(std::shared_ptr<ServiceRegistry> registry,
                   const std::string& serviceName, int ioThreads = 4,
                   EventLoopThreadPool* sharedIoPool = nullptr,
                   CallbackExecutor* callbackExecutor = nullptr);
    // 连接池模式：使用预建的 TcpClient（EventLoop 生命周期由池管理）
    explicit RpcAsyncClient(std::shared_ptr<TcpClient> tcpClient,
                            EventLoopThreadPool* sharedIoPool = nullptr,
                            CallbackExecutor* callbackExecutor = nullptr);
    ~RpcAsyncClient();

    bool connect();
    void disconnect();

    // FIX: 增加 timeout_ms 参数，默认 5000ms
    ResponseFuture asyncCall(const std::string& service_name,
                             const std::string& method_name,
                             const RpcRequest& request,
                             int timeout_ms = 5000);

    void asyncCall(const std::string& service_name,
                   const std::string& method_name,
                   const RpcRequest& request,
                   ResponseCallback cb,
                   int timeout_ms = 5000);

    bool connected() const;
    void startHeartbeat(double intervalSeconds = 30.0);
    void stopHeartbeat();

    // 熔断器（可选，兼容旧接口）
    void setCircuitBreaker(CircuitBreaker* cb);
    // 限流器（可选，兼容旧接口）
    void setRateLimiter(TokenBucket* limiter);
    // 拦截器链（新接口：插入自定义拦截器）
    void addInterceptor(std::shared_ptr<Interceptor> interceptor) {
        chain_.addInterceptor(std::move(interceptor));
    }
    // 负载均衡策略（默认轮询）
    void setLBPolicy(LBPolicy p, int virtualNodes = 150);

private:
    void onConnection(const TcpConnectionPtr& conn);
    void onMessage(const TcpConnectionPtr& conn, Buffer* buf, int64_t);
    void onWriteComplete(const TcpConnectionPtr& conn);

    void sendRequest(uint64_t req_id, const std::string& packet, const std::string& hashKey = "");
    std::shared_ptr<TcpClient> getTcpClient(const std::string& hashKey = "");
    RpcResponse doCall(const std::string& svc, const std::string& method,
                       RpcRequest& req, uint64_t reqId, int timeout);
    void handleResponse(const DecodedPacket& packet);
    void handleTimeout(uint64_t req_id);  // FIX: 超时处理
    void submitCallback(ResponseCallback cb, const RpcResponse& response);  // 卸载到业务线程池

    // P1: 服务发现节点变更订阅
    void onServiceChanged(const std::string& serviceName,
                          const std::vector<RegistryNode>& nodes);
    bool rebuildEndpoints(const std::vector<RegistryNode>& nodes);  // 重建 endpoints（三段式）

    // 超时定时器管理：保存 timerId 以便在响应先到时取消，
    // 防止迟到的定时器给熔断器误记失败（P0 竞态修复）
    void registerTimeoutTimer(uint64_t reqId, int timeout_ms, EventLoop* loop);
    void cancelTimeoutTimer(uint64_t reqId);

    void setupCallbacks();  // 提取公共回调设置（直接模式 + 池模式共用）
    bool resolveEndpoint();
    bool connectDirect();
    bool connectViaRegistry();
    EventLoop* ensureIoLoop();  // 懒启动共享 IO 池并原子轮询取一个 loop

    // 成员声明顺序即析构顺序的逆序：ioPool_ 必须声明在所有持有 TcpClient 的成员
    // 之前，保证 endpoints_ / tcpClient_ / pendingTimers_ 先释放，IO 线程最后停。
    std::unique_ptr<EventLoopThreadPool> ioPool_;
    EventLoopThreadPool* sharedIoPool_ = nullptr;  // 非拥有：进程级共享，生命周期由调用方管理
    int ioThreads_ = 4;

    // 业务回调线程池：注入的指针非拥有；未注入时懒启自有 2 线程业务池
    std::mutex callbackExecutorMutex_;
    std::unique_ptr<CallbackExecutor> ownedCallbackExecutor_;
    CallbackExecutor* callbackExecutor_ = nullptr;

    std::string host_;
    uint16_t port_;

    std::shared_ptr<ServiceRegistry> registry_;
    std::string serviceName_;
    ServiceRegistry::SubscriptionId subscriptionId_ = 0;  // 本 client 的订阅句柄

    // 多节点负载均衡：各节点的 TcpClient 绑定到共享 IO 池中的某个 EventLoop
    struct Endpoint {
        std::string host;
        uint16_t port;
        std::shared_ptr<TcpClient> tcpClient;
    };
    bool connectNode(const RegistryNode& node, Endpoint& out);  // 连接单个节点，供首连与重建复用
    std::vector<Endpoint> endpoints_;
    mutable std::mutex endpointsMutex_;  // P1: 保护 endpoints_ 读写（订阅回调跨线程重建）
    std::atomic<size_t> rrIndex_{0};  // RR 索引
    LBPolicy lbPolicy_ = LBPolicy::RR;
    std::unique_ptr<ConsistentHash> consistentHash_;  // unique_ptr（含 mutex 不可拷贝）

    EventLoop* loop_;  // 单节点模式使用；多节点模式置 nullptr
    bool ownsClient_ = false;      // 是否成功声明了 TcpClient 的所有权
    bool borrowedTransport_ = false;  // true = TcpClient 来自连接池，析构时只清回调、不关连接
    bool invalid_ = false;        // 共享 TcpClient 导致构造失败（调用会立即返回错误）
    const char* invalidReason_ = "TcpClient already owned by another RpcAsyncClient";
    // Issue #8 fix: shared_ptr 支持 sendRequest 安全捕获副本，消除数据竞争
    std::shared_ptr<TcpClient> tcpClient_;  // 单节点/池模式使用
    std::atomic<bool> connected_;
    std::atomic<bool> disconnecting_{false};  // Issue #2 fix: 防止 sendRequest 与 disconnect 数据竞争
    std::atomic<bool> destroyed_{false};   // Issue #4 fix: 防止析构后定时器回调 UAF

    std::atomic<uint64_t> nextReqId_;

    std::mutex pendingMutex_;
    std::unordered_map<uint64_t, ResponsePromise> pendingPromises_;
    std::unordered_map<uint64_t, ResponseCallback> pendingCallbacks_;

    // reqId -> 定时器所在的 loop 与 timerId；响应/超时先到的一方负责撤销
    struct TimerHandle {
        EventLoop* loop = nullptr;
        uint64_t id = 0;
    };
    std::unordered_map<uint64_t, TimerHandle> pendingTimers_;

    std::atomic<bool> heartbeatRunning_{false};
    uint64_t heartbeatTimerId_ = 0;
    EventLoop* heartbeatLoop_ = nullptr;  // 心跳注册的 loop（可能与 loop_ 不同）

    // 拦截器链（新架构）
    InterceptorChain chain_;

    // 熔断器 + 限流器（不拥有所有权，兼容旧接口）
    CircuitBreaker* circuitBreaker_ = nullptr;
    TokenBucket* rateLimiter_ = nullptr;
};

} // namespace rpc

#endif
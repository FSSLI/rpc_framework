// src/client/rpc_async_client.cc
#include "client/rpc_async_client.h"
#include "discovery/service_registry.h"
#include "circuit_breaker/circuit_breaker.h"
#include "rate_limiter/token_bucket.h"
#include "interceptor/builtin_interceptors.h"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <iostream>
#include <cstdlib>
#include <ctime>
#include <random>
#include <algorithm>  // std::shuffle
#include <thread>     // std::hash<std::thread::id>

namespace rpc {

// ============================================================================
// 构造函数
// ============================================================================

RpcAsyncClient::RpcAsyncClient(const std::string& host, uint16_t port, int ioThreads,
                               EventLoopThreadPool* sharedIoPool,
                               CallbackExecutor* callbackExecutor)
    : sharedIoPool_(sharedIoPool),
      ioThreads_(std::max(1, ioThreads)),
      callbackExecutor_(callbackExecutor),
      host_(host), port_(port), loop_(nullptr), connected_(false), nextReqId_(1) {
}

RpcAsyncClient::RpcAsyncClient(std::shared_ptr<ServiceRegistry> registry,
                                 const std::string& serviceName, int ioThreads,
                                 EventLoopThreadPool* sharedIoPool,
                                 CallbackExecutor* callbackExecutor)
    : sharedIoPool_(sharedIoPool),
      ioThreads_(std::max(1, ioThreads)),
      callbackExecutor_(callbackExecutor),
      registry_(registry), serviceName_(serviceName),
      host_(), port_(0), loop_(nullptr), connected_(false), nextReqId_(1) {
    // P1: 订阅节点变更。使用按服务名的独立订阅句柄，多个 client 共享同一 registry 时互不覆盖。
    if (registry_ && !serviceName_.empty()) {
        subscriptionId_ = registry_->subscribe(
            serviceName_,
            [this](const std::string& svc, const std::vector<RegistryNode>& nodes) {
                if (!destroyed_.load()) onServiceChanged(svc, nodes);
            });
    }
}

RpcAsyncClient::RpcAsyncClient(std::shared_ptr<TcpClient> tcpClient,
                               EventLoopThreadPool* sharedIoPool,
                               CallbackExecutor* callbackExecutor)
    : sharedIoPool_(sharedIoPool),
      callbackExecutor_(callbackExecutor),
      host_(), port_(0),
      loop_(tcpClient ? tcpClient->getLoop() : nullptr),
      tcpClient_(std::move(tcpClient)),
      connected_(false),
      nextReqId_(1) {
    if (tcpClient_) {
        // 一个 TcpClient 只能被一个 RpcAsyncClient 绑定，否则两者回调互相覆盖
        if (!tcpClient_->tryClaim(this)) {
            invalid_ = true;
            ownsClient_ = false;
            tcpClient_.reset();
            loop_ = nullptr;
            return;
        }
        ownsClient_ = true;
        borrowedTransport_ = true;   // 来自连接池：析构时把连接还给池，不关闭
        setupCallbacks();
        // 检查连接是否已建立
        auto conn = tcpClient_->connection();
        connected_ = (conn != nullptr && conn->connected());
    }
}

RpcAsyncClient::~RpcAsyncClient() {
    // Issue #4 fix: 先设析构标志，防止外部 loop 的 pending 定时器回调 UAF
    destroyed_ = true;
    // P0: 只反注册本 client 的订阅，并等待在途回调退出；不影响共享 registry 的其他 client
    if (registry_ && subscriptionId_) {
        registry_->unsubscribe(subscriptionId_);
        subscriptionId_ = 0;
    }
    stopHeartbeat();
    auto claimed = ownsClient_ ? tcpClient_ : nullptr;  // disconnect() 会 reset，先留一份
    disconnect();
    if (claimed) claimed->releaseClaim(this);

    // 共享 IO 池比本对象活得久：析构时必须取消所有在途超时定时器，
    // 否则定时器触发时会回调已销毁的 this（handleTimeout 的 destroyed_ 检查
    // 只是兜底，这里主动撤销才是根因修复）
    RpcResponse errorResp;
    errorResp.set_success(false);
    errorResp.set_error_msg("client destroyed");

    std::unordered_map<uint64_t, ResponseCallback> staleCallbacks;
    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        for (auto& pair : pendingTimers_) {
            if (pair.second.loop && pair.second.id) {
                pair.second.loop->cancelTimer(pair.second.id);
            }
        }
        pendingTimers_.clear();

        // FIX: 清理所有 pending 请求，避免死等
        for (auto& pair : pendingPromises_) {
            try {
                pair.second.set_value(errorResp);
            } catch (...) {
                // promise 可能已经被设置过，忽略异常
            }
        }
        pendingPromises_.clear();
        staleCallbacks.swap(pendingCallbacks_);
    }

    // 析构时同步执行残留回调（锁外，避免回调内重入 asyncCall 自锁）
    for (auto& pair : staleCallbacks) {
        try {
            pair.second(errorResp);
        } catch (...) {
            // 回调异常，忽略
        }
    }
}

void RpcAsyncClient::submitCallback(ResponseCallback cb, const RpcResponse& response) {
    if (!cb) return;
    CallbackExecutor* exec = callbackExecutor_;  // 注入指针，构造后只读
    if (!exec) {
        std::lock_guard<std::mutex> lock(callbackExecutorMutex_);
        if (!ownedCallbackExecutor_) {
            ownedCallbackExecutor_ = std::make_unique<CallbackExecutor>(2, "RpcClientBiz");
            ownedCallbackExecutor_->start();
        }
        exec = ownedCallbackExecutor_.get();
    }
    // 按值捕获 cb 与 response，不捕获 this：client 先于业务回调销毁时也不会 UAF；
    // 且任务在独立业务线程池执行，慢回调不会队头阻塞 IO 线程的其它连接。
    exec->submit([cb, response]() {
        try {
            cb(response);
        } catch (...) {}
    });
}

// ============================================================================
// 公共回调设置（直接模式 + 池模式共用）
// ============================================================================

void RpcAsyncClient::setupCallbacks() {
    if (!tcpClient_) return;

    // 设置 TcpClient 级别回调（新连接自动继承）
    auto connCb = [this](const TcpConnectionPtr& conn) {
        connected_ = conn->connected();
    };
    tcpClient_->setConnectionCallback(connCb);

    auto msgCb = std::bind(&RpcAsyncClient::onMessage, this,
                           std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
    tcpClient_->setMessageCallback(msgCb);

    // 不注册 writeCompleteCallback：onWriteComplete 是空函数，
    // 注册了只会让每次 send 多一次 std::bind + 入队。
    (void)0;

    // 如果已有活跃连接，也直接设置回调（池模式下连接已建立）
    auto conn = tcpClient_->connection();
    if (conn) {
        conn->setConnectionCallback(connCb);
        conn->setMessageCallback(msgCb);
    }
}

// ============================================================================
// 连接
// ============================================================================

EventLoop* RpcAsyncClient::ensureIoLoop() {
    if (sharedIoPool_) {
        // 进程级共享 IO 池：start() 幂等且线程安全，支持多个 client 并发注入尚未启动的池。
        // 只共享 IO 线程，不共享连接；代价是同一 loop 上的连接串行排队（队头阻塞）。
        sharedIoPool_->start();
        return sharedIoPool_->getNextLoop();  // 原子轮询，任意线程安全
    }
    if (!ioPool_) {
        // 客户端没有 baseLoop（不需要 accept），传 nullptr 安全：
        // numThreads_ > 0 时 getNextLoop() 一定从 loops_ 中取，不会解引用 baseLoop_
        ioPool_ = std::make_unique<EventLoopThreadPool>(ioThreads_, "RpcClientIO");
        ioPool_->start();
    }
    return ioPool_->getNextLoop();  // 原子轮询，任意线程安全
}

bool RpcAsyncClient::connect() {
    if (invalid_) return false;
    // 池模式：TcpClient 已由外部池预建，直接返回连接状态
    if (borrowedTransport_) {
        return connected_.load();
    }
    if (registry_ && !serviceName_.empty()) {
        return connectViaRegistry();
    }
    return connectDirect();
}

bool RpcAsyncClient::connectNode(const RegistryNode& node, Endpoint& ep) {
    ep.host = node.host;
    ep.port = node.port;
    EventLoop* epLoop = ensureIoLoop();

    struct sockaddr_in serverAddr;
    memset(&serverAddr, 0, sizeof(serverAddr));
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(ep.port);
    if (inet_pton(AF_INET, ep.host.c_str(), &serverAddr.sin_addr) <= 0) {
        std::cerr << "RpcAsyncClient: invalid IP " << ep.host << std::endl;
        return false;
    }

    ep.tcpClient = std::make_shared<TcpClient>(epLoop, serverAddr);
    ep.tcpClient->setRetryOnDisconnect(true);

    auto promisePtr = std::make_shared<std::promise<bool>>();
    auto promiseSetPtr = std::make_shared<std::atomic<bool>>(false);
    auto future = promisePtr->get_future();

    ep.tcpClient->setConnectionCallback(
        [promisePtr, promiseSetPtr](const TcpConnectionPtr& conn) {
            bool expected = false;
            if (promiseSetPtr->compare_exchange_strong(expected, true)) {
                promisePtr->set_value(conn->connected());
            }
        });

    ep.tcpClient->connect();

    auto status = future.wait_for(std::chrono::milliseconds(3000));
    if (status != std::future_status::timeout && future.get()) {
        auto msgCb = std::bind(&RpcAsyncClient::onMessage, this,
                               std::placeholders::_1, std::placeholders::_2, std::placeholders::_3);
        ep.tcpClient->setMessageCallback(msgCb);
        auto conn = ep.tcpClient->connection();
        if (conn) conn->setMessageCallback(msgCb);
        // 注册中心模式下 connected_ 表示"client 仍有可用节点"，由 endpoints_ 决定
        // （connectViaRegistry / rebuildEndpoints 统一维护）。不能由单条 TCP 连接的
        // 断开回调清零：否则一个节点进程退出会把 watch 推来的合法节点变更挡在
        // onServiceChanged 之外，client 永远无法摘除已下线节点。
        ep.tcpClient->setConnectionCallback({});
        #ifndef RPC_SILENT
        std::cout << "RpcAsyncClient: connected to " << node.host << ":" << node.port << std::endl;
        #endif
        return true;
    }

    ep.tcpClient->stop();
    std::cerr << "RpcAsyncClient: failed to connect to " << node.host << ":" << node.port << std::endl;
    return false;
}

bool RpcAsyncClient::connectViaRegistry() {
    auto nodes = registry_->discover(serviceName_);
    if (nodes.empty()) {
        std::cerr << "RpcAsyncClient: no available nodes for " << serviceName_ << std::endl;
        return false;
    }

    int connected = 0;
    std::vector<Endpoint> fresh;
    for (const auto& node : nodes) {
        Endpoint ep;
        if (connectNode(node, ep)) {
            fresh.push_back(std::move(ep));
            ++connected;
        }
    }
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        endpoints_ = std::move(fresh);
        if (lbPolicy_ == LBPolicy::CONSISTENT_HASH && consistentHash_) {
            for (auto& ep : endpoints_) {
                consistentHash_->addNode(ep.host + ":" + std::to_string(ep.port));
            }
        }
    }

    if (connected == 0) {
        std::cerr << "RpcAsyncClient: all " << nodes.size() << " nodes unreachable" << std::endl;
        return false;
    }

    connected_ = true;
    #ifndef RPC_SILENT
    std::cout << "RpcAsyncClient: " << connected << "/" << nodes.size()
              << " nodes connected for " << serviceName_ << std::endl;
    #endif
    return true;
}

// ============================================================================
// P1: 服务发现节点变更订阅
// ============================================================================

void RpcAsyncClient::onServiceChanged(const std::string& serviceName,
                                      const std::vector<RegistryNode>& nodes) {
    if (destroyed_.load() || !connected_.load()) return;
    if (serviceName != serviceName_) return;
    #ifndef RPC_SILENT
    std::cout << "RpcAsyncClient: service changed, " << nodes.size()
              << " nodes for " << serviceName << std::endl;
    #endif
    rebuildEndpoints(nodes);
}

bool RpcAsyncClient::rebuildEndpoints(const std::vector<RegistryNode>& nodes) {
    // 三段式：
    //   ① 锁外建新连接（connectNode 内部等待 3s，持锁会阻塞 sendRequest）
    //   ② 短暂持锁交换 endpoints_
    //   ③ 锁外销毁旧连接（保留锁外销毁：避免回调重入，也防止慢 stop 长时间持锁；
    //      共享 IO 线程池后 stop() 不再 join 线程，原先的持锁 join 死锁风险消失）
    std::vector<Endpoint> fresh;
    fresh.reserve(nodes.size());
    int connected = 0;
    for (const auto& node : nodes) {
        Endpoint ep;
        if (connectNode(node, ep)) {
            fresh.push_back(std::move(ep));
            ++connected;
        }
    }
    if (connected == 0 && !nodes.empty()) {
        std::cerr << "RpcAsyncClient: rebuild failed, all nodes unreachable" << std::endl;
        return false;
    }

    std::vector<Endpoint> stale;
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        stale.swap(endpoints_);
        endpoints_.swap(fresh);

        consistentHash_.reset();
        if (lbPolicy_ == LBPolicy::CONSISTENT_HASH) {
            consistentHash_ = std::make_unique<ConsistentHash>(150);
            for (auto& ep : endpoints_) {
                consistentHash_->addNode(ep.host + ":" + std::to_string(ep.port));
            }
        }
        connected_ = !endpoints_.empty();
    }

    // 锁外销毁旧连接：只清回调 + 停 TcpClient，IO 线程由共享池统一管理
    for (auto& ep : stale) {
        if (ep.tcpClient) {
            ep.tcpClient->setConnectionCallback({});
            ep.tcpClient->setMessageCallback({});
            ep.tcpClient->stop();
        }
    }
    #ifndef RPC_SILENT
    std::cout << "RpcAsyncClient: rebuilt endpoints with " << endpoints_.size() << " nodes" << std::endl;
    #endif
    return true;
}

bool RpcAsyncClient::resolveEndpoint() {
    auto nodes = registry_->discover(serviceName_);
    if (nodes.empty()) {
        std::cerr << "RpcAsyncClient: no available nodes for " << serviceName_ << std::endl;
        return false;
    }

    // FIX: 使用 C++11 random 替代 srand/rand
    static thread_local std::random_device rd;
    static thread_local std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> dist(0, nodes.size() - 1);
    const auto& node = nodes[dist(gen)];

    host_ = node.host;
    port_ = node.port;

    #ifndef RPC_SILENT
    std::cout << "RpcAsyncClient: resolved " << serviceName_
              << " -> " << host_ << ":" << port_ << std::endl;
    #endif
    return true;
}

bool RpcAsyncClient::connectDirect() {
    loop_ = ensureIoLoop();

    struct sockaddr_in serverAddr;
    memset(&serverAddr, 0, sizeof(serverAddr));
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(port_);
    // Issue #8 fix: 检查 inet_pton 返回值，失败时立即退出
    if (inet_pton(AF_INET, host_.c_str(), &serverAddr.sin_addr) <= 0) {
        std::cerr << "RpcAsyncClient::connectDirect: invalid IP " << host_ << std::endl;
        loop_ = nullptr;
        return false;
    }

    tcpClient_ = std::make_shared<TcpClient>(loop_, serverAddr);
    ownsClient_ = tcpClient_->tryClaim(this);  // 自建客户端，必然成功

    // Issue #6 fix: 用 shared_ptr 管理 promise 和 atomic，避免栈变量被回调悬空引用
    auto promisePtr = std::make_shared<std::promise<bool>>();
    auto promiseSetPtr = std::make_shared<std::atomic<bool>>(false);
    auto connectFuture = promisePtr->get_future();

    // 先用基回调设置连接状态
    setupCallbacks();

    // 再覆盖连接回调加入 promise 通知（仅用于首次等待连接结果）
    auto baseConnCb = [this](const TcpConnectionPtr& conn) {
        connected_ = conn->connected();
    };
    tcpClient_->setConnectionCallback(
        [baseConnCb, promisePtr, promiseSetPtr](const TcpConnectionPtr& conn) {
            baseConnCb(conn);
            bool expected = false;
            if (promiseSetPtr->compare_exchange_strong(expected, true)) {
                promisePtr->set_value(conn->connected());
            }
        });

    // 启动连接（Connector 异步 connect + 自动重连）
    tcpClient_->connect();

    // 等待首次连接结果，超时 3 秒
    auto status = connectFuture.wait_for(std::chrono::milliseconds(3000));
    if (status == std::future_status::timeout) {
        bool expected = false;
        if (promiseSetPtr->compare_exchange_strong(expected, true)) {
            promisePtr->set_value(false);
        }
        // 先停 TcpClient（清 Connector 状态）再销毁，IO 线程由共享池统一管理
        tcpClient_->stop();
        tcpClient_.reset();
        loop_ = nullptr;
        std::cerr << "RpcAsyncClient: initial connection timeout" << std::endl;
        return false;
    }

    bool ok = connectFuture.get();
    if (!ok || !connected_) {
        tcpClient_->stop();
        tcpClient_.reset();
        loop_ = nullptr;
        return false;
    }
    // 连接成功后恢复纯净回调，释放 promise 相关 shared_ptr
    setupCallbacks();
    return true;
}

void RpcAsyncClient::disconnect() {
    disconnecting_ = true;

    // 清理多节点：锁内移出 endpoints_，锁外销毁（stop 不 join，IO 线程归共享池）
    std::vector<Endpoint> stale;
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        stale.swap(endpoints_);
    }
    for (auto& ep : stale) {
        if (lbPolicy_ == LBPolicy::CONSISTENT_HASH && consistentHash_) {
            consistentHash_->removeNode(ep.host + ":" + std::to_string(ep.port));
        }
        if (ep.tcpClient) {
            ep.tcpClient->setConnectionCallback({});
            ep.tcpClient->setMessageCallback({});
            ep.tcpClient->stop();
            ep.tcpClient.reset();
        }
    }

    // 清理单节点 — 先清除回调防止 pool 模式下 TcpConnection 回调 UAF
    if (tcpClient_) {
        if (ownsClient_) {
            tcpClient_->clearCallbacks();
            // 自建连接：彻底关闭；池借出的连接：保留给池复用
            if (!borrowedTransport_) {
                tcpClient_->disconnectPermanently();
            }
        }
        tcpClient_.reset();  // 只释放引用；所有权在析构函数里 releaseClaim
    }
    connected_ = false;
    loop_ = nullptr;
}

// ============================================================================
// 异步调用（带超时版本）
// ============================================================================

RpcAsyncClient::ResponseFuture RpcAsyncClient::asyncCall(
    const std::string& service_name,
    const std::string& method_name,
    const RpcRequest& request,
    int timeout_ms) {

    if (invalid_) {
        RpcResponse err;
        err.set_success(false);
        err.set_error_msg(invalidReason_);
        ResponsePromise promise;
        promise.set_value(err);
        return promise.get_future();
    }

    uint64_t reqId = nextReqId_.fetch_add(1);

    RpcRequest tracedReq = request;

    // 通过拦截器链执行——预检查、TraceID 注入由链中的拦截器处理
    if (chain_.size() > 0) {
        RpcResponse chainResp = chain_.execute(tracedReq, [&](RpcRequest& req) -> RpcResponse {
            return this->doCall(service_name, method_name, req, reqId, timeout_ms);
        });
        ResponsePromise promise;
        promise.set_value(chainResp);
        return promise.get_future();
    }

    // 无拦截器时：doCall 阻塞等待，结果包成 future 返回
    RpcResponse result = doCall(service_name, method_name, tracedReq, reqId, timeout_ms);
    ResponsePromise promise;
    promise.set_value(result);
    return promise.get_future();
}

RpcResponse RpcAsyncClient::doCall(
    const std::string& service_name,
    const std::string& method_name,
    RpcRequest& request,
    uint64_t reqId,
    int timeout_ms) {

    // 无拦截器链时，手动注入 trace-id（有链时由 TraceInterceptor 处理）
    if (chain_.size() == 0) {
        std::string traceId = std::to_string(reqId) + "-"
            + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-"
            + std::to_string(std::hash<std::thread::id>{}(std::this_thread::get_id()));
        (*request.mutable_metadata())["trace-id"] = traceId;
    }

    ResponsePromise promise;
    ResponseFuture future = promise.get_future();

    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        pendingPromises_[reqId] = std::move(promise);
    }

    // 注册超时定时器（加锁取 tcpClient 副本，避免与重建竞争）
    EventLoop* timeoutLoop = loop_;
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        if (!endpoints_.empty() && endpoints_[0].tcpClient) {
            timeoutLoop = endpoints_[0].tcpClient->getLoop();
        }
    }
    // P0 竞态修复：保存 timerId，响应先到时可取消迟到定时器
    registerTimeoutTimer(reqId, timeout_ms, timeoutLoop);

    std::string packet = Codec::encodeRequest(request, reqId, service_name, method_name);
    if (packet.empty()) {
        handleTimeout(reqId);
    } else {
        sendRequest(reqId, packet, service_name + "/" + method_name);
    }

    return future.get();
}

void RpcAsyncClient::asyncCall(
    const std::string& service_name,
    const std::string& method_name,
    const RpcRequest& request,
    ResponseCallback cb,
    int timeout_ms) {

    if (invalid_) {
        RpcResponse err;
        err.set_success(false);
        err.set_error_msg(invalidReason_);
        if (cb) cb(err);
        return;
    }

    uint64_t reqId = nextReqId_.fetch_add(1);
    RpcRequest tracedReq = request;

    // 通过拦截器链执行
    if (chain_.size() > 0) {
        RpcResponse chainResp = chain_.execute(tracedReq, [&](RpcRequest& req) -> RpcResponse {
            return this->doCall(service_name, method_name, req, reqId, timeout_ms);
        });
        cb(chainResp);
        return;
    }

    // 无拦截器路径
    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        pendingCallbacks_[reqId] = std::move(cb);
    }

    EventLoop* timeoutLoop = loop_;
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        if (!endpoints_.empty() && endpoints_[0].tcpClient) {
            timeoutLoop = endpoints_[0].tcpClient->getLoop();
        }
    }
    // P0 竞态修复：callback 路径同样保存 timerId
    registerTimeoutTimer(reqId, timeout_ms, timeoutLoop);

    std::string packet = Codec::encodeRequest(tracedReq, reqId, service_name, method_name);
    if (packet.empty()) {
        handleTimeout(reqId);
    } else {
        sendRequest(reqId, packet, service_name + "/" + method_name);
    }
}

void RpcAsyncClient::setCircuitBreaker(CircuitBreaker* cb) {
    circuitBreaker_ = cb;
    chain_.addInterceptor(std::make_shared<CircuitBreakerInterceptor>(cb));
}

void RpcAsyncClient::setRateLimiter(TokenBucket* limiter) {
    rateLimiter_ = limiter;
    chain_.addInterceptor(std::make_shared<RateLimitInterceptor>(limiter));
}

void RpcAsyncClient::setLBPolicy(LBPolicy p, int virtualNodes) {
    lbPolicy_ = p;
    if (p == LBPolicy::CONSISTENT_HASH) {
        consistentHash_ = std::make_unique<ConsistentHash>(virtualNodes);
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        for (auto& ep : endpoints_) {
            consistentHash_->addNode(ep.host + ":" + std::to_string(ep.port));
        }
    } else {
        consistentHash_.reset();
    }
}

std::shared_ptr<TcpClient> RpcAsyncClient::getTcpClient(const std::string& hashKey) {
    std::lock_guard<std::mutex> lock(endpointsMutex_);
    size_t sz = endpoints_.size();
    if (sz == 0) return tcpClient_;

    if (lbPolicy_ == LBPolicy::CONSISTENT_HASH && consistentHash_ && !hashKey.empty()) {
        std::string node = consistentHash_->getNode(hashKey);
        for (auto& ep : endpoints_) {
            if (ep.host + ":" + std::to_string(ep.port) == node) {
                return ep.tcpClient;
            }
        }
        // 哈希环未命中，fallback 轮询
    }
    // 默认轮询
    size_t idx = rrIndex_.fetch_add(1, std::memory_order_relaxed) % sz;
    return endpoints_[idx].tcpClient;
}

void RpcAsyncClient::sendRequest(uint64_t req_id, const std::string& packet, const std::string& hashKey) {
    auto client = getTcpClient(hashKey);
    if (disconnecting_.load() || !client) {
        handleTimeout(req_id);
        return;
    }
    auto conn = client->connection();
    if (!conn) {
        handleTimeout(req_id);
        return;
    }
    conn->send(packet);
}

// ============================================================================
// 超时定时器管理（P0 竞态修复）
// ============================================================================

void RpcAsyncClient::registerTimeoutTimer(uint64_t reqId, int timeout_ms, EventLoop* loop) {
    if (timeout_ms <= 0 || !loop) return;

    uint64_t timerId = loop->runAfter(timeout_ms / 1000.0, [this, reqId]() {
        handleTimeout(reqId);
    });

    bool alreadyFired = false;
    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        pendingTimers_[reqId] = TimerHandle{loop, timerId};
        // 极短超时下定时器可能在注册期间就触发并清掉 pending，
        // 此时不能再留一个指向已触发定时器的句柄
        if (pendingPromises_.find(reqId) == pendingPromises_.end() &&
            pendingCallbacks_.find(reqId) == pendingCallbacks_.end()) {
            pendingTimers_.erase(reqId);
            alreadyFired = true;
        }
    }
    if (alreadyFired) loop->cancelTimer(timerId);
}

void RpcAsyncClient::cancelTimeoutTimer(uint64_t reqId) {
    TimerHandle handle{nullptr, 0};
    {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        auto it = pendingTimers_.find(reqId);
        if (it == pendingTimers_.end()) return;
        handle = it->second;
        pendingTimers_.erase(it);
    }
    if (handle.loop && handle.id) handle.loop->cancelTimer(handle.id);
}

// ============================================================================
// 超时处理
// ============================================================================

void RpcAsyncClient::handleTimeout(uint64_t req_id) {
    // Issue #4 fix: 对象已析构则直接返回，防止访问已销毁成员
    if (destroyed_.load()) return;

    TimerHandle handle{nullptr, 0};
    ResponseCallback timeoutCallback;
    RpcResponse callbackErrorResp;

    {
    std::lock_guard<std::mutex> lock(pendingMutex_);

    // 一次性定时器已触发，撤销句柄映射（若由 sendRequest 失败直接调用，则取消定时器）
    auto timerIt = pendingTimers_.find(req_id);
    if (timerIt != pendingTimers_.end()) {
        handle = timerIt->second;
        pendingTimers_.erase(timerIt);
    }
    if (handle.loop && handle.id) handle.loop->cancelTimer(handle.id);

    // 关键修复：只有 pending 仍在才算真实超时。
    // 响应先到时 pending 已被 erase，迟到的定时器不得再污染熔断器。
    // cancelTimer 取的是 EventLoop 的 timerMutex_，与 pendingMutex_ 无反向锁序。
    auto promiseIt = pendingPromises_.find(req_id);
    auto callbackIt = pendingCallbacks_.find(req_id);
    const bool realTimeout = (promiseIt != pendingPromises_.end()) ||
                             (callbackIt != pendingCallbacks_.end());
    if (realTimeout && circuitBreaker_) {
        circuitBreaker_->recordFailure();
    }

    if (promiseIt != pendingPromises_.end()) {
        RpcResponse errorResp;
        errorResp.set_success(false);
        errorResp.set_error_msg("request timeout");

        auto promise = std::move(promiseIt->second);
        pendingPromises_.erase(promiseIt);

        try {
            promise.set_value(errorResp);
        } catch (...) {}
        return;
    }

    if (callbackIt != pendingCallbacks_.end()) {
        callbackErrorResp.set_success(false);
        callbackErrorResp.set_error_msg("request timeout");
        timeoutCallback = std::move(callbackIt->second);
        pendingCallbacks_.erase(callbackIt);
    }
    }  // 释放 pendingMutex_ 后再投递业务回调，避免回调内重入 asyncCall 自锁

    if (timeoutCallback) submitCallback(std::move(timeoutCallback), callbackErrorResp);
}

// ============================================================================
// 消息处理
// ============================================================================

void RpcAsyncClient::onConnection(const TcpConnectionPtr& conn) {
}

void RpcAsyncClient::onMessage(const TcpConnectionPtr& conn, Buffer* buf, int64_t) {
    DecodedPacket decoded;
    while (Codec::decode(*buf, decoded)) {
        if (decoded.msg_type == MsgType::RESPONSE) {
            handleResponse(decoded);
        }
    }
}

void RpcAsyncClient::handleResponse(const DecodedPacket& packet) {
    uint64_t reqId = packet.req_id;

    // 响应先到：撤销超时定时器，迟到的回调不再有机会执行
    cancelTimeoutTimer(reqId);

    ResponseCallback responseCallback;
    {
    std::lock_guard<std::mutex> lock(pendingMutex_);

    auto promiseIt = pendingPromises_.find(reqId);
    auto callbackIt = pendingCallbacks_.find(reqId);
    const bool stillPending = (promiseIt != pendingPromises_.end()) ||
                              (callbackIt != pendingCallbacks_.end());

    // Issue #7 fix: 熔断只计网络/系统级失败，业务 error 不触发
    // P0 配套：只有请求仍在 pending 才记结果，超时后迟到的响应不得记成功
    if (stillPending && circuitBreaker_) {
        if (packet.network_status == Status::SUCCESS) {
            circuitBreaker_->recordSuccess();
        } else {
            circuitBreaker_->recordFailure();
        }
    }

    if (promiseIt != pendingPromises_.end()) {
        auto promise = std::move(promiseIt->second);
        pendingPromises_.erase(promiseIt);

        try {
            promise.set_value(packet.rpc_response);
        } catch (...) {}
        return;
    }

    if (callbackIt != pendingCallbacks_.end()) {
        responseCallback = std::move(callbackIt->second);
        pendingCallbacks_.erase(callbackIt);
    }
    }  // 释放 pendingMutex_ 后再投递业务回调，避免回调内重入 asyncCall 自锁

    if (responseCallback) submitCallback(std::move(responseCallback), packet.rpc_response);
}

void RpcAsyncClient::onWriteComplete(const TcpConnectionPtr& conn) {
}

// ============================================================================
// 心跳
// ============================================================================

bool RpcAsyncClient::connected() const {
    std::lock_guard<std::mutex> lock(endpointsMutex_);
    if (!endpoints_.empty()) {
        // 多节点模式：任一节点连接即视为就绪
        for (auto& ep : endpoints_) {
            auto conn = ep.tcpClient ? ep.tcpClient->connection() : nullptr;
            if (conn && conn->connected()) return true;
        }
        return false;
    }
    return connected_;
}

void RpcAsyncClient::startHeartbeat(double intervalSeconds) {
    // 确定心跳注册的目标 EventLoop（加锁取指针）
    EventLoop* hbLoop = loop_;
    {
        std::lock_guard<std::mutex> lock(endpointsMutex_);
        if (!endpoints_.empty() && endpoints_[0].tcpClient) {
            hbLoop = endpoints_[0].tcpClient->getLoop();
        }
    }
    if (hbLoop && !heartbeatRunning_.exchange(true)) {
        heartbeatLoop_ = hbLoop;  // track which loop the timer is on
        auto client = tcpClient_;
        heartbeatTimerId_ = hbLoop->runEvery(intervalSeconds, [this, client]() {
            if (destroyed_.load()) return;  // 共享 IO 池比 client 活得久，防 UAF
            auto conn = client ? client->connection() : nullptr;
            if (connected_ && conn) {
                rpc::Heartbeat hb;
                hb.set_service_name("client");
                hb.set_node_id("node_1");
                hb.set_timestamp(std::time(nullptr));

                std::string packet = Codec::encodeHeartbeat(hb, 0);
                conn->send(packet);
            }
        });
    }
}

void RpcAsyncClient::stopHeartbeat() {
    if (heartbeatRunning_.exchange(false) && heartbeatLoop_) {
        heartbeatLoop_->cancelTimer(heartbeatTimerId_);
        heartbeatLoop_ = nullptr;
    }
}

} // namespace rpc
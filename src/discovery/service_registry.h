// src/discovery/service_registry.h
#ifndef SERVICE_REGISTRY_H
#define SERVICE_REGISTRY_H

#include <string>
#include <vector>
#include <functional>
#include <memory>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <unordered_map>
#include <cstdint>

namespace rpc {

// 重命名避免和 Protobuf 生成的 ServiceNode 冲突
struct RegistryNode {
    std::string serviceName;
    std::string nodeId;
    std::string host;
    uint16_t port;
    uint64_t registerTime;
    uint64_t lastHeartbeat;
};

class ServiceRegistry {
public:
    virtual ~ServiceRegistry() = default;

    virtual bool registerService(const RegistryNode& node) = 0;
    virtual bool deregisterService(const std::string& serviceName,
                                    const std::string& nodeId) = 0;
    virtual std::vector<RegistryNode> discover(const std::string& serviceName) = 0;
    virtual bool heartbeat(const std::string& serviceName,
                           const std::string& nodeId) = 0;

    using ServiceChangeCallback = std::function<void(const std::string& serviceName,
                                                      const std::vector<RegistryNode>& nodes)>;
    using SubscriptionId = uint64_t;

    // 兼容旧的单播接口：等价于注册一个全局回调，再次设置会覆盖前一个
    void setServiceChangeCallback(const ServiceChangeCallback& cb);

    // 按服务名订阅变更，每个 client 持有独立句柄，互不覆盖
    SubscriptionId subscribe(const std::string& serviceName,
                             const ServiceChangeCallback& cb);
    // 反注册并等待正在执行的回调返回，避免回调访问已销毁的订阅者
    void unsubscribe(SubscriptionId id);

protected:
    // 派生类在节点数据变化时调用（必须在各自数据锁外调用）
    void notify(const std::string& serviceName,
                const std::vector<RegistryNode>& nodes);
    // 供派生类在触发全量 discover 前判断是否需要通知
    bool hasSubscribers(const std::string& serviceName) const;

private:
    struct Subscription {
        std::string serviceName;  // 空字符串 = 全局监听（兼容旧单播接口）
        ServiceChangeCallback cb;
        std::atomic<bool> active{true};
        std::atomic<int> inFlight{0};
        std::mutex cvMutex;
        std::condition_variable cv;
    };

    mutable std::mutex subMutex_;
    std::unordered_map<SubscriptionId, std::shared_ptr<Subscription>> subscriptions_;
    SubscriptionId nextSubId_ = 1;
    SubscriptionId legacySubId_ = 0;
};

} // namespace rpc

#endif

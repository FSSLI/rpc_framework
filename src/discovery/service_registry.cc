// src/discovery/service_registry.cc
// 订阅分发公共实现：多播（按 serviceName）+ 旧单播接口兼容
#include "discovery/service_registry.h"

namespace rpc {

ServiceRegistry::SubscriptionId ServiceRegistry::subscribe(
    const std::string& serviceName, const ServiceChangeCallback& cb) {
    std::lock_guard<std::mutex> lock(subMutex_);
    SubscriptionId id = nextSubId_++;
    auto sub = std::make_shared<Subscription>();
    sub->serviceName = serviceName;
    sub->cb = cb;
    subscriptions_[id] = std::move(sub);
    return id;
}

void ServiceRegistry::unsubscribe(SubscriptionId id) {
    std::shared_ptr<Subscription> sub;
    {
        std::lock_guard<std::mutex> lock(subMutex_);
        auto it = subscriptions_.find(id);
        if (it == subscriptions_.end()) return;
        sub = it->second;
        subscriptions_.erase(it);
    }
    // 先置失效，使已拷贝到通知列表中的回调不再执行；
    // 再等待在途回调跑完，保证订阅者的 this 不会在回调中被销毁。
    sub->active.store(false, std::memory_order_release);
    std::unique_lock<std::mutex> lk(sub->cvMutex);
    sub->cv.wait(lk, [&sub]() {
        return sub->inFlight.load(std::memory_order_acquire) == 0;
    });
}

void ServiceRegistry::setServiceChangeCallback(const ServiceChangeCallback& cb) {
    SubscriptionId oldId = 0;
    {
        std::lock_guard<std::mutex> lock(subMutex_);
        oldId = legacySubId_;
        legacySubId_ = 0;
        if (cb) {
            legacySubId_ = nextSubId_++;
            auto sub = std::make_shared<Subscription>();
            sub->serviceName.clear();  // 全局监听
            sub->cb = cb;
            subscriptions_[legacySubId_] = std::move(sub);
        }
    }
    if (oldId) unsubscribe(oldId);
}

bool ServiceRegistry::hasSubscribers(const std::string& serviceName) const {
    std::lock_guard<std::mutex> lock(subMutex_);
    for (const auto& kv : subscriptions_) {
        if (kv.second->active.load(std::memory_order_acquire) &&
            (kv.second->serviceName.empty() || kv.second->serviceName == serviceName)) {
            return true;
        }
    }
    return false;
}

void ServiceRegistry::notify(const std::string& serviceName,
                             const std::vector<RegistryNode>& nodes) {
    std::vector<std::shared_ptr<Subscription>> targets;
    {
        std::lock_guard<std::mutex> lock(subMutex_);
        for (const auto& kv : subscriptions_) {
            const auto& sub = kv.second;
            if (sub->active.load(std::memory_order_acquire) &&
                (sub->serviceName.empty() || sub->serviceName == serviceName)) {
                targets.push_back(sub);
            }
        }
    }

    // 锁外回调：允许回调内部再次 subscribe/unsubscribe/notify，不自锁
    for (const auto& sub : targets) {
        sub->inFlight.fetch_add(1, std::memory_order_acq_rel);
        if (sub->active.load(std::memory_order_acquire) && sub->cb) {
            sub->cb(serviceName, nodes);
        }
        if (sub->inFlight.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            std::lock_guard<std::mutex> lk(sub->cvMutex);
            sub->cv.notify_all();
        }
    }
}

} // namespace rpc

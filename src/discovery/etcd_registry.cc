// src/discovery/etcd_registry.cc
#ifdef HAS_ETCD

#include "discovery/etcd_registry.h"
#include <etcd/Client.hpp>
#include <etcd/KeepAlive.hpp>
#include <etcd/Watcher.hpp>
#include <iostream>
#include <sstream>
#include <nlohmann/json.hpp>  // 需安装 nlohmann-json

using json = nlohmann::json;

namespace rpc {

// JSON 序列化/反序列化 RegistryNode
static std::string nodeToJson(const RegistryNode& node) {
    json j;
    j["serviceName"] = node.serviceName;
    j["nodeId"] = node.nodeId;
    j["host"] = node.host;
    j["port"] = node.port;
    j["registerTime"] = node.registerTime;
    j["lastHeartbeat"] = node.lastHeartbeat;
    return j.dump();
}

static RegistryNode jsonToNode(const std::string& key, const std::string& value) {
    RegistryNode node;
    try {
        json j = json::parse(value);
        node.serviceName = j.value("serviceName", "");
        node.nodeId = j.value("nodeId", "");
        node.host = j.value("host", "");
        node.port = j.value("port", 0);
        node.registerTime = j.value("registerTime", uint64_t(0));
        node.lastHeartbeat = j.value("lastHeartbeat", uint64_t(0));
    } catch (...) {
        std::cerr << "EtcdRegistry: failed to parse JSON for key " << key << std::endl;
    }
    return node;
}

// ============================================================================

EtcdRegistry::EtcdRegistry(const std::string& etcdEndpoints,
                           int64_t leaseTTLSeconds,
                           const std::string& keyPrefix)
    : endpoints_(etcdEndpoints),
      leaseTTL_(leaseTTLSeconds),
      prefix_(keyPrefix) {
    client_ = std::make_unique<etcd::Client>(etcdEndpoints);
    // 创建租约并启动 keep-alive
    auto lease = client_->leasegrant(leaseTTL_).get();
    if (lease.is_ok()) {
        leaseId_ = lease.value().lease();
        // 后台 keep-alive 线程
        keepAliveThread_ = std::make_unique<std::thread>([this]() {
            etcd::KeepAlive ka(*client_, 3, leaseId_);
            while (running_.load()) {
                ka.Check();
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
        });
    }
}

EtcdRegistry::~EtcdRegistry() {
    running_ = false;
    // 先取消所有 watch 让 Wait() 返回，再 join 线程；顺序反了会卡在 join 上。
    stopAllWatchers();
    if (keepAliveThread_ && keepAliveThread_->joinable()) {
        keepAliveThread_->join();
    }
}

std::string EtcdRegistry::nodeKey(const std::string& serviceName,
                                   const std::string& nodeId) const {
    return prefix_ + "/" + serviceName + "/" + nodeId;
}

std::string EtcdRegistry::servicePrefix(const std::string& serviceName) const {
    return prefix_ + "/" + serviceName + "/";
}

bool EtcdRegistry::registerService(const RegistryNode& node) {
    std::string key = nodeKey(node.serviceName, node.nodeId);
    std::string value = nodeToJson(node);
    auto resp = client_->put(key, value, leaseId_).get();
    if (!resp.is_ok()) return false;


    std::cout << "EtcdRegistry: registered " << key << " (lease=" << leaseId_ << ")" << std::endl;

    // 通知变更
    notifyChange(node.serviceName);

    // 首次注册该服务时启动 Watch
    startWatchLoop(node.serviceName);
    return true;
}

bool EtcdRegistry::deregisterService(const std::string& serviceName,
                                      const std::string& nodeId) {
    std::string key = nodeKey(serviceName, nodeId);
    auto resp = client_->rm(key).get();
    bool ok = resp.is_ok();
    if (ok) {
        std::cout << "EtcdRegistry: deregistered " << key << std::endl;
        notifyChange(serviceName);
    }
    return ok;
}

std::vector<RegistryNode> EtcdRegistry::doDiscover(const std::string& serviceName) {
    std::string prefix = servicePrefix(serviceName);
    auto resp = client_->ls(prefix).get();
    std::vector<RegistryNode> nodes;
    if (resp.is_ok()) {
        for (auto& kv : resp.values()) {
            // kv.key(): "/rpc/services/EchoService/node1"
            // kv.as_string(): JSON of RegistryNode
            std::string key = kv.key();
            nodes.push_back(jsonToNode(key, kv.as_string()));
        }
    }
    return nodes;
}

std::vector<RegistryNode> EtcdRegistry::discover(const std::string& serviceName) {
    // P1: 客户端只 discover 不 register，watch 原本只在 registerService 里启动，
    // 导致纯消费方永远收不到变更。首次 discover 时按需启动 watch。
    startWatchLoop(serviceName);
    return doDiscover(serviceName);
}

bool EtcdRegistry::heartbeat(const std::string& serviceName,
                              const std::string& nodeId) {
    // etcd lease keep-alive 已自动续约，无需手动心跳
    (void)serviceName;
    (void)nodeId;
    return true;
}

void EtcdRegistry::setServiceChangeCallback(const ServiceChangeCallback& cb) {
    changeCallback_ = cb;
}

void EtcdRegistry::startWatchLoop(const std::string& serviceName) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (watches_.count(serviceName)) return;  // 已在监听

    std::string prefix = servicePrefix(serviceName);

    // 关键修复 1：旧代码 `Watcher(*client_, prefix, 0)` 的 0 被解析成空 callback，
    // 事件全被丢弃；且 Wait() 只在 watch 停止时返回，不是每次事件返回。
    // 正确用法：构造时传事件回调，回调里做全量 discover。
    // 关键修复 2：recursive=true 才会监听前缀下所有节点；默认 false 只监听精确 key，
    // 而节点实际在 <prefix>/<nodeId>，所以旧代码连事件都收不到。
    // 注意：Watcher 构造时内部已启动 task_ 线程跑回调，无需额外包一层线程。
    auto watcher = std::make_unique<etcd::Watcher>(
        *client_, prefix,
        [this, serviceName](etcd::Response) {
            if (!running_.load()) return;
            notifyChange(serviceName);   // 回调在 etcd 内部 task_ 线程执行
        },
        true);  // recursive: 监听前缀

    watches_[serviceName] = std::move(watcher);
}

void EtcdRegistry::notifyChange(const std::string& serviceName) {
    // 用 doDiscover 而非 discover：避免回调线程里再次 startWatchLoop 拿 mutex_ 自锁。
    if (!changeCallback_) return;
    auto nodes = doDiscover(serviceName);
    changeCallback_(serviceName, nodes);
}

void EtcdRegistry::stopAllWatchers() {
    // Cancel() 内部会调 Wait() → task_.join()，等内部回调线程退出后才返回。
    // 这样析构时不会再有回调访问已销毁的 this（消除旧 detach 方案的 UAF）。
    for (auto& kv : watches_) {
        if (kv.second) kv.second->Cancel();
    }
    // Watcher 内部持有 client_ 的引用，必须先于 client_ 释放。
    // 成员声明顺序：client_ 在 watches_ 之前 → 析构逆序 watches_ 先析构，本就正确；
    // 这里显式清空确保时机确定。
    watches_.clear();
}

} // namespace rpc

#endif // HAS_ETCD

// tests/test_multi_client_shared_registry.cc
// P0: 多个 client 共享同一个 ServiceRegistry（按服务名多播订阅）
//
// 修复前：registry 只有一个 changeCallback_，后构造的 client 覆盖前一个，
//         任一 client 析构时 setServiceChangeCallback({}) 会清空所有订阅。
// 验证点：
//   A. 8 个订阅者跨 2 个服务互不覆盖，服务名隔离，旧单播接口兼容
//   B. 2 个真实 RpcAsyncClient 共享 registry，节点变更均感知；析构其中一个不影响另一个
//   C. unsubscribe 等待在途回调退出（防 UAF）+ 并发构造/析构 client 无死锁

#include "discovery/memory_registry.h"
#include "client/rpc_async_client.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"
#include "network/event_loop.h"
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <thread>
#include <vector>

using namespace rpc;

class SharedEchoService : public RpcService {
public:
    explicit SharedEchoService(int nodeId) : nodeId_(nodeId) {
        registerMethod("Echo", [this](const RpcRequest& req, RpcResponse* resp) {
            EchoRequest echoReq;
            if (!echoReq.ParseFromString(req.payload())) {
                resp->set_success(false);
                resp->set_error_msg("parse failed");
                return;
            }
            EchoResponse echoResp;
            echoResp.set_message("node" + std::to_string(nodeId_));
            resp->set_success(true);
            resp->set_payload(echoResp.SerializeAsString());
        });
    }
    std::string serviceName() const override { return "EchoService"; }
private:
    int nodeId_;
};

struct ServerInstance {
    std::thread thread;
    std::atomic<bool>* quit = nullptr;
};

static ServerInstance startServer(int port, int nodeId) {
    auto quit = new std::atomic<bool>(false);
    std::thread t([port, nodeId, quit]() {
        EventLoop loop;
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = INADDR_ANY;
        RpcServer server(&loop, addr);
        server.registerService(std::make_shared<SharedEchoService>(nodeId));
        server.start();
        loop.runEvery(0.05, [&]() { if (quit->load()) loop.quit(); });
        loop.loop();
    });
    return {std::move(t), quit};
}

static void stopServer(ServerInstance& si) {
    si.quit->store(true);
    if (si.thread.joinable()) si.thread.join();
    delete si.quit;
}

static std::vector<int> probeNodes(RpcAsyncClient& client, int count) {
    std::vector<int> hits(3, 0);
    for (int i = 0; i < count; ++i) {
        EchoRequest echoReq;
        echoReq.set_message("probe");
        RpcRequest req;
        req.set_payload(echoReq.SerializeAsString());
        auto resp = client.asyncCall("EchoService", "Echo", req, 3000).get();
        if (!resp.success()) continue;
        EchoResponse echoResp;
        if (!echoResp.ParseFromString(resp.payload())) continue;
        if (echoResp.message() == "node1") ++hits[1];
        else if (echoResp.message() == "node2") ++hits[2];
    }
    return hits;
}

static void testMulticastIsolation() {
    std::cout << "  [A] multicast subscription & service isolation" << std::endl;
    auto reg = std::make_shared<MemoryRegistry>();
    std::atomic<int> hitsA[5] = {};
    std::atomic<int> hitsB[3] = {};
    std::atomic<int> legacyHits{0};
    ServiceRegistry::SubscriptionId idsA[5], idsB[3];

    for (int i = 0; i < 5; ++i) {
        idsA[i] = reg->subscribe("SvcA", [&, i](const std::string& svc,
                                                const std::vector<RegistryNode>&) {
            if (svc == "SvcA") hitsA[i].fetch_add(1);
        });
    }
    for (int i = 0; i < 3; ++i) {
        idsB[i] = reg->subscribe("SvcB", [&, i](const std::string& svc,
                                                const std::vector<RegistryNode>&) {
            if (svc == "SvcB") hitsB[i].fetch_add(1);
        });
    }
    // 旧单播接口仍然可用，作为全局监听
    reg->setServiceChangeCallback([&](const std::string&, const std::vector<RegistryNode>&) {
        legacyHits.fetch_add(1);
    });

    reg->registerService({"SvcA", "a1", "127.0.0.1", 19981, 0, 0});
    for (int i = 0; i < 5; ++i) assert(hitsA[i].load() == 1);
    for (int i = 0; i < 3; ++i) assert(hitsB[i].load() == 0);
    assert(legacyHits.load() == 1);

    // 反注册 SvcA 的一个订阅者，模拟 client 析构
    reg->unsubscribe(idsA[2]);
    reg->registerService({"SvcB", "b1", "127.0.0.1", 19982, 0, 0});
    for (int i = 0; i < 5; ++i) assert(hitsA[i].load() == 1);  // 服务名隔离：SvcA 不收 SvcB 事件
    for (int i = 0; i < 3; ++i) assert(hitsB[i].load() == 1);
    assert(legacyHits.load() == 2);  // 旧全局回调两个服务都收

    // 清空旧单播回调，不影响任何多播订阅者
    reg->setServiceChangeCallback({});
    reg->registerService({"SvcA", "a2", "127.0.0.1", 19981, 0, 0});
    for (int i = 0; i < 5; ++i) assert(hitsA[i].load() == (i == 2 ? 1 : 2));
    for (int i = 0; i < 3; ++i) assert(hitsB[i].load() == 1);
    assert(legacyHits.load() == 2);

    for (auto id : idsA) reg->unsubscribe(id);
    for (auto id : idsB) reg->unsubscribe(id);
    reg->registerService({"SvcA", "a3", "127.0.0.1", 19981, 0, 0});
    for (int i = 0; i < 5; ++i) assert(hitsA[i].load() == (i == 2 ? 1 : 2));
}

static void testRealClientsEndToEnd() {
    std::cout << "  [B] real clients sharing one registry" << std::endl;
    auto s1 = startServer(19983, 1);
    auto s2 = startServer(19984, 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto reg = std::make_shared<MemoryRegistry>();
    reg->registerService({"EchoService", "node1", "127.0.0.1", 19983, 0, 0});

    RpcAsyncClient client2(reg, "EchoService");
    assert(client2.connect());
    {
        RpcAsyncClient client1(reg, "EchoService");
        assert(client1.connect());

        auto b1 = probeNodes(client1, 6);
        auto b2 = probeNodes(client2, 6);
        assert(b1[1] == 6 && b2[1] == 6);

        // 新节点上线：两个 client 都应重建 endpoints
        reg->registerService({"EchoService", "node2", "127.0.0.1", 19984, 0, 0});
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        auto a1 = probeNodes(client1, 12);
        auto a2 = probeNodes(client2, 12);
        std::cout << "    client1 node1=" << a1[1] << " node2=" << a1[2]
                  << " | client2 node1=" << a2[1] << " node2=" << a2[2] << std::endl;
        assert(a1[2] > 0 && a2[2] > 0);
    }  // client1 析构并反注册自己的订阅，不得清空 client2 的订阅

    reg->deregisterService("EchoService", "node1");
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto afterRemove = probeNodes(client2, 8);
    std::cout << "    after client1 gone: client2 node1=" << afterRemove[1]
              << " node2=" << afterRemove[2] << std::endl;
    assert(afterRemove[1] == 0 && afterRemove[2] == 8);

    client2.disconnect();
    stopServer(s1);
    stopServer(s2);
}

static void testUnsubscribeWaitsInFlightCallback() {
    std::cout << "  [C] unsubscribe waits for in-flight callback" << std::endl;
    auto reg = std::make_shared<MemoryRegistry>();
    std::atomic<bool> inCb{false};
    std::atomic<bool> cbFinished{false};
    auto id = reg->subscribe("SvcC", [&](const std::string&, const std::vector<RegistryNode>&) {
        inCb.store(true);
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        cbFinished.store(true);
    });

    std::thread notifier([&]() {
        reg->registerService({"SvcC", "n1", "127.0.0.1", 19985, 0, 0});
    });
    while (!inCb.load()) std::this_thread::sleep_for(std::chrono::milliseconds(1));

    std::thread unsub([&]() { reg->unsubscribe(id); });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    assert(!cbFinished.load());  // 回调未跑完时 unsubscribe 必须仍在等待
    notifier.join();
    unsub.join();
    assert(cbFinished.load());   // unsubscribe 返回时回调已结束，无 UAF 窗口

    // 并发构造/销毁 client 与节点变更同时进行
    std::thread churn([&]() {
        for (int i = 0; i < 20; ++i) {
            RpcAsyncClient c(reg, "SvcE");
        }
    });
    std::thread changes([&]() {
        for (int i = 0; i < 40; ++i) {
            reg->registerService({"SvcE", "n" + std::to_string(i), "127.0.0.1", 19986, 0, 0});
        }
    });
    churn.join();
    changes.join();
}

int main() {
    std::cout << "=== P0: multi-client shared ServiceRegistry ===" << std::endl;
    testMulticastIsolation();
    testRealClientsEndToEnd();
    testUnsubscribeWaitsInFlightCallback();
    std::cout << "  P0 multi-client registry test passed" << std::endl;
    return 0;
}

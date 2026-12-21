// tests/test_service_change_subscribe.cc
// P1: 客户端订阅节点变更 —— 新节点上线后客户端自动建连并纳入负载均衡
//
// 用 MemoryRegistry（回调同步触发，无需 etcd）做端到端验证：
//   1. 启动两个 server（node1 / node2）
//   2. registry 只注册 node1，客户端 connect 后只能命中 node1
//   3. 运行中注册 node2 → 变更回调应触发客户端重建 endpoints
//   4. 再发一批请求，应能命中 node2（修复前永远只有 node1）
//   5. 下线 node1 → 请求应全部落到 node2（验证摘除失效节点）

#include "discovery/memory_registry.h"
#include "client/rpc_async_client.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"
#include "network/event_loop.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include <cassert>
#include <cstring>
#include <netinet/in.h>
#include <vector>
#include <string>

using namespace rpc;

class NodeEchoService : public RpcService {
public:
    explicit NodeEchoService(int nodeId) : nodeId_(nodeId) {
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

ServerInstance startServer(int port, int nodeId) {
    auto quit = new std::atomic<bool>(false);
    std::thread t([port, nodeId, quit]() {
        EventLoop loop;
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = INADDR_ANY;
        RpcServer server(&loop, addr);
        server.registerService(std::make_shared<NodeEchoService>(nodeId));
        server.start();
        loop.runEvery(0.05, [&]() { if (quit->load()) loop.quit(); });
        loop.loop();
    });
    return {std::move(t), quit};
}

void stopServer(ServerInstance& si) {
    si.quit->store(true);
    if (si.thread.joinable()) si.thread.join();
    delete si.quit;
}

// 发一批请求，统计命中了哪些节点
static std::vector<int> probeNodes(RpcAsyncClient& client, int count) {
    std::vector<int> hits(3, 0);  // node1 -> index1, node2 -> index2
    for (int i = 0; i < count; ++i) {
        EchoRequest echoReq;
        echoReq.set_message("probe");
        RpcRequest req;
        req.set_payload(echoReq.SerializeAsString());
        auto f = client.asyncCall("EchoService", "Echo", req, 3000);
        auto resp = f.get();
        if (!resp.success()) continue;
        EchoResponse echoResp;
        if (!echoResp.ParseFromString(resp.payload())) continue;
        const std::string& msg = echoResp.message();
        if (msg == "node1") ++hits[1];
        else if (msg == "node2") ++hits[2];
    }
    return hits;
}

int main() {
    std::cout << "=== P1: client subscribes to service change ===" << std::endl;

    auto s1 = startServer(19971, 1);
    auto s2 = startServer(19972, 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto registry = std::make_shared<MemoryRegistry>();
    registry->registerService({"EchoService", "node1", "127.0.0.1", 19971, 0, 0});

    RpcAsyncClient client(registry, "EchoService");
    assert(client.connect());

    // 阶段1：只有 node1，所有请求都应命中 node1
    auto before = probeNodes(client, 6);
    std::cout << "  before change: node1=" << before[1] << " node2=" << before[2] << std::endl;
    assert(before[1] == 6 && before[2] == 0);

    // 阶段2：运行中注册 node2，触发变更回调
    registry->registerService({"EchoService", "node2", "127.0.0.1", 19972, 0, 0});
    // 给客户端重建连接一点时间（同步回调无需等待，但连接建立是异步的）
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto after = probeNodes(client, 12);
    std::cout << "  after new node: node1=" << after[1] << " node2=" << after[2] << std::endl;
    // 修复前：node2 永远为 0（客户端没订阅，endpoints 不变）
    // 修复后：node2 应被轮询命中
    if (after[2] == 0) {
        std::cerr << "  FAIL: client did not pick up new node (no subscription)" << std::endl;
        stopServer(s1); stopServer(s2);
        return 1;
    }

    // 阶段3：下线 node1，请求应全部落到 node2
    registry->deregisterService("EchoService", "node1");
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto afterRemove = probeNodes(client, 8);
    std::cout << "  after remove: node1=" << afterRemove[1] << " node2=" << afterRemove[2] << std::endl;
    if (afterRemove[1] != 0 || afterRemove[2] != 8) {
        std::cerr << "  FAIL: client did not drop removed node" << std::endl;
        stopServer(s1); stopServer(s2);
        return 2;
    }

    stopServer(s1);
    stopServer(s2);
    std::cout << "  P1 service-change subscription test passed" << std::endl;
    return 0;
}

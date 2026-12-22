// tests/test_etcd_cross_instance.cc
// etcd 跨实例端到端测试：服务方/消费方是两个独立 EtcdRegistry（真实跨进程语义）
//
//   WITH_ETCD=ON 且本地 etcd 运行在 127.0.0.1:2379 时可跑。
//   验证 P1 修复的完整链路：
//     1. 服务方 registry 注册 node1（registerService 只写 etcd）
//     2. 消费方 client 用**另一个** registry 构造，connect 时 discover + 启动 watch
//        —— 关键：消费方从未 register，原实现在这里永远收不到变更
//     3. 服务方运行中注册 node2 → etcd watch 推送 → 消费方回调重建 endpoints
//     4. 再发请求应命中 node2（修复前的断链点）
//     5. 服务方下线 node1 → watch 推送 → 请求全部落到 node2
//   同时验证这轮 watch 修复：真实 callback + recursive=true 确实工作。

#ifdef HAS_ETCD

#include "discovery/etcd_registry.h"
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
        loop.runEvery(0.05, [&]() {
            if (quit->load()) {
                server.stop();  // 主动关闭连接，模拟真实进程退出时 OS 回收 fd
                loop.quit();
            }
        });
        loop.loop();
    });
    return {std::move(t), quit};
}

void stopServer(ServerInstance& si) {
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
    std::cout << "=== etcd cross-instance: provider/consumer with separate registries ===" << std::endl;
    const std::string prefix = "/rpc_test/cross_instance";

    auto s1 = startServer(19981, 1);
    auto s2 = startServer(19982, 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // 服务方：独立 registry，只 registerService（模拟服务进程）
    auto providerReg = std::make_shared<EtcdRegistry>("http://127.0.0.1:2379", 10, prefix);
    providerReg->registerService({"EchoService", "node1", "127.0.0.1", 19981, 0, 0});

    // 消费方：另一个独立 registry，只 discover（纯消费方，从不 register）
    auto consumerReg = std::make_shared<EtcdRegistry>("http://127.0.0.1:2379", 10, prefix);
    RpcAsyncClient client(consumerReg, "EchoService");
    if (!client.connect()) {
        std::cerr << "  FAIL: client connect failed" << std::endl;
        stopServer(s1); stopServer(s2);
        return 1;
    }

    // 阶段1：只有 node1
    auto before = probeNodes(client, 6);
    std::cout << "  before change: node1=" << before[1] << " node2=" << before[2] << std::endl;
    if (before[1] == 0) {
        std::cerr << "  FAIL: node1 not reachable" << std::endl;
        stopServer(s1); stopServer(s2);
        return 1;
    }

    // 阶段2：服务方注册 node2 → 跨 registry 的 etcd watch 应推送到消费方
    providerReg->registerService({"EchoService", "node2", "127.0.0.1", 19982, 0, 0});
    // watch 是异步的：事件推送 → discover → 回调 → 重建连接（含 3s 建连超时）
    std::this_thread::sleep_for(std::chrono::milliseconds(600));

    auto after = probeNodes(client, 12);
    std::cout << "  after new node: node1=" << after[1] << " node2=" << after[2] << std::endl;
    if (after[2] == 0) {
        std::cerr << "  FAIL: consumer missed cross-instance watch event (node2 never picked up)" << std::endl;
        stopServer(s1); stopServer(s2);
        return 2;
    }

    // 阶段3：服务方下线 node1 → watch 推送 → 摘除
    providerReg->deregisterService("EchoService", "node1");
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    auto afterRemove = probeNodes(client, 8);
    std::cout << "  after remove: node1=" << afterRemove[1] << " node2=" << afterRemove[2] << std::endl;
    if (afterRemove[1] != 0 || afterRemove[2] != 8) {
        std::cerr << "  FAIL: consumer did not drop removed node" << std::endl;
        stopServer(s1); stopServer(s2);
        return 3;
    }

    // 阶段4：真实进程退出场景 —— 摘除节点的同时关闭其 TCP 服务。
    // 注册中心模式下 connected_ 表示"是否仍有可用节点"，不能被单条 TCP 断开清零，
    // 否则断连回调会把 watch 推来的合法变更挡在 onServiceChanged 之外。
    providerReg->registerService({"EchoService", "node1", "127.0.0.1", 19981, 0, 0});
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    auto beforeDown = probeNodes(client, 6);
    if (beforeDown[1] == 0) {
        std::cerr << "  FAIL: node1 not re-registered" << std::endl;
        client.disconnect();
        providerReg->deregisterService("EchoService", "node1");
        providerReg->deregisterService("EchoService", "node2");
        stopServer(s1); stopServer(s2);
        return 4;
    }
    stopServer(s1);  // 先断 TCP（模拟进程退出），此时修复前会把 connected_ 清零
    providerReg->deregisterService("EchoService", "node1");  // 再推 etcd 变更
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    auto afterDown = probeNodes(client, 8);
    std::cout << "  after node1 process exit: node1=" << afterDown[1]
              << " node2=" << afterDown[2] << std::endl;
    if (afterDown[1] != 0 || afterDown[2] != 8) {
        std::cerr << "  FAIL: client did not handle node1 TCP disconnect + deregister" << std::endl;
        client.disconnect();
        providerReg->deregisterService("EchoService", "node2");
        stopServer(s2);
        return 5;
    }

    client.disconnect();
    providerReg->deregisterService("EchoService", "node2");
    stopServer(s2);
    std::cout << "  etcd cross-instance test passed" << std::endl;
    return 0;
}

#else
#include <iostream>
int main() { std::cout << "etcd cross-instance test skipped (build with -DWITH_ETCD=ON)\n"; return 0; }
#endif

// examples/rpc/rpc_discovery_demo.cc
// 服务发现完整闭环演示（同进程）：
//   注册节点 → 客户端 discover 发现 → 发起 RPC → 服务方注销 → 客户端订阅回调自动摘除节点
// 用 MemoryRegistry 使 demo 可脱离 etcd 本地实跑；EtcdRegistry 只需替换构造即可跨进程。
#include "discovery/memory_registry.h"
#include "client/rpc_async_client.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>

using namespace rpc;

class DemoEchoService : public RpcService {
public:
    DemoEchoService() {
        registerMethod("Echo", [this](const RpcRequest& req, RpcResponse* resp) {
            EchoRequest echoReq;
            if (!echoReq.ParseFromString(req.payload())) {
                resp->set_success(false);
                resp->set_error_msg("parse failed");
                return;
            }
            EchoResponse echoResp;
            echoResp.set_message(echoReq.message());
            resp->set_success(true);
            resp->set_payload(echoResp.SerializeAsString());
        });
    }
    std::string serviceName() const override { return "EchoService"; }
};

int main() {
    std::cout << "=== 服务发现闭环 Demo ===" << std::endl;

    // 注册中心：服务端与客户端共享同一实例（同进程演示；跨进程换成 EtcdRegistry）
    auto registry = std::make_shared<MemoryRegistry>();

    std::atomic<EventLoop*> serverLoop{nullptr};
    std::atomic<bool> serverReady{false};

    // 1. 服务端线程：启动监听后，主动把节点登记到注册中心
    std::thread serverThread([&]() {
        EventLoop loop;
        serverLoop.store(&loop);

        struct sockaddr_in listenAddr;
        memset(&listenAddr, 0, sizeof(listenAddr));
        listenAddr.sin_family = AF_INET;
        listenAddr.sin_port = htons(8888);
        listenAddr.sin_addr.s_addr = INADDR_ANY;

        RpcServer server(&loop, listenAddr);
        server.registerService(std::make_shared<DemoEchoService>());
        server.start();
        serverReady.store(true);

        loop.loop();  // 阻塞，直到外部 quit
        std::cout << "[server] 收到退出信号，停止服务" << std::endl;
    });

    while (!serverReady.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // 2. 服务端通过 registry 注册自己的节点（host:port）
    RegistryNode node{"EchoService", "node_1", "127.0.0.1", 8888, 0, 0};
    registry->registerService(node);
    std::cout << "[server] 注册节点 " << node.host << ":" << node.port << " 到注册中心" << std::endl;

    // 3. 客户端通过 registry 发现服务并调用（不写死地址）
    RpcAsyncClient client(registry, "EchoService");
    if (!client.connect()) {
        std::cerr << "[client] 服务发现连接失败" << std::endl;
        serverLoop.load()->quit();
        serverThread.join();
        return 1;
    }
    std::cout << "[client] 通过服务发现连接成功" << std::endl;

    EchoRequest echoReq;
    echoReq.set_message("hello discovery");
    RpcRequest req;
    req.set_payload(echoReq.SerializeAsString());

    auto future = client.asyncCall("EchoService", "Echo", req);
    auto resp = future.get();
    if (!resp.success()) {
        std::cerr << "[client] RPC 失败: " << resp.error_msg() << std::endl;
        serverLoop.load()->quit();
        serverThread.join();
        return 1;
    }
    EchoResponse echoResp;
    echoResp.ParseFromString(resp.payload());
    std::cout << "[client] 调用结果: " << echoResp.message() << std::endl;

    // 4. 服务方注销节点 → 客户端订阅回调自动摘除该节点
    registry->deregisterService("EchoService", "node_1");
    std::cout << "[server] 注销节点，等待客户端订阅感知..." << std::endl;
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // 5. 收尾
    client.disconnect();
    serverLoop.load()->quit();
    serverThread.join();

    std::cout << "=== Demo 完成 ===" << std::endl;
    return 0;
}

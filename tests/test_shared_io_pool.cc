// tests/test_shared_io_pool.cc
// 验证客户端共享固定 IO 线程池：线程数不再随连接数 / 节点数线性增长
#include "client/rpc_async_client.h"
#include "discovery/memory_registry.h"
#include "pool/connection_pool.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"
#include "network/event_loop.h"

#include <arpa/inet.h>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstring>
#include <dirent.h>
#include <iostream>
#include <memory>
#include <thread>

using namespace rpc;

static int threadCount() {
    DIR* dir = opendir("/proc/self/task");
    if (!dir) return -1;
    int count = 0;
    while (readdir(dir) != nullptr) ++count;
    closedir(dir);
    return count - 2;  // 排除 . 和 ..
}

class SharedIoEchoService : public RpcService {
public:
    SharedIoEchoService() {
        registerMethod("Echo", [](const RpcRequest& req, RpcResponse* resp) {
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

static RpcResponse callEcho(RpcAsyncClient& client, const std::string& msg) {
    EchoRequest echoReq;
    echoReq.set_message(msg);
    RpcRequest req;
    req.set_payload(echoReq.SerializeAsString());
    return client.asyncCall("EchoService", "Echo", req, 2000).get();
}

int main() {
    const uint16_t kPort = 19996;
    std::atomic<bool> ready{false};
    std::atomic<bool> quit{false};

    std::thread serverThread([&]() {
        EventLoop loop;
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(kPort);
        addr.sin_addr.s_addr = INADDR_ANY;

        RpcServer server(&loop, addr);
        server.registerService(std::make_shared<SharedIoEchoService>());
        server.start();
        ready = true;
        loop.runEvery(0.1, [&]() { if (quit.load()) loop.quit(); });
        loop.loop();
    });

    while (!ready.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 场景 1：连接池 8 条连接共享 2 个 IO 线程（旧实现为 8 连接 + 8 线程）
    {
        int before = threadCount();
        ConnectionPool pool(2);
        assert(pool.createPool("127.0.0.1", kPort, 8));
        assert(pool.poolSize("127.0.0.1", kPort) == 8);
        int delta = threadCount() - before;
        std::cout << "ConnectionPool: 8 connections, ioThreads=2, thread delta="
                  << delta << std::endl;
        assert(delta <= 2);

        auto client = std::make_shared<RpcAsyncClient>(pool.acquire("127.0.0.1", kPort));
        assert(client->connect());
        for (int i = 0; i < 8; ++i) {
            std::string msg = "pool-" + std::to_string(i);
            auto resp = callEcho(*client, msg);
            assert(resp.success());
            EchoResponse echoResp;
            assert(echoResp.ParseFromString(resp.payload()));
            assert(echoResp.message() == msg);
        }
    }

    // 场景 2：4 个服务节点共享 2 个 IO 线程（旧实现为 4 节点 + 4 线程）
    {
        auto registry = std::make_shared<MemoryRegistry>();
        for (int i = 0; i < 4; ++i) {
            RegistryNode node{"EchoService", "node_" + std::to_string(i),
                              "127.0.0.1", kPort, 0, 0};
            assert(registry->registerService(node));
        }

        int before = threadCount();
        {
            RpcAsyncClient client(registry, "EchoService", 2);
            assert(client.connect());
            int delta = threadCount() - before;
            std::cout << "RpcAsyncClient registry: 4 nodes, ioThreads=2, thread delta="
                      << delta << std::endl;
            assert(delta <= 2);

            for (int i = 0; i < 8; ++i) {
                std::string msg = "node-" + std::to_string(i);
                auto resp = callEcho(client, msg);
                assert(resp.success());
                EchoResponse echoResp;
                assert(echoResp.ParseFromString(resp.payload()));
                assert(echoResp.message() == msg);
            }
        }
    }

    quit = true;
    serverThread.join();
    std::cout << "PASS: shared client IO thread pool" << std::endl;
    return 0;
}

// tests/test_process_shared_io_pool.cc
// 验证进程级共享 IO 池：8 个 client + ConnectionPool 复用同一批 IO 线程，
// 线程数不再随 client 数 × ioThreads 线性增长；同时验证并发懒启动幂等。
#include "client/rpc_async_client.h"
#include "discovery/memory_registry.h"
#include "pool/connection_pool.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"
#include "network/event_loop.h"
#include "network/event_loop_thread_pool.h"

#include <arpa/inet.h>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstring>
#include <dirent.h>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

using namespace rpc;

static int threadCount() {
    DIR* dir = opendir("/proc/self/task");
    if (!dir) return -1;
    int count = 0;
    while (readdir(dir) != nullptr) ++count;
    closedir(dir);
    return count - 2;  // 排除 . 和 ..
}

class NamedEchoService : public RpcService {
public:
    explicit NamedEchoService(std::string name) : name_(std::move(name)) {
        registerMethod("Echo", [this](const RpcRequest& req, RpcResponse* resp) {
            EchoRequest echoReq;
            if (!echoReq.ParseFromString(req.payload())) {
                resp->set_success(false);
                resp->set_error_msg("parse failed");
                return;
            }
            EchoResponse echoResp;
            echoResp.set_message(name_ + ":" + echoReq.message());
            resp->set_success(true);
            resp->set_payload(echoResp.SerializeAsString());
        });
    }
    std::string serviceName() const override { return name_; }

private:
    std::string name_;
};

static RpcResponse callEcho(RpcAsyncClient& client, const std::string& svc,
                            const std::string& msg) {
    EchoRequest echoReq;
    echoReq.set_message(msg);
    RpcRequest req;
    req.set_payload(echoReq.SerializeAsString());
    return client.asyncCall(svc, "Echo", req, 2000).get();
}

int main() {
    const uint16_t kPort = 19997;
    const int kServices = 8;
    const int kNodesPerService = 3;
    const int kSharedIoThreads = 4;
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
        for (int i = 0; i < kServices; ++i) {
            server.registerService(
                std::make_shared<NamedEchoService>("Svc" + std::to_string(i)));
        }
        server.start();
        ready = true;
        loop.runEvery(0.1, [&]() { if (quit.load()) loop.quit(); });
        loop.loop();
    });

    while (!ready.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 构造 8 个服务 × 3 节点 = 24 个节点的注册中心
    auto registry = std::make_shared<MemoryRegistry>();
    for (int i = 0; i < kServices; ++i) {
        std::string svc = "Svc" + std::to_string(i);
        for (int j = 0; j < kNodesPerService; ++j) {
            RegistryNode node{svc, svc + "-node" + std::to_string(j),
                              "127.0.0.1", kPort, 0, 0};
            assert(registry->registerService(node));
        }
    }

    // 场景 1：8 个 client（24 条连接）+ 1 个 ConnectionPool（8 条连接）共享 4 个 IO 线程
    {
        int before = threadCount();
        EventLoopThreadPool sharedIo(kSharedIoThreads, "ProcessSharedIO");
        sharedIo.start();
        int afterStart = threadCount();

        {
            std::vector<std::unique_ptr<RpcAsyncClient>> clients;
            for (int i = 0; i < kServices; ++i) {
                std::string svc = "Svc" + std::to_string(i);
                // 每个 client 名义 ioThreads=4，注入共享池后应被忽略
                clients.push_back(std::make_unique<RpcAsyncClient>(
                    registry, svc, 4, &sharedIo));
                assert(clients.back()->connect());
            }

            ConnectionPool pool(4, &sharedIo);
            assert(pool.createPool("127.0.0.1", kPort, 8));
            assert(pool.poolSize("127.0.0.1", kPort) == 8);
            auto borrowed = std::make_shared<RpcAsyncClient>(
                pool.acquire("127.0.0.1", kPort), &sharedIo);
            assert(borrowed->connect());

            int delta = threadCount() - before;
            int extra = threadCount() - afterStart;
            std::cout << "[A] 8 clients (24 conns) + ConnectionPool (8 conns), "
                      << "sharedIoThreads=" << kSharedIoThreads
                      << ", total delta=" << delta << ", extra after start=" << extra
                      << std::endl;
            // 若各自懒启 ioPool_，应为 8*4 + 4 = 36 个线程；共享后只增加 4 个且零额外线程
            assert(delta >= kSharedIoThreads && delta <= kSharedIoThreads);
            assert(extra == 0);

            for (int i = 0; i < kServices; ++i) {
                std::string svc = "Svc" + std::to_string(i);
                std::string msg = "req-" + std::to_string(i);
                auto resp = callEcho(*clients[i], svc, msg);
                assert(resp.success());
                EchoResponse echoResp;
                assert(echoResp.ParseFromString(resp.payload()));
                assert(echoResp.message() == svc + ":" + msg);
            }
            auto resp = callEcho(*borrowed, "Svc0", "from-pool");
            assert(resp.success());
            EchoResponse echoResp;
            assert(echoResp.ParseFromString(resp.payload()));
            assert(echoResp.message() == "Svc0:from-pool");
        }
        // 共享池由调用方持有，必须在所有 client 与 pool 销毁后才析构
    }

    // 场景 2：多个 client 并发注入尚未 start 的共享池，start() 必须幂等
    {
        EventLoopThreadPool lazyIo(3, "LazySharedIO");
        int before = threadCount();
        std::vector<std::thread> workers;
        std::atomic<int> ok{0};
        for (int i = 0; i < 8; ++i) {
            workers.emplace_back([&]() {
                RpcAsyncClient client("127.0.0.1", kPort, 4, &lazyIo);
                if (!client.connect()) return;
                auto resp = callEcho(client, "Svc0", "lazy");
                if (resp.success()) ok.fetch_add(1);
            });
        }
        for (auto& w : workers) w.join();
        int delta = threadCount() - before;
        std::cout << "[B] 8 concurrent clients inject unstarted shared pool, "
                  << "ioThreads=3, thread delta=" << delta
                  << ", ok=" << ok.load() << "/8" << std::endl;
        assert(ok.load() == 8);
        assert(delta >= 3 && delta <= 3);
    }

    quit = true;
    serverThread.join();
    std::cout << "PASS: process-wide shared IO thread pool" << std::endl;
    return 0;
}

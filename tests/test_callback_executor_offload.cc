// tests/test_callback_executor_offload.cc
// 验证用户 ResponseCallback 从 IO 线程卸载到独立业务线程池：
//   A. 正常响应回调不在 IO 线程执行（且回调线程数受业务池上限约束）
//   B. 慢回调不队头阻塞同一 EventLoop 上的其它连接（核心回归）
//   C. 超时回调同样卸载到业务线程池
//   D. 回调内重入 asyncCall 不再因持 pendingMutex_ 自锁
//   E. 不注入 CallbackExecutor 时默认懒启自有业务池，同样不在 IO 线程执行
#include "client/rpc_async_client.h"
#include "network/callback_executor.h"
#include "network/event_loop.h"
#include "network/event_loop_thread_pool.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"
#include "protocol/rpc_service.pb.h"

#include <arpa/inet.h>
#include <cassert>
#include <chrono>
#include <cstring>
#include <iostream>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace rpc;

static const uint16_t kPort = 19992;

class OffloadTestService : public RpcService {
public:
    OffloadTestService() {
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
        registerMethod("Slow", [](const RpcRequest&, RpcResponse* resp) {
            std::this_thread::sleep_for(std::chrono::milliseconds(600));
            EchoResponse echoResp;
            echoResp.set_message("slow response");
            resp->set_success(true);
            resp->set_payload(echoResp.SerializeAsString());
        });
    }
    std::string serviceName() const override { return "EchoService"; }
};

static RpcRequest makeEchoRequest(const std::string& msg) {
    EchoRequest echoReq;
    echoReq.set_message(msg);
    RpcRequest req;
    req.set_payload(echoReq.SerializeAsString());
    return req;
}

int main() {
    std::atomic<bool> quit{false};
    std::thread serverThread([&]() {
        EventLoop loop;
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(kPort);
        addr.sin_addr.s_addr = INADDR_ANY;
        RpcServer server(&loop, addr);
        server.setThreadNum(2);
        server.registerService(std::make_shared<OffloadTestService>());
        server.start();
        loop.runEvery(0.1, [&]() { if (quit.load()) loop.quit(); });
        loop.loop();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // 1 线程共享 IO 池：所有 client 的连接都落在同一个 EventLoop 上，
    // 这样「回调在 IO 线程执行」时必然互相队头阻塞，回归才有区分度。
    EventLoopThreadPool sharedIo(1, "OffloadTestIO");
    sharedIo.start();
    EventLoop* ioLoop = sharedIo.getNextLoop();
    CallbackExecutor biz(2, "OffloadTestBiz");

    // === A: 正常响应回调卸载 ===
    {
        std::cout << "=== A: response callbacks offloaded from IO thread ===" << std::endl;
        RpcAsyncClient client("127.0.0.1", kPort, 4, &sharedIo, &biz);
        assert(client.connect());

        std::mutex mu;
        std::set<std::thread::id> callbackThreads;
        std::atomic<int> done{0};
        std::atomic<int> onIoThread{0};

        for (int i = 0; i < 20; ++i) {
            client.asyncCall("EchoService", "Echo", makeEchoRequest("A-" + std::to_string(i)),
                [&](const RpcResponse& resp) {
                    assert(resp.success());
                    if (ioLoop->isInLoopThread()) onIoThread.fetch_add(1);
                    {
                        std::lock_guard<std::mutex> lock(mu);
                        callbackThreads.insert(std::this_thread::get_id());
                    }
                    done.fetch_add(1);
                });
        }
        while (done.load() < 20) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        std::cout << "  callbacks=" << done.load()
                  << " onIoThread=" << onIoThread.load()
                  << " distinctBizThreads=" << callbackThreads.size() << std::endl;
        assert(done.load() == 20);
        assert(onIoThread.load() == 0);
        assert(callbackThreads.size() >= 1 && callbackThreads.size() <= 2);
        client.disconnect();
    }

    // === B: 慢回调不阻塞同一 IO loop 上的其它连接 ===
    {
        std::cout << "=== B: slow callback must NOT head-of-line block IO loop ===" << std::endl;
        RpcAsyncClient slowClient("127.0.0.1", kPort, 4, &sharedIo, &biz);
        RpcAsyncClient fastClient("127.0.0.1", kPort, 4, &sharedIo, &biz);
        assert(slowClient.connect());
        assert(fastClient.connect());

        std::atomic<bool> slowEntered{false};
        std::atomic<bool> slowDone{false};
        slowClient.asyncCall("EchoService", "Echo", makeEchoRequest("slow-cb"),
            [&](const RpcResponse& resp) {
                assert(resp.success());
                slowEntered = true;
                std::this_thread::sleep_for(std::chrono::milliseconds(400));
                slowDone = true;
            });

        while (!slowEntered.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        auto start = std::chrono::steady_clock::now();
        auto fastResp = fastClient.asyncCall("EchoService", "Echo",
                                             makeEchoRequest("fast"), 2000).get();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count();
        assert(fastResp.success());
        std::cout << "  fast call elapsed=" << elapsed
                  << "ms while slow callback slept 400ms" << std::endl;
        // 若回调仍在 IO 线程执行，fast 的响应必须等 400ms 慢回调结束
        assert(elapsed < 250);
        while (!slowDone.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        slowClient.disconnect();
        fastClient.disconnect();
    }

    // === C: 超时回调同样卸载 ===
    {
        std::cout << "=== C: timeout callback offloaded from IO thread ===" << std::endl;
        RpcAsyncClient client("127.0.0.1", kPort, 4, &sharedIo, &biz);
        assert(client.connect());

        std::atomic<bool> done{false};
        std::atomic<bool> onIoThread{false};
        std::string errMsg;
        client.asyncCall("EchoService", "Slow", makeEchoRequest("timeout"),
            [&](const RpcResponse& resp) {
                onIoThread = ioLoop->isInLoopThread();
                errMsg = resp.error_msg();
                done = true;
            }, 80);
        while (!done.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        std::cout << "  timeout err_msg=" << errMsg
                  << " onIoThread=" << onIoThread.load() << std::endl;
        assert(!onIoThread.load());
        assert(errMsg.find("timeout") != std::string::npos);
        client.disconnect();
    }

    // === D: 回调内重入 asyncCall（不再持 pendingMutex_ 自锁）===
    {
        std::cout << "=== D: reentrant asyncCall inside callback ===" << std::endl;
        RpcAsyncClient client("127.0.0.1", kPort, 4, &sharedIo, &biz);
        assert(client.connect());

        std::promise<RpcResponse> nestedPromise;
        auto nestedFuture = nestedPromise.get_future();
        std::atomic<bool> outerDone{false};
        client.asyncCall("EchoService", "Echo", makeEchoRequest("outer"),
            [&](const RpcResponse& outerResp) {
                assert(outerResp.success());
                // 旧实现在 pendingMutex_ 锁内直接调 cb，这里会自锁死锁
                auto inner = client.asyncCall("EchoService", "Echo",
                                              makeEchoRequest("inner"), 2000).get();
                nestedPromise.set_value(inner);
                outerDone = true;
            });
        assert(nestedFuture.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
        auto innerResp = nestedFuture.get();
        assert(innerResp.success());
        EchoResponse echoResp;
        assert(echoResp.ParseFromString(innerResp.payload()));
        assert(echoResp.message() == "inner");
        std::cout << "  nested call ok: " << echoResp.message() << std::endl;
        while (!outerDone.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        client.disconnect();
    }

    // === E: 未注入时默认懒启自有业务线程池 ===
    {
        std::cout << "=== E: default lazy business pool without injection ===" << std::endl;
        RpcAsyncClient client("127.0.0.1", kPort, 4, nullptr, nullptr);
        assert(client.connect());
        std::mutex mu;
        std::set<std::thread::id> threads;
        std::atomic<int> done{0};
        for (int i = 0; i < 12; ++i) {
            client.asyncCall("EchoService", "Echo", makeEchoRequest("E-" + std::to_string(i)),
                [&](const RpcResponse& resp) {
                    assert(resp.success());
                    {
                        std::lock_guard<std::mutex> lock(mu);
                        threads.insert(std::this_thread::get_id());
                    }
                    done.fetch_add(1);
                });
        }
        while (done.load() < 12) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        std::cout << "  default biz threads=" << threads.size() << std::endl;
        assert(threads.size() >= 1 && threads.size() <= 2);
        assert(threads.find(std::this_thread::get_id()) == threads.end());
        client.disconnect();
    }

    // 等 Slow handler 结束再停服务器，避免拆线程时回调悬空
    std::this_thread::sleep_for(std::chrono::milliseconds(700));
    quit = true;
    serverThread.join();
    biz.shutdown();
    std::cout << "PASS: callback executor offload" << std::endl;
    return 0;
}

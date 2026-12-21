// tests/test_timeout_timer.cc
// 超时定时器竞态回归测试
//
// 背景缺陷：doCall / callback asyncCall 注册 runAfter 超时定时器后没有保存 timerId，
// 响应先到时无法取消；handleTimeout 又在检查 pending 之前无条件 recordFailure()。
// 后果：请求已经成功返回，迟到的定时器仍给熔断器记一次失败，可能误触发熔断。
//
// 本测试用真实 RPC server + client 复现该竞态：
//   Test 1: 快速响应 + 短超时 → 等定时器到期后 failureCount 必须为 0
//   Test 2: 慢响应 + 更短超时 → 真实超时必须记一次失败（防止修过头）
#include "circuit_breaker/circuit_breaker.h"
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
#include <string>
#include <netinet/in.h>

using namespace rpc;

static const uint16_t kTestPort = 19996;

// ============================================================================
// 测试服务：Echo 立即响应；Slow 故意睡 600ms，制造真实超时
// ============================================================================

class TimeoutTestService : public RpcService {
public:
    TimeoutTestService() {
        registerMethod("Echo", [](const RpcRequest& req, RpcResponse* resp) {
            EchoRequest echoReq;
            echoReq.ParseFromString(req.payload());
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

// ============================================================================
// Test 1: 响应先到，迟到定时器不得误记熔断失败（核心复现用例）
// ============================================================================

bool testLateTimerNoFalseFailure() {
    std::cout << "=== Test 1: late timer must NOT record failure ===" << std::endl;

    CircuitBreaker cb(3, 60);  // 阈值 3，避免单次失败改变状态干扰观察
    RpcAsyncClient client("127.0.0.1", kTestPort);
    client.setCircuitBreaker(&cb);
    assert(client.connect());

    // 响应在 1ms 内返回，但超时设为 150ms —— 定时器注定迟到
    auto f = client.asyncCall("EchoService", "Echo", makeEchoRequest("fast"), 150);
    RpcResponse resp = f.get();
    assert(resp.success());
    assert(cb.failureCount() == 0);
    std::cout << "  response ok, failureCount=" << cb.failureCount() << std::endl;

    // 跨过定时器到期时刻；旧代码会在这里把 failureCount 变成 1
    std::this_thread::sleep_for(std::chrono::milliseconds(350));
    std::cout << "  after 350ms (> 150ms timeout): failureCount="
              << cb.failureCount() << std::endl;

    if (cb.failureCount() != 0 || cb.state() != CircuitBreaker::CLOSED) {
        std::cout << "  FAIL: stale timer recorded a false failure on a succeeded request"
                  << std::endl;
        client.disconnect();
        return false;
    }
    std::cout << "  PASS: no false failure from stale timer" << std::endl;
    client.disconnect();
    return true;
}

// ============================================================================
// Test 2: 真实超时仍须记失败（防止修复把正常失败也吞掉）
// ============================================================================

bool testRealTimeoutStillRecordsFailure() {
    std::cout << "=== Test 2: real timeout MUST record failure ===" << std::endl;

    CircuitBreaker cb(3, 60);
    RpcAsyncClient client("127.0.0.1", kTestPort);
    client.setCircuitBreaker(&cb);
    assert(client.connect());

    // 服务端 handler 睡 600ms，超时只有 80ms —— 必然真实超时
    auto f = client.asyncCall("EchoService", "Slow", makeEchoRequest("slow"), 80);
    RpcResponse resp = f.get();
    std::cout << "  success=" << resp.success()
              << " error_msg=" << resp.error_msg()
              << " failureCount=" << cb.failureCount() << std::endl;

    bool ok = !resp.success()
              && resp.error_msg().find("timeout") != std::string::npos
              && cb.failureCount() == 1;
    if (!ok) {
        std::cout << "  FAIL: real timeout did not record exactly one failure" << std::endl;
        client.disconnect();
        return false;
    }
    std::cout << "  PASS: real timeout recorded one failure" << std::endl;
    client.disconnect();
    return true;
}

// ============================================================================
// main
// ============================================================================

int main() {
    std::cout << "=== Timeout Timer Race Test Suite ===" << std::endl << std::endl;

    std::atomic<bool> serverQuit{false};
    std::thread serverThread([&]() {
        EventLoop loop;
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(kTestPort);
        addr.sin_addr.s_addr = INADDR_ANY;
        RpcServer server(&loop, addr);
        server.registerService(std::make_shared<TimeoutTestService>());
        server.start();
        loop.runEvery(0.1, [&]() { if (serverQuit.load()) loop.quit(); });
        loop.loop();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    bool allPassed = true;
    allPassed &= testLateTimerNoFalseFailure();
    allPassed &= testRealTimeoutStillRecordsFailure();

    // 等最后一个 Slow handler（600ms）结束再停服务器，避免拆线程时回调悬空
    std::this_thread::sleep_for(std::chrono::milliseconds(700));
    serverQuit = true;
    serverThread.join();

    std::cout << std::endl << "========================================" << std::endl;
    std::cout << (allPassed ? "All timeout timer tests passed!"
                            : "Some timeout timer tests FAILED!") << std::endl;
    std::cout << "========================================" << std::endl;
    return allPassed ? 0 : 1;
}

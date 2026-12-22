// examples/rpc/rpc_discovery_client.cc
// 跨进程服务发现客户端示例（需 -DWITH_ETCD=ON）
//
//   ./rpc_discovery_client --etcd http://127.0.0.1:2379 --service EchoService \
//                          --calls 20 --interval-ms 100
//
// 与 rpc_server 分属不同进程：client 通过 EtcdRegistry 发现节点并订阅变更，
// 服务端上线/优雅下线时，client 无需重启即可经 watch 自动重建 endpoints。
// 同时演示 P1 进程级共享 IO 池注入（构造注入 EventLoopThreadPool*）。
#include "discovery/etcd_registry.h"
#include "client/rpc_async_client.h"
#include "network/event_loop_thread_pool.h"
#include "protocol/rpc_service.pb.h"

#include <csignal>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <thread>

using namespace rpc;

static volatile std::sig_atomic_t g_stopRequested = 0;
static void onSignal(int) { g_stopRequested = 1; }

int main(int argc, char* argv[]) {
#ifndef HAS_ETCD
    std::cerr << "rpc_discovery_client requires -DWITH_ETCD=ON" << std::endl;
    return 1;
#else
    std::string etcdEndpoints = "http://127.0.0.1:2379";
    std::string keyPrefix = "/rpc/services";
    std::string serviceName = "EchoService";
    int calls = 20;          // 0 = 持续调用直到 Ctrl+C
    int intervalMs = 100;
    int ioThreads = 2;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto nextValue = [&](std::string& out) -> bool {
            if (i + 1 >= argc) return false;
            out = argv[++i];
            return true;
        };
        if (arg == "--etcd") { if (!nextValue(etcdEndpoints)) return 1; }
        else if (arg == "--prefix") { if (!nextValue(keyPrefix)) return 1; }
        else if (arg == "--service") { if (!nextValue(serviceName)) return 1; }
        else if (arg == "--calls") { std::string v; if (!nextValue(v)) return 1; calls = std::atoi(v.c_str()); }
        else if (arg == "--interval-ms") { std::string v; if (!nextValue(v)) return 1; intervalMs = std::atoi(v.c_str()); }
        else if (arg == "--io-threads") { std::string v; if (!nextValue(v)) return 1; ioThreads = std::atoi(v.c_str()); }
        else if (arg == "--help") {
            std::cout << "Usage: rpc_discovery_client [--etcd url] [--prefix path] [--service name]"
                      << " [--calls n] [--interval-ms ms] [--io-threads n]\n";
            return 0;
        } else {
            std::cerr << "unknown option: " << arg << std::endl;
            return 1;
        }
    }

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);

    auto registry = std::make_shared<EtcdRegistry>(etcdEndpoints, 10, keyPrefix);
    EventLoopThreadPool sharedIo(ioThreads, "DiscoveryIO");  // P1: 进程级共享 IO 池

    RpcAsyncClient client(registry, serviceName, 4, &sharedIo);
    if (!client.connect()) {
        std::cerr << "no available nodes for " << serviceName
                  << " at " << etcdEndpoints << keyPrefix << std::endl;
        return 1;
    }

    std::cout << "discovery client connected to " << serviceName
              << " (sharedIoThreads=" << ioThreads << ")" << std::endl;

    std::map<std::string, int> hits;
    int okCount = 0;
    for (int i = 1; (calls == 0 || i <= calls) && !g_stopRequested; ++i) {
        EchoRequest echoReq;
        echoReq.set_message("hello-" + std::to_string(i));
        RpcRequest req;
        req.set_payload(echoReq.SerializeAsString());

        auto resp = client.asyncCall(serviceName, "Echo", req, 2000).get();
        if (resp.success()) {
            EchoResponse echoResp;
            if (echoResp.ParseFromString(resp.payload())) {
                const std::string& msg = echoResp.message();
                auto pos = msg.find(':');
                std::string tag = (pos == std::string::npos) ? "default" : msg.substr(0, pos);
                ++hits[tag];
                ++okCount;
                if (i <= 5 || i % 5 == 0) {
                    std::cout << "  call #" << i << " -> " << msg << std::endl;
                }
            }
        } else {
            std::cerr << "  call #" << i << " failed: " << resp.error_msg() << std::endl;
        }
        if (calls == 0 || i < calls) {
            for (int ms = 0; ms < intervalMs && !g_stopRequested; ms += 10) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
    }

    std::cout << "summary: ok=" << okCount << ", distribution:";
    for (const auto& kv : hits) {
        std::cout << " " << kv.first << "=" << kv.second;
    }
    std::cout << std::endl;
    return 0;
#endif
}

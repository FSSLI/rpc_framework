// examples/rpc/rpc_server_main.cc
// RPC 服务端主流程：主从 Reactor + EchoService，可选接入 etcd 注册中心。
//
// 直连模式（不传 --etcd，保持旧用法）：
//   ./rpc_server [--port 8888] [--threads 4]
//
// 服务发现模式（需 -DWITH_ETCD=ON，且本地 etcd 运行于 127.0.0.1:2379）：
//   ./rpc_server --etcd http://127.0.0.1:2379 --service EchoService \
//                --node-id node1 --host 127.0.0.1 --port 8888
//   启动时向 etcd 注册节点（带租约 + 后台 KeepAlive 自动续约）；
//   收到 SIGINT/SIGTERM 时先 deregisterService 再退出，消费方经 watch 立即摘除。
#include "server/rpc_server.h"
#include "discovery/etcd_registry.h"
#include "echo_service.h"
#include "network/event_loop.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <csignal>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>

using namespace rpc;

// 信号处理器只置 sig_atomic_t 标志，不在信号上下文里做 etcd/锁/日志等异步不安全操作
static volatile std::sig_atomic_t g_stopRequested = 0;
static void onSignal(int) { g_stopRequested = 1; }

struct Options {
    uint16_t port = 8888;
    std::string host = "127.0.0.1";
    std::string serviceName = "EchoService";
    std::string nodeId;  // 默认 "node-<port>"
    std::string echoTag;  // 非空时回显 "<tag>:<message>"，便于多实例区分节点
    std::string etcdEndpoints;  // 空 = 不接注册中心（纯直连）
    std::string keyPrefix = "/rpc/services";
    int64_t leaseTTL = 30;
    int ioThreads = 4;
    bool help = false;
};

static void printUsage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "  --port <port>          listen port (default 8888)\n"
              << "  --threads <n>          slave reactor threads (default 4)\n"
              << "  --etcd <url>           etcd endpoint, e.g. http://127.0.0.1:2379\n"
              << "                         omit for direct-connect mode without registry\n"
              << "  --service <name>       service name registered in etcd (default EchoService)\n"
              << "  --node-id <id>         unique node id (default node-<port>)\n"
              << "  --echo-tag <tag>       prefix echoed messages with <tag>: (for multi-instance demo)\n"
              << "  --host <ip>            registered host IP (default 127.0.0.1)\n"
              << "  --prefix <path>        etcd key prefix (default /rpc/services)\n"
              << "  --lease-ttl <sec>      etcd lease TTL (default 30)\n"
              << "  --help                 show this message\n";
}

static bool parseArgs(int argc, char* argv[], Options& opt) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto nextValue = [&](const char* name, std::string& out) -> bool {
            if (i + 1 >= argc) {
                std::cerr << "missing value for " << name << std::endl;
                return false;
            }
            out = argv[++i];
            return true;
        };
        if (arg == "--help" || arg == "-h") {
            opt.help = true;
        } else if (arg == "--port") {
            std::string v;
            if (!nextValue("--port", v)) return false;
            int p = std::atoi(v.c_str());
            if (p <= 0 || p > 65535) { std::cerr << "invalid port: " << v << std::endl; return false; }
            opt.port = static_cast<uint16_t>(p);
        } else if (arg == "--threads") {
            std::string v;
            if (!nextValue("--threads", v)) return false;
            int n = std::atoi(v.c_str());
            if (n < 1 || n > 64) { std::cerr << "invalid threads: " << v << std::endl; return false; }
            opt.ioThreads = n;
        } else if (arg == "--etcd") {
            if (!nextValue("--etcd", opt.etcdEndpoints)) return false;
        } else if (arg == "--service") {
            if (!nextValue("--service", opt.serviceName)) return false;
        } else if (arg == "--node-id") {
            if (!nextValue("--node-id", opt.nodeId)) return false;
        } else if (arg == "--echo-tag") {
            if (!nextValue("--echo-tag", opt.echoTag)) return false;
        } else if (arg == "--host") {
            if (!nextValue("--host", opt.host)) return false;
        } else if (arg == "--prefix") {
            if (!nextValue("--prefix", opt.keyPrefix)) return false;
        } else if (arg == "--lease-ttl") {
            std::string v;
            if (!nextValue("--lease-ttl", v)) return false;
            long long ttl = std::atoll(v.c_str());
            if (ttl < 3 || ttl > 3600) { std::cerr << "invalid lease-ttl: " << v << std::endl; return false; }
            opt.leaseTTL = ttl;
        } else {
            std::cerr << "unknown option: " << arg << std::endl;
            return false;
        }
    }
    if (opt.nodeId.empty()) opt.nodeId = "node-" + std::to_string(opt.port);
    return true;
}

int main(int argc, char* argv[]) {
    Options opt;
    if (!parseArgs(argc, argv, opt)) {
        printUsage(argv[0]);
        return 1;
    }
    if (opt.help) {
        printUsage(argv[0]);
        return 0;
    }

#ifdef HAS_ETCD
    std::shared_ptr<EtcdRegistry> registry;
#else
    if (!opt.etcdEndpoints.empty()) {
        std::cerr << "--etcd requires building with -DWITH_ETCD=ON" << std::endl;
        return 1;
    }
#endif

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);

    EventLoop loop;

    // 声明顺序：loop → registry → server；逆序析构时 server 先停 IO 线程，registry 最后停 KeepAlive
#ifdef HAS_ETCD
    if (!opt.etcdEndpoints.empty()) {
        registry = std::make_shared<EtcdRegistry>(opt.etcdEndpoints, opt.leaseTTL, opt.keyPrefix);
    }
#endif

    struct sockaddr_in listenAddr;
    memset(&listenAddr, 0, sizeof(listenAddr));
    listenAddr.sin_family = AF_INET;
    listenAddr.sin_port = htons(opt.port);
    listenAddr.sin_addr.s_addr = INADDR_ANY;

    RpcServer server(&loop, listenAddr);
    server.setThreadNum(opt.ioThreads);  // 主从 Reactor：必须在 start() 之前
    server.setIdleTimeout(60);           // 60 秒 idle 超时

    // 注册方法分发表：serviceName -> {"Echo": handler}
    server.registerService(std::make_shared<EchoService>(opt.serviceName, opt.echoTag));
    server.start();

#ifdef HAS_ETCD
    if (registry) {
        uint64_t now = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
        RegistryNode node{opt.serviceName, opt.nodeId, opt.host, opt.port, now, now};
        if (!registry->registerService(node)) {
            std::cerr << "failed to register " << opt.serviceName << "/" << opt.nodeId
                      << " to " << opt.etcdEndpoints << std::endl;
            return 1;
        }
        std::cout << "registered " << opt.keyPrefix << "/" << opt.serviceName << "/"
                  << opt.nodeId << " -> " << opt.host << ":" << opt.port
                  << " (leaseTTL=" << opt.leaseTTL << "s, KeepAlive auto-renew)" << std::endl;
    }
#endif

    std::cout << "RPC server listening on " << opt.port
              << " (service=" << opt.serviceName << ", node=" << opt.nodeId
              << ", reactors=" << opt.ioThreads << ")" << std::endl;

    // 每 0.1s 检查信号标志，在 loop 线程内安全退出
    loop.runEvery(0.1, [&]() { if (g_stopRequested) loop.quit(); });
    loop.loop();

    // 优雅下线：先摘除 etcd 节点（消费方 watch 立即收到减节点通知），
    // 再主动关闭存量连接（此时仍在 loop 线程内），最后析构 server / registry。
#ifdef HAS_ETCD
    if (registry) {
        registry->deregisterService(opt.serviceName, opt.nodeId);
        std::cout << "deregistered " << opt.serviceName << "/" << opt.nodeId << std::endl;
    }
#endif
    server.stop();
    return 0;
}

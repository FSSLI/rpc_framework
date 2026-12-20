// tests/bench_inline_sync.cc — "调用线程驱动 IO"的同步客户端压测
//
// 对照组：test_benchmark 的 Pool 组（RpcAsyncClient + future.get()，跨线程投递）
//   8 线程 × 8 连接 = 61,683 QPS / avg 128 µs / p99 461 µs（WSL2）
//
// 本程序用 InlineSyncClient：每个工作线程自己持有 EventLoop，
// 发送直接 write、等待直接 epoll_wait、响应当场解码，
// 每次调用少了 2 次 eventfd 写 + 4 次 futex（系统调用 14 → ~5）。
//
// 用法一：本地自包含（与旧版完全兼容）
//   ./bench_inline_sync [线程数] [总请求数] [服务端从Reactor数]
//   默认： 8 50000 4
//
// 用法二：跨网络，server / client 分离（测公网 RTT 对 QPS / p99 的影响）
//   服务端：./bench_inline_sync --role=server --port=19992
//   客户端：./bench_inline_sync --role=client --host=<服务端IP> --port=19992 [线程数] [总请求数]
//
// 选项（可混在位置参数任意位置）：
//   --role=both|server|client   默认 both（同进程起服务端+客户端）
//   --host=<ip|hostname>        客户端连接目标，默认 127.0.0.1
//   --port=<port>               服务端监听 / 客户端连接端口，默认 19992
//   --timeout=<ms>              单次调用超时，默认 3000

#include "client/inline_sync_client.h"
#include "network/event_loop.h"
#include "protocol/rpc_service.pb.h"
#include "server/rpc_server.h"
#include "server/rpc_service.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace rpc;
using Clock = std::chrono::steady_clock;

// ============================================================================
struct BenchConfig {
    enum class Role { Both, Server, Client };
    Role role = Role::Both;
    std::string host = "127.0.0.1";
    int port = 19992;
    int threads = 8;
    long total = 50000;
    int serverThreads = 4;
    int timeoutMs = 3000;
};

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop.store(true); }

static bool parseArgs(int argc, char* argv[], BenchConfig& c) {
    std::vector<std::string> pos;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a.rfind("--role=", 0) == 0) {
            std::string v = a.substr(7);
            if (v == "server")      c.role = BenchConfig::Role::Server;
            else if (v == "client") c.role = BenchConfig::Role::Client;
            else if (v == "both")   c.role = BenchConfig::Role::Both;
            else { std::cerr << "invalid --role: " << v << "\n"; return false; }
        } else if (a.rfind("--host=", 0) == 0) {
            c.host = a.substr(7);
        } else if (a.rfind("--port=", 0) == 0) {
            c.port = std::stoi(a.substr(7));
        } else if (a.rfind("--timeout=", 0) == 0) {
            c.timeoutMs = std::stoi(a.substr(10));
        } else if (a.rfind("--", 0) == 0) {
            std::cerr << "unknown option: " << a << "\n";
            return false;
        } else {
            pos.push_back(a);
        }
    }
    if (pos.size() > 0) c.threads = std::stoi(pos[0]);
    if (pos.size() > 1) c.total = std::stol(pos[1]);
    if (pos.size() > 2) c.serverThreads = std::stoi(pos[2]);
    if (pos.size() > 3) { std::cerr << "too many positional args\n"; return false; }
    if (c.threads <= 0 || c.total <= 0 || c.port <= 0 || c.port > 65535) {
        std::cerr << "invalid args\n";
        return false;
    }
    return true;
}

// 跨网络时延迟从 µs 跳到 ms 量级，自动切单位，避免打印 60000 这种数字
static std::string fmtLat(double us) {
    std::ostringstream oss;
    if (std::fabs(us) >= 1000.0)
        oss << std::fixed << std::setprecision(2) << (us / 1000.0) << " ms";
    else
        oss << std::fixed << std::setprecision(1) << us << " us";
    return oss.str();
}

// ============================================================================
class BenchEchoService : public RpcService {
public:
    BenchEchoService() {
        registerMethod("Echo", [](const RpcRequest& req, RpcResponse* resp) {
            EchoRequest echoReq;
            echoReq.ParseFromString(req.payload());
            EchoResponse echoResp;
            echoResp.set_message(echoReq.message());
            resp->set_success(true);
            resp->set_payload(echoResp.SerializeAsString());
        });
    }
    std::string serviceName() const override { return "EchoService"; }
};

static double pct(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0;
    size_t i = static_cast<size_t>(p * (sorted.size() - 1));
    return sorted[i];
}

// ============================================================================
int main(int argc, char* argv[]) {
    BenchConfig cfg;
    if (!parseArgs(argc, argv, cfg)) return 2;

    const int port = cfg.port;
    const int threads = cfg.threads;
    const long total = cfg.total;
    const int serverThreads = cfg.serverThreads;
    const int kTimeoutMs = cfg.timeoutMs;
    const bool runServer = (cfg.role != BenchConfig::Role::Client);
    const bool runClient = (cfg.role != BenchConfig::Role::Server);

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);

    const char* roleName = cfg.role == BenchConfig::Role::Both   ? "both"
                         : cfg.role == BenchConfig::Role::Server ? "server"
                                                                  : "client";
    std::cout << "╔══════════════════════════════════════════════════════╗\n"
              << "║  Inline Sync Benchmark (调用线程驱动 IO)              ║\n"
              << "║  role=" << std::setw(6) << roleName
              << "  host=" << cfg.host << ":" << port << "\n"
              << "║  threads=" << std::setw(3) << threads
              << "  req=" << std::setw(7) << total
              << "  serverThreads=" << std::setw(2) << serverThreads << "              ║\n"
              << "╚══════════════════════════════════════════════════════╝" << std::endl;

    // ---------------- 服务端 ----------------
    std::atomic<bool> serverReady{false};
    std::atomic<bool> quit{false};
    std::thread serverThread;
    if (runServer) {
        serverThread = std::thread([&]() {
            EventLoop loop;
            struct sockaddr_in addr;
            memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_port = htons(static_cast<uint16_t>(port));
            addr.sin_addr.s_addr = INADDR_ANY;

            RpcServer server(&loop, addr);
            if (serverThreads > 0) server.setThreadNum(serverThreads);
            server.registerService(std::make_shared<BenchEchoService>());
            server.start();
            serverReady.store(true);
            loop.runEvery(0.2, [&]() { if (quit.load()) loop.quit(); });
            loop.loop();
        });
        while (!serverReady.load()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    long errors = 0;
    if (runClient) {
        // ---------------- 客户端：每线程一个 InlineSyncClient ----------------
        std::vector<std::vector<double>> lats(threads);
        std::atomic<long> errCount{0};
        std::atomic<int> ready{0};
        std::atomic<bool> go{false};

        std::vector<std::thread> workers;
        workers.reserve(threads);
        for (int i = 0; i < threads; ++i) {
            workers.emplace_back([&, i]() {
                long n = total / threads + (i < static_cast<int>(total % threads) ? 1 : 0);
                lats[i].reserve(static_cast<size_t>(n));

                InlineSyncClient cli(cfg.host, static_cast<uint16_t>(port));
                if (!cli.connect(3000)) {
                    errCount.fetch_add(n);
                    ready.fetch_add(1);
                    return;
                }
                ready.fetch_add(1);

                // 等所有线程都连上，再开始计时
                while (!go.load(std::memory_order_acquire)) std::this_thread::yield();

                EchoRequest echoReq;
                echoReq.set_message("inline");
                std::string payload = echoReq.SerializeAsString();

                for (long k = 0; k < n; ++k) {
                    RpcRequest req;
                    req.set_payload(payload);
                    const auto t0 = Clock::now();
                    RpcResponse resp = cli.call("EchoService", "Echo", req, kTimeoutMs);
                    const double us =
                        std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
                    if (!resp.success()) {
                        errCount.fetch_add(1);
                    } else {
                        lats[i].push_back(us);
                    }
                }
            });
        }

        while (ready.load(std::memory_order_acquire) < threads) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        const auto tStart = Clock::now();
        go.store(true, std::memory_order_release);

        for (auto& t : workers) t.join();
        const auto tEnd = Clock::now();
        const double elapsed = std::chrono::duration<double>(tEnd - tStart).count();

        // ---------------- 汇总 ----------------
        std::vector<double> all;
        all.reserve(static_cast<size_t>(total));
        for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
        std::sort(all.begin(), all.end());

        double sum = 0;
        for (double v : all) sum += v;
        const long done = static_cast<long>(all.size());
        errors = errCount.load();

        std::cout << "\n  threads=" << threads << "  serverThreads=" << serverThreads
                  << "  target=" << cfg.host << ":" << port << "\n";
        std::cout << "  Done: " << done << " / " << total << "  Errors: " << errors << "\n";
        std::cout << "  Elapsed: " << std::fixed << std::setprecision(3) << elapsed << "s"
                  << "  QPS: " << std::setprecision(0) << (done / elapsed) << "/s\n";
        std::cout << "  Latency → avg: " << fmtLat(done > 0 ? sum / static_cast<double>(done) : 0.0)
                  << "  p50: " << fmtLat(pct(all, 0.50))
                  << "  p99: " << fmtLat(pct(all, 0.99))
                  << "  p999: " << fmtLat(pct(all, 0.999)) << "\n";
    } else {
        std::cout << "\n  Server listening on 0.0.0.0:" << port
                  << " — Ctrl+C to stop\n";
        while (!g_stop.load()) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    quit.store(true);
    if (serverThread.joinable()) serverThread.join();
    return errors == 0 ? 0 : 1;
}

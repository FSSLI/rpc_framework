// examples/rpc/echo_service.h
#ifndef ECHO_SERVICE_H
#define ECHO_SERVICE_H

#include "server/rpc_service.h"

namespace rpc {

class EchoService : public RpcService {
public:
    explicit EchoService(std::string serviceName = "EchoService",
                         std::string echoTag = "");

    std::string serviceName() const override { return serviceName_; }

private:
    void echo(const RpcRequest& request, RpcResponse* response);
    std::string serviceName_;
    std::string echoTag_;  // 非空时回显 "<tag>:<message>"，用于多实例区分节点
};

} // namespace rpc

#endif
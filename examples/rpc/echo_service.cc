// examples/rpc/echo_service.cc
#include "echo_service.h"
#include "protocol/rpc_service.pb.h"
#include <utility>

namespace rpc {

EchoService::EchoService(std::string serviceName, std::string echoTag)
    : serviceName_(std::move(serviceName)), echoTag_(std::move(echoTag)) {
    registerMethod("Echo", [this](const RpcRequest& req, RpcResponse* resp) {
        this->echo(req, resp);
    });
}

void EchoService::echo(const RpcRequest& request, RpcResponse* response) {
    EchoRequest echoReq;
    if (!echoReq.ParseFromString(request.payload())) {
        response->set_success(false);
        response->set_error_msg("parse EchoRequest failed");
        return;
    }

    EchoResponse echoResp;
    echoResp.set_message(echoTag_.empty()
                             ? echoReq.message()
                             : echoTag_ + ":" + echoReq.message());
    
    response->set_success(true);
    response->set_payload(echoResp.SerializeAsString());
}

} // namespace rpc
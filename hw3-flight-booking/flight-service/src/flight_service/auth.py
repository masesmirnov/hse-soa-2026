import hmac

import grpc


async def _reject(request, context):
    await context.abort(grpc.StatusCode.UNAUTHENTICATED, 'missing or invalid x-api-key')


class ApiKeyInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self, api_key: str):
        self.api_key = api_key.encode()
        self.reject = grpc.unary_unary_rpc_method_handler(_reject)

    async def intercept_service(self, continuation, handler_call_details):
        metadata = dict(handler_call_details.invocation_metadata or ())
        if hmac.compare_digest(str(metadata.get('x-api-key', '')).encode(), self.api_key):
            return await continuation(handler_call_details)
        return self.reject

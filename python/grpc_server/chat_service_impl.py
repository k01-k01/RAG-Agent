"""
ChatService gRPC 实现：替换原 POST /api/chat/stream (SSE)。
复用 main.py._stream_chat_response 业务逻辑，只把 yield dict 适配为 ChatEvent。
"""
import json
import logging

import grpc

from generated.chat.v1 import chat_pb2, chat_pb2_grpc
from grpc_server.sse_event_mapper import sse_to_chat_event

logger = logging.getLogger(__name__)


class ChatServiceImpl(chat_pb2_grpc.ChatServiceServicer):
    """实现 rag.chat.v1.ChatService."""

    async def ChatStream(self, request, context):
        """
        gRPC server-streaming 入口。

        Args:
            request: ChatRequest（proto）
            context: grpc.aio.ServicerContext

        Yields:
            ChatEvent（proto）
        """
        message = request.message
        kb_id = request.knowledge_base_id or None
        conv_id = request.conversation_id or None

        if not message:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "message is required")
            return  # unreachable

        logger.debug(
            "gRPC ChatStream: message=%r, kb_id=%s, conv_id=%s",
            message[:50], kb_id, conv_id,
        )

        # 导入放在函数内避免 lifespan 顺序问题（与原 main.py 一致）
        from main import _stream_chat_response

        try:
            async for sse_event in _stream_chat_response(
                message=message,
                knowledge_base_id=kb_id,
                conversation_id=conv_id,
            ):
                # 检查客户端是否已断开
                if context.cancelled():
                    logger.info("gRPC ChatStream client cancelled, stopping")
                    return

                chat_event = sse_to_chat_event(sse_event)
                if chat_event is None:
                    # tool_result 等不直发前端的内部事件
                    continue
                yield chat_event
        except Exception as e:
            logger.error("gRPC ChatStream error: %s", e, exc_info=True)
            # 用 ChatEvent 流表达错误（不抛 RpcError，避免 Java 端 onError）
            err_ev = chat_pb2.ChatEvent()
            err_ev.event_type = "error"
            err_ev.content = f"ChatStream error: {str(e)}"
            yield err_ev

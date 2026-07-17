"""
ConversationService gRPC 实现：替换原 POST /api/conversations/save_message。
供 Java chat-service L1 缓存命中时调用，复用 ConversationManager.add_messages_batch。
"""
import logging
import json
from typing import Optional

import grpc

from generated.conversation.v1 import conversation_pb2, conversation_pb2_grpc
from modules.conversation.manager import get_conversation_manager

logger = logging.getLogger(__name__)


class ConversationServiceImpl(conversation_pb2_grpc.ConversationServiceServicer):
    """实现 rag.conversation.v1.ConversationService."""

    async def SaveMessage(self, request, context):
        try:
            conversation_id = request.conversation_id or ""
            message = request.message
            answer = request.answer
            agent_type = request.agent_type or "chat"
            sources_str = request.sources

            if not message or not answer:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "message and answer are required",
                )
                return  # unreachable

            # 解析 sources（Java 端 sources 是 JSON 字符串，与原 HTTP 行为一致）
            sources: Optional[list] = None
            if sources_str:
                try:
                    sources = json.loads(sources_str) if isinstance(sources_str, str) else sources_str
                except (json.JSONDecodeError, TypeError):
                    logger.warning("Failed to parse sources JSON: %s", sources_str[:200])

            conv_manager = get_conversation_manager()

            # 复用 add_messages_batch（单事务、严格递增 created_at、批量更新 updated_at）
            success = await conv_manager.add_messages_batch(
                conversation_id=conversation_id,
                messages=[
                    {"role": "user", "content": message},
                    {"role": "assistant", "content": answer, "agent_type": agent_type, "sources": sources},
                ],
            )

            if not success:
                # add_messages_batch 内部已 log；这里报 INTERNAL
                await context.abort(grpc.StatusCode.INTERNAL, "Failed to save conversation messages")
                return  # unreachable

            logger.info(
                "Saved conversation messages via gRPC: conv=%s, agent_type=%s",
                conversation_id, agent_type,
            )
            return conversation_pb2.SaveMessageResponse(
                success=True, conversation_id=conversation_id,
            )
        except grpc.RpcError:
            # 已经是 abort 抛出的，让 gRPC 框架处理
            raise
        except Exception as e:
            logger.error("gRPC SaveMessage error: %s", e, exc_info=True)
            await context.abort(grpc.StatusCode.INTERNAL, f"SaveMessage failed: {str(e)}")
            return  # unreachable

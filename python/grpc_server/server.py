"""
Python gRPC server 启动入口。

在 FastAPI lifespan 中通过 asyncio.create_task(serve_grpc()) 启动，
与 FastAPI 共享事件循环、db_pool、模型单例。
"""
import asyncio
import logging
import os

import grpc

from generated.chat.v1 import chat_pb2_grpc
from generated.conversation.v1 import conversation_pb2_grpc
from generated.embedding.v1 import embedding_pb2_grpc
from grpc_server.chat_service_impl import ChatServiceImpl
from grpc_server.conversation_service_impl import ConversationServiceImpl
from grpc_server.embedding_service_impl import EmbeddingServiceImpl
from grpc_server.cache_client import close_cache_grpc_client

logger = logging.getLogger(__name__)

# 默认端口：与 Java 端 application.yml 的 python.grpc.port 对齐
GRPC_SERVER_HOST = os.getenv("GRPC_SERVER_HOST", "0.0.0.0")
GRPC_SERVER_PORT = int(os.getenv("GRPC_SERVER_PORT", "50051"))


async def serve_grpc() -> None:
    """
    启动 gRPC server（与 FastAPI 同进程同事件循环）。
    ChatService + ConversationService + EmbeddingService 共用 :50051。
    """
    server = grpc.aio.server(
        options=[
            ("grpc.keepalive_time_ms", 60_000),
            ("grpc.keepalive_timeout_ms", 20_000),
            ("grpc.keepalive_permit_without_calls", 1),
        ],
    )
    chat_pb2_grpc.add_ChatServiceServicer_to_server(ChatServiceImpl(), server)
    conversation_pb2_grpc.add_ConversationServiceServicer_to_server(
        ConversationServiceImpl(), server,
    )
    embedding_pb2_grpc.add_EmbeddingServiceServicer_to_server(
        EmbeddingServiceImpl(), server,
    )

    bind_addr = f"{GRPC_SERVER_HOST}:{GRPC_SERVER_PORT}"
    server.add_insecure_port(bind_addr)

    try:
        await server.start()
        logger.info(
            "gRPC server started on %s (services: ChatService, ConversationService, EmbeddingService)",
            bind_addr,
        )
    except Exception as e:
        # gRPC 启动失败不应该杀掉 uvicorn，只 log
        logger.error("Failed to start gRPC server on %s: %s", bind_addr, e)
        return

    try:
        await server.wait_for_termination()
    except asyncio.CancelledError:
        logger.info("gRPC server cancellation received, stopping...")
    finally:
        logger.info("Stopping gRPC server...")
        await server.stop(grace=5.0)
        await close_cache_grpc_client()
        logger.info("gRPC server stopped")

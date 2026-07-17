"""
EmbeddingService gRPC 实现：替换原 Java 端 ONNX 推理路径。

Java chat-service 不再本地加载 BGE-M3 ONNX 模型，
而是通过本服务调用 Python 端 sentence-transformers 的 BGE-M3（HF 原版）。

设计要点：
- 与 FastAPI / gRPC server 共享同一个事件循环，模型已在 lifespan 预加载
- 同步推理放进 run_in_executor，避免阻塞事件循环影响 ChatService 流式响应
- 失败抛 INTERNAL：Java 端 CacheServiceImpl 已做 try-catch 兜底（L2 写入失败不影响 L1）
"""
import asyncio
import logging

import grpc

from generated.embedding.v1 import embedding_pb2, embedding_pb2_grpc
from modules.document_processor.embedder import generate_embeddings_batch

logger = logging.getLogger(__name__)


class EmbeddingServiceImpl(embedding_pb2_grpc.EmbeddingServiceServicer):
    """实现 rag.embedding.v1.EmbeddingService."""

    # BGE-M3 dense embedding 固定 1024 维（与 proto 中约定一致）
    DIM = 1024

    async def Embed(self, request, context):
        """
        gRPC unary 入口：批量文本 → 拼接后的 float32 向量。

        Args:
            request: EmbedRequest（proto，含 repeated string texts）
            context: grpc.aio.ServicerContext

        Returns:
            EmbedResponse（proto，含拼接的 values + dim）
        """
        texts = list(request.texts)
        if not texts:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "texts must not be empty",
            )
            return  # unreachable

        logger.debug("gRPC Embed: %d text(s), first=%r", len(texts), texts[0][:50])

        loop = asyncio.get_event_loop()
        try:
            # 推理放在默认 thread pool，不阻塞 asyncio 事件循环
            vectors = await loop.run_in_executor(
                None,
                lambda: generate_embeddings_batch(texts, batch_size=len(texts)),
            )
        except Exception as e:
            logger.exception("Embedding inference failed: %s", e)
            await context.abort(
                grpc.StatusCode.INTERNAL,
                f"embedding failed: {e}",
            )
            return  # unreachable

        # 拼接为 flat list：values[0:DIM] = texts[0], values[DIM:2*DIM] = texts[1], ...
        flat = [v for vec in vectors for v in vec]
        logger.debug(
            "gRPC Embed done: texts=%d, dim=%d, flat_len=%d",
            len(texts), self.DIM, len(flat),
        )

        return embedding_pb2.EmbedResponse(values=flat, dim=self.DIM)

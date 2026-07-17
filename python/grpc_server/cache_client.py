"""
Python→Java gRPC client：调用 chat-service 的 CacheService。

地址解析策略（v2）：
- 优先通过 NacosServiceDiscovery 拉 chat-service 健康实例，
  读 instance.metadata['grpc-port'] 决定 dial 端口（与 Java 端
  application.yml 的 spring.cloud.nacos.discovery.metadata.grpc-port=50052 对齐）
- Nacos 不可达 / 拉空 / 启动早期：回退到 (fallback_host, fallback_port)
  默认从环境变量 JAVA_GRPC_HOST / JAVA_GRPC_PORT 读

设计要点：
- channel 缓存按 (host, port) 复用；实例列表变化时关闭旧 channel、按新地址重建
- 5 秒超时，缓存回调是 fire-and-forget 性质
"""

import json
import logging
import os
from typing import Optional, Tuple

import grpc

from generated.cache.v1 import cache_pb2, cache_pb2_grpc

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT_SEC = 5.0

# Nacos 不可用时的兜底地址（环境变量配置）
FALLBACK_HOST = os.getenv("JAVA_GRPC_HOST", "localhost")
FALLBACK_PORT = int(os.getenv("JAVA_GRPC_PORT", "50052"))


class CacheGrpcClient:
    """
    Python 端调 Java chat-service CacheService 的 gRPC 客户端（单例懒加载）。

    Args:
        discovery: NacosServiceDiscovery 实例（可为 None —— 此时永远走 fallback）
        fallback_host: 兜底主机
        fallback_port: 兜底端口
    """

    def __init__(
        self,
        discovery: Optional["NacosServiceDiscovery"] = None,
        fallback_host: str = FALLBACK_HOST,
        fallback_port: int = FALLBACK_PORT,
    ) -> None:
        self._discovery = discovery
        self._fallback = (fallback_host, fallback_port)

        # 当前 channel / stub / 当前目标地址（用于判断是否需要重建 channel）
        self._channel: Optional[grpc.aio.Channel] = None
        self._stub = None
        self._current_target: Optional[Tuple[str, int]] = None

    def set_discovery(self, discovery: "NacosServiceDiscovery") -> None:
        """
        注入 NacosServiceDiscovery（供 main.py 在 NacosRegistry.start() 之后调用）。
        """
        self._discovery = discovery

    async def _resolve_target(self) -> Tuple[str, int]:
        """
        决定本次 dial 的 (host, port)。

        优先级：Nacos discovery > fallback（环境变量）。
        Nacos 拉空时记 warn 并回退，保证启动早期 / Nacos 抖动时仍能工作。
        """
        if self._discovery is not None:
            endpoint = self._discovery.pick_endpoint(prefer_metadata_key="grpc-port")
            if endpoint is not None:
                host, port = endpoint
                logger.debug(
                    "CacheGrpcClient resolved chat-service via Nacos: %s:%d",
                    host, port,
                )
                return host, port
            logger.debug(
                "CacheGrpcClient: Nacos returned no instance, using fallback %s:%d",
                self._fallback[0], self._fallback[1],
            )
        return self._fallback

    async def _ensure(self) -> None:
        """
        懒加载 channel。

        实例地址变化时关闭旧 channel，按新地址重建。keepalive 与 server.py / GrpcServerConfig 对齐。
        """
        host, port = await self._resolve_target()
        if (
            self._channel is None
            or self._current_target is None
            or self._current_target != (host, port)
        ):
            # 关闭旧 channel
            if self._channel is not None:
                try:
                    await self._channel.close()
                except Exception:
                    pass
                self._channel = None
                self._stub = None

            target = f"{host}:{port}"
            self._channel = grpc.aio.insecure_channel(
                target,
                options=[
                    ("grpc.keepalive_time_ms", 60_000),
                    ("grpc.keepalive_timeout_ms", 20_000),
                    ("grpc.keepalive_permit_without_calls", 1),
                ],
            )
            self._stub = cache_pb2_grpc.CacheServiceStub(self._channel)
            self._current_target = (host, port)
            logger.info(
                "Initialized gRPC client to Java cache service: %s (via %s)",
                target,
                "Nacos" if self._discovery is not None else "fallback",
            )

    async def close(self) -> None:
        if self._channel is not None:
            await self._channel.close()
            self._channel = None
            self._stub = None
            self._current_target = None

    async def set_cache(
        self,
        question: str,
        answer: str,
        agent_type: str = "chat",
        sources: Optional[list] = None,
        knowledge_base_id: Optional[str] = None,
    ) -> bool:
        """通知 Java 写入 L1 缓存（替换原 /api/chat/cache/set POST）。"""
        if not question or not answer:
            logger.warning("Skipping Java L1 cache notify: question/answer is empty")
            return False

        await self._ensure()
        try:
            sources_str = json.dumps(sources, ensure_ascii=False) if sources else ""
            req = cache_pb2.SetCacheRequest(
                question=question,
                answer=answer,
                agent_type=agent_type or "chat",
                sources=sources_str,
                knowledge_base_id=knowledge_base_id or "",
            )
            resp = await self._stub.SetCache(req, timeout=DEFAULT_TIMEOUT_SEC)
            if resp.success:
                logger.info(
                    "Java L1 cache notified via gRPC (agent_type=%s, has_sources=%s, kb_id=%s)",
                    agent_type, sources is not None, knowledge_base_id or "None",
                )
            else:
                logger.warning("Java gRPC SetCache returned success=false: %s", resp.message)
            return resp.success
        except grpc.aio.AbandonedError as e:
            logger.warning("Java gRPC SetCache abandoned (timeout): %s", e)
        except grpc.RpcError as e:
            logger.warning("Java gRPC SetCache failed: code=%s, detail=%s", e.code(), e.details())
        except Exception as e:
            logger.error("Java gRPC SetCache unexpected error: %s", e)
        return False

    async def clear_l1(self) -> bool:
        """通知 Java 清空 L1 缓存（替换原 /api/chat/cache/l1/clear POST）。"""
        await self._ensure()
        try:
            resp = await self._stub.ClearL1(cache_pb2.ClearL1Request(), timeout=DEFAULT_TIMEOUT_SEC)
            if resp.success:
                logger.info(
                    "Java L1 cache cleared via gRPC: deleted=%d (target=%s:%d)",
                    resp.deleted_count, *self._current_target,
                )
            else:
                logger.warning("Java gRPC ClearL1 returned success=false: %s", resp.message)
            return resp.success
        except grpc.RpcError as e:
            logger.warning("Java gRPC ClearL1 failed: code=%s, detail=%s", e.code(), e.details())
        except Exception as e:
            logger.error("Java gRPC ClearL1 unexpected error: %s", e)
        return False


# 全局单例
_client: Optional[CacheGrpcClient] = None


def get_cache_grpc_client(
    discovery: Optional["NacosServiceDiscovery"] = None,
) -> CacheGrpcClient:
    """
    获取 CacheGrpcClient 单例。

    第一次调用时构造，后续复用。可选注入 discovery（main.py 在 NacosRegistry.start() 之后
    再调一次把 discovery 注入即可——单例内 _discovery 字段会被更新）。
    """
    global _client
    if _client is None:
        _client = CacheGrpcClient(discovery=discovery)
    elif discovery is not None:
        _client.set_discovery(discovery)
    return _client


async def close_cache_grpc_client() -> None:
    """关闭全局 gRPC 客户端（在 FastAPI lifespan 关闭时调用）。"""
    global _client
    if _client is not None:
        await _client.close()
        _client = None

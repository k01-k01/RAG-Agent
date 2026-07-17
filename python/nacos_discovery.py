"""
Nacos 服务订阅器（Python 端，跨服务发现用）。

按 serviceName 拉健康实例列表，周期刷新，支持按 metadata 字段选端口。

设计要点（对齐 Java 端 NacosGrpcNameResolver.java 的设计）：
- 复用同进程内 NacosRegistry 已经创建的 NacosNamingService 客户端（不引入第二条 Nacos 长连接）
- 启动时调 list_instances(subscribe=True) 触发 Nacos 推一次；之后每 10s 调一次刷新
- Nacos 抛异常时保持上次列表（不抛、不清空），调用方拿到的是 stale-but-safe 的数据
- 首次拉空时返回空列表，调用方决定是否回退到环境变量硬编码
- pick_endpoint 默认 round_robin 选实例；可选 prefer_metadata_key 从 instance.metadata 读端口

使用场景：
- CacheGrpcClient 用此发现 chat-service 实例（读 metadata.grpc-port 决定 dial 端口）
- 未来 Gateway 直连 Python / 其他 gRPC 客户端也可以复用
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import os
from typing import List, Optional, Tuple

from v2.nacos import (
    Instance,
    ListInstanceParam,
    NacosNamingService,
)

logger = logging.getLogger(__name__)


# 默认 Nacos 分组（与 application.yml spring.cloud.nacos.discovery.group 对齐）
DEFAULT_GROUP = "DEFAULT_GROUP"
DEFAULT_NAMESPACE = "public"
DEFAULT_REFRESH_INTERVAL = 10.0  # 秒，与 Java 端 NacosGrpcNameResolver.REFRESH_INTERVAL_SECONDS 对齐


class NacosServiceDiscovery:
    """
    按 serviceName 订阅健康实例 + 提供 round_robin 选实例。

    Args:
        service_name: Nacos 上的服务名（如 "chat-service"）
        group_name: Nacos 分组，默认 DEFAULT_GROUP
        namespace_id: Nacos namespace，默认 public
        refresh_interval: 实例列表刷新周期（秒），默认 10s
        healthy_only: 是否只保留 healthy+enabled+weight>0 的实例，默认 True
    """

    def __init__(
        self,
        service_name: str,
        group_name: str = DEFAULT_GROUP,
        namespace_id: str = DEFAULT_NAMESPACE,
        refresh_interval: float = DEFAULT_REFRESH_INTERVAL,
        healthy_only: bool = True,
    ) -> None:
        self.service_name = service_name
        self.group_name = group_name
        self.namespace_id = namespace_id
        self.refresh_interval = refresh_interval
        self.healthy_only = healthy_only

        # 由 set_client() 注入；为 None 时 pick_endpoint 走空列表（调用方自行 fallback）
        self._client: Optional[NacosNamingService] = None

        # 缓存的实例列表 + round_robin 计数器
        self._instances: List[Instance] = []
        self._rr_cycle = itertools.count()

        # 周期刷新任务
        self._refresh_task: Optional[asyncio.Task] = None
        self._lock = asyncio.Lock()
        self._started = False

    def set_client(self, client: Optional[NacosNamingService]) -> None:
        """
        注入 NacosNamingService 客户端。

        通常由 NacosRegistry.start() 之后调用：
            discovery.set_client(registry.get_naming_service())
        """
        self._client = client

    async def start(self) -> None:
        """
        启动订阅：首次拉一次 + 周期刷新。

        Nacos 不可达 / 客户端未注入时仅 warn，不抛异常（fail-soft）。
        """
        if self._started:
            return

        if self._client is None:
            logger.warning(
                "NacosServiceDiscovery for [%s] has no client set, "
                "pick_endpoint will return empty until set_client() is called.",
                self.service_name,
            )
            self._started = True
            return

        self._started = True
        # 首次拉取（不阻塞 start()，让进程先起来）
        await self._refresh()
        # 周期刷新
        self._refresh_task = asyncio.create_task(
            self._refresh_loop(),
            name=f"nacos-discovery-{self.service_name}",
        )
        logger.info(
            "NacosServiceDiscovery for [%s] started (group=%s, refresh=%.1fs)",
            self.service_name, self.group_name, self.refresh_interval,
        )

    async def stop(self) -> None:
        """停止周期刷新任务（不关闭 NacosNamingService，由 NacosRegistry 统一管理）。"""
        self._started = False
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
            self._refresh_task = None
        logger.info("NacosServiceDiscovery for [%s] stopped", self.service_name)

    async def _refresh_loop(self) -> None:
        """周期刷新循环，独立 task，异常不外抛。"""
        try:
            while self._started:
                await asyncio.sleep(self.refresh_interval)
                if not self._started:
                    return
                await self._refresh()
        except asyncio.CancelledError:
            return
        except Exception as e:
            logger.error(
                "NacosServiceDiscovery [%s] refresh loop crashed: %s",
                self.service_name, e, exc_info=True,
            )

    async def _refresh(self) -> None:
        """
        拉一次实例列表，写入 self._instances。

        Nacos 抛异常时保持上次列表不变（不回调、不清空），
        与 Java 端 NacosGrpcNameResolver.doRefresh 容错策略对齐。
        """
        if self._client is None:
            return

        async with self._lock:
            try:
                # v3 client 的 list_instances 内部会做 subscribe（subscribe=True 时）
                # 触发 Nacos 推一次；同时返回当前已知实例。
                instances = await self._client.list_instances(ListInstanceParam(
                    service_name=self.service_name,
                    group_name=self.group_name,
                    clusters=[],
                    subscribe=True,
                    healthy_only=self.healthy_only if self.healthy_only else None,
                ))
            except Exception as e:
                logger.warning(
                    "Failed to list instances for [%s]: %s. Keeping previous list (size=%d).",
                    self.service_name, e, len(self._instances),
                )
                return

            if instances is None:
                instances = []

            # healthy_only 客户端过滤只是服务端的 best-effort；本地再过滤一次 weight>0
            filtered: List[Instance] = []
            for ins in instances:
                if not ins.healthy or not ins.enabled:
                    continue
                # weight<=0 的实例在 nacos 2.x 里语义是"不接收流量"，跳过
                if ins.weight <= 0:
                    continue
                if not ins.ip or ins.port <= 0:
                    continue
                filtered.append(ins)

            if not filtered:
                # 不主动清空：保留上次列表，避免上游 channel 抖动
                logger.warning(
                    "No eligible instances for [%s] from Nacos. Keeping previous list (size=%d).",
                    self.service_name, len(self._instances),
                )
                return

            self._instances = filtered
            logger.debug(
                "Refreshed [%s] instance list: %d healthy instance(s) -> %s",
                self.service_name, len(filtered),
                [(ins.ip, ins.port) for ins in filtered],
            )

    def _resolve_port(self, ins: Instance, prefer_metadata_key: Optional[str]) -> int:
        """
        从 instance 决定端口。

        优先级：
        1. prefer_metadata_key 指定时，优先读 instance.metadata[prefer_metadata_key]（与 Java 端
           chat-service 把 grpc-port=50052 写在 metadata 一致）
        2. 回退到 instance.port
        """
        if prefer_metadata_key:
            md = ins.metadata or {}
            v = md.get(prefer_metadata_key)
            if v:
                try:
                    return int(v)
                except (TypeError, ValueError):
                    logger.warning(
                        "Instance [%s:%d] metadata[%s]=%r is not int, "
                        "falling back to instance.port=%d",
                        ins.ip, ins.port, prefer_metadata_key, v, ins.port,
                    )
        return ins.port

    def pick_endpoint(
        self,
        prefer_metadata_key: Optional[str] = None,
    ) -> Optional[Tuple[str, int]]:
        """
        round_robin 选一个 (host, port)。

        Returns:
            (host, port) 元组；列表为空时返回 None（调用方自行决定 fallback）。
        """
        if not self._instances:
            return None

        idx = next(self._rr_cycle) % len(self._instances)
        ins = self._instances[idx]
        port = self._resolve_port(ins, prefer_metadata_key)
        return (ins.ip, port)

    @property
    def instance_count(self) -> int:
        """当前缓存的健康实例数（用于观测/debug）。"""
        return len(self._instances)


# =============================================================================
# 工厂：从环境变量构造 NacosServiceDiscovery（保留环境变量兜底能力）
# =============================================================================
def make_chat_service_discovery(
    fallback_host: Optional[str] = None,
    fallback_port: Optional[int] = None,
) -> Tuple[NacosServiceDiscovery, Tuple[str, int]]:
    """
    构造 chat-service 的发现器 + 兜底地址。

    兜底地址从环境变量 JAVA_GRPC_HOST / JAVA_GRPC_PORT 读（与原 cache_client.py 行为一致），
    给"Nacos 不可用 / 启动早期"留一个安全回退。

    Returns:
        (discovery, (fallback_host, fallback_port))
    """
    discovery = NacosServiceDiscovery(
        service_name="chat-service",
        group_name=os.getenv("NACOS_GROUP", DEFAULT_GROUP),
        namespace_id=os.getenv("NACOS_NAMESPACE", DEFAULT_NAMESPACE),
    )
    fallback = (
        fallback_host or os.getenv("JAVA_GRPC_HOST", "localhost"),
        fallback_port if fallback_port is not None else int(os.getenv("JAVA_GRPC_PORT", "50052")),
    )
    return discovery, fallback

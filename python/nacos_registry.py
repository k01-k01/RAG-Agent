"""
Nacos 服务注册封装（Python 端）。

将当前 FastAPI/gRPC 进程注册到 Nacos 2.x，service name 默认 `python-grpc-server`，
gRPC 端口 50051（被 Java chat-service 的 gRPC NameResolver 通过 lb://python-grpc-server 发现）。

设计要点：
- **v3 客户端是全异步 API**（`async def`），必须 await。无需 run_in_executor 包装。
- **心跳模型**：v3 client 启动后保持 gRPC 通道连接到 Nacos :9848（gRPC 端口 = server port + 1000），
  通道本身就是心跳 —— 不需要在用户代码里写循环。被 SIGKILL 时通道断开，Nacos 15s 内自动过期。
- **IP 检测**：`socket.gethostbyname(socket.gethostname())` 在多数环境会返回 127.0.0.1，
  采用 UDP "connect" 技巧探测出站 IP（不真发包）；环境变量 SERVICE_IP 会先验证是否属于当前
  主机，避免 DHCP 地址变化后继续向 Nacos 注册旧地址。
- **fail-soft**：Nacos 不可达时记录 warning 但不抛异常 —— FastAPI 启动不阻塞；
  注销失败也只 warn（ephemeral 实例最终会被 Nacos 自动清理）。
"""

from __future__ import annotations

import logging
import os
import socket
import sys
import ipaddress
from dataclasses import dataclass
from typing import Optional

import psutil

# nacos-sdk-python v3.x 的 import 路径是 v2.nacos（package 名仍是 v2，与 Nacos server 版本无关）
from v2.nacos import (
    ClientConfigBuilder,
    DeregisterInstanceParam,
    GRPCConfig,
    NacosNamingService,
    RegisterInstanceParam,
)

logger = logging.getLogger(__name__)


# =============================================================================
# 配置
# =============================================================================
@dataclass
class RegistryConfig:
    """注册配置。from_env() 优先从环境变量读，给开发/容器化两种场景都留了入口。"""

    server_address: str = "127.0.0.1:8848"          # Nacos HTTP 端口
    namespace_id: str = "public"
    service_name: str = "python-grpc-server"
    group_name: str = "DEFAULT_GROUP"
    cluster_name: str = "DEFAULT"
    grpc_port: int = 50051                          # chat-service 实际 dial 的端口
    http_port: int = 8000                           # Gateway 路由的端口（本期未走 Nacos）
    weight: float = 1.0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "RegistryConfig":
        return cls(
            server_address=os.getenv("NACOS_SERVER_ADDR", "127.0.0.1:8848"),
            namespace_id=os.getenv("NACOS_NAMESPACE", "public"),
            service_name=os.getenv("NACOS_SERVICE_NAME", "python-grpc-server"),
            group_name=os.getenv("NACOS_GROUP", "DEFAULT_GROUP"),
            grpc_port=int(os.getenv("GRPC_PORT", os.getenv("GRPC_SERVER_PORT", "50051"))),
            http_port=int(os.getenv("HTTP_PORT", "8000")),
        )


# =============================================================================
# IP 检测
# =============================================================================
def _interface_ipv4s() -> dict[str, list[str]]:
    """Return non-loopback IPv4 addresses grouped by interface name."""
    result: dict[str, list[str]] = {}
    for interface, addresses in psutil.net_if_addrs().items():
        ipv4s = [
            address.address
            for address in addresses
            if address.family == socket.AF_INET and address.address != "127.0.0.1"
        ]
        if ipv4s:
            result[interface] = ipv4s
    return result


def _preferred_lan_ip(interface_ipv4s: dict[str, list[str]]) -> Optional[str]:
    """Pick a physical LAN address before VPN/tunnel addresses on macOS."""
    if sys.platform != "darwin":
        return None

    for interface in sorted(interface_ipv4s):
        if not interface.startswith("en"):
            continue
        for address in interface_ipv4s[interface]:
            parsed = ipaddress.ip_address(address)
            if parsed.is_private and not parsed.is_loopback and not parsed.is_link_local:
                return address
    return None


def _detect_outbound_ip(server_host: str, server_port: int) -> str:
    """
    探测本机出站 IP。优先级：有效的 SERVICE_IP > macOS 物理网卡 > UDP 探测 > loopback。

    UDP "connect" 不会真发包（UDP 是无连接的），但 getsockname() 能返回本端路由 IP，
    比 socket.gethostbyname(socket.gethostname()) 可靠得多（后者在 Linux/Docker 下
    常返回 127.0.0.1）。
    ⚠️ Mac 坑：如果 server_host 是 localhost/127.0.0.1，UDP connect 走 loopback，
    getsockname() 也会返回 127.0.0.1 —— 注册到 Nacos 后 Gateway/Nacos 容器看到
    127.0.0.1 是自己或本机，路由会失败。
    解决：target 是 loopback 时显式 connect 到一个公网地址来强制走真实出网路由。
    """
    interface_ipv4s = _interface_ipv4s()
    local_ipv4s = {
        address
        for addresses in interface_ipv4s.values()
        for address in addresses
    }

    env_ip = os.getenv("SERVICE_IP", "").strip()
    if env_ip:
        if env_ip in local_ipv4s or env_ip == "127.0.0.1":
            return env_ip
        logger.warning(
            "Configured SERVICE_IP=%s is not assigned to this host; "
            "falling back to automatic outbound IP detection.",
            env_ip,
        )

    lan_ip = _preferred_lan_ip(interface_ipv4s)
    if lan_ip:
        logger.info("Auto-detected physical LAN IP for Nacos registration: %s", lan_ip)
        return lan_ip

    # 如果 Nacos 配在 localhost / 127.0.0.1，UDP connect 会走 loopback 拿到 127.0.0.1
    # —— 这种情况下把探测目标换成外网 IP，强制走真实出网路由
    is_loopback_target = server_host in ("localhost", "127.0.0.1", "::1") or server_host.startswith("127.")
    probe_target = ("8.8.8.8", 80) if is_loopback_target else (server_host, server_port)

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            # connect() 只在本地做路由选择，不发包
            s.connect(probe_target)
            return s.getsockname()[0]
        finally:
            s.close()
    except OSError as e:
        logger.warning(
            "Outbound IP detection failed (probe=%s): %s, falling back to 127.0.0.1. "
            "If the registration IP is wrong, set SERVICE_IP env var explicitly.",
            probe_target, e,
        )
        return "127.0.0.1"


# =============================================================================
# 注册器
# =============================================================================
class NacosRegistry:
    """
    封装 NacosNamingService 的注册/注销生命周期。

    用法（FastAPI lifespan 中）：
        reg = NacosRegistry(RegistryConfig.from_env())
        await reg.start()         # 注册实例 + 保持 gRPC 通道
        # ... 应用运行 ...
        await reg.stop()          # 优雅注销
    """

    def __init__(self, cfg: RegistryConfig):
        self.cfg = cfg
        self.client: Optional[NacosNamingService] = None
        self.ip: Optional[str] = None
        self._registered: bool = False

    async def start(self) -> None:
        """
        构造 NacosNamingService 客户端并注册当前实例。

        Nacos 不可达时 **不抛异常**：log warn 后返回，进程继续运行
        （FastAPI 启动不受影响，gRPC server 与 L1/L2 缓存功能照常）。
        """
        if os.getenv("NACOS_REGISTRY_ENABLED", "true").lower() not in ("1", "true", "yes"):
            logger.info("Nacos registry disabled by NACOS_REGISTRY_ENABLED")
            return

        server_host, _, port_s = self.cfg.server_address.partition(":")
        server_port = int(port_s) if port_s else 8848

        self.ip = _detect_outbound_ip(server_host, server_port)

        try:
            client_config = (
                ClientConfigBuilder()
                .server_address(self.cfg.server_address)
                .namespace_id(self.cfg.namespace_id)
                .log_level(self.cfg.log_level)
                .grpc_config(GRPCConfig(grpc_timeout=5000, port_offset=1000))
                .build()
            )
            self.client = await NacosNamingService.create_naming_service(client_config)
        except Exception as e:
            logger.error(
                "NACOS REGISTRY FAILED: Failed to create Nacos client (%s): %s. "
                "python-grpc-server will NOT be discoverable! "
                "Check that Nacos gRPC port 9848 is reachable from this machine, "
                "and nacos-sdk-python grpcio dependencies are correct.",
                self.cfg.server_address, e, exc_info=True,
            )
            self.client = None
            return

        try:
            logger.info(
                "Attempting Nacos register instance: ip=%s, http_port=%d, grpc_port=%d, "
                "service=%s, group=%s, cluster=%s",
                self.ip, self.cfg.http_port, self.cfg.grpc_port,
                self.cfg.service_name, self.cfg.group_name, self.cfg.cluster_name,
            )
            # 方案 2：Nacos instance.port 走 HTTP（8000），gRPC 端口写到 metadata.grpc-port。
            # chat-service 内部用 NacosGrpcNameResolver 读 metadata.grpc-port（50051）决定 dial 哪个端口。
            # Gateway 的 lb://python-grpc-server 走默认 instance.port = 8000，无需任何自定义 LB。
            # 历史原因：之前 instance.port=50051 让 Gateway HTTP 走 gRPC 端口失败，现已纠正。
            ok = await self.client.register_instance(RegisterInstanceParam(
                service_name=self.cfg.service_name,
                group_name=self.cfg.group_name,
                cluster_name=self.cfg.cluster_name,
                ip=self.ip,
                port=self.cfg.http_port,
                weight=self.cfg.weight,
                enabled=True,
                healthy=True,
                ephemeral=True,
                metadata={
                    # grpc-port：被 chat-service 的 gRPC NameResolver 拉到这个字段
                    # 决定 dial 端口（chat-service 自身注册 8082，gRPC 端口在 metadata 里）
                    "grpc-port": str(self.cfg.grpc_port),
                    # http-port：冗余记录，方便运维从 Nacos console 一眼看出 HTTP 端口
                    "http-port": str(self.cfg.http_port),
                },
            ))
            self._registered = bool(ok)
            logger.info(
                "Nacos registered %s:%d (http) as %s/%s (cluster=%s, ephemeral=true) "
                "-> %s, metadata={grpc-port=%d, http-port=%d}",
                self.ip, self.cfg.http_port,
                self.cfg.service_name, self.cfg.group_name, self.cfg.cluster_name, ok,
                self.cfg.grpc_port, self.cfg.http_port,
            )
        except Exception as e:
            logger.error(
                "NACOS REGISTRY FAILED: Failed to register instance to Nacos: %s. "
                "IP=%s, http_port=%d, grpc_port=%d, server=%s. "
                "chat-service will fall back to localhost:50051 via NameResolver.",
                e, self.ip, self.cfg.http_port, self.cfg.grpc_port, self.cfg.server_address,
                exc_info=True,
            )
            self._registered = False

    def get_naming_service(self) -> Optional[NacosNamingService]:
        """
        暴露内部 NamingService，供同进程内的订阅器（如 NacosServiceDiscovery）复用。

        返回 None 表示当前未注册到 Nacos（Nacos 不可达 / 注册被关闭）。
        """
        return self.client

    async def stop(self) -> None:
        """
        优雅注销 + 关闭客户端。Nacos 异常时只 warn 不抛。
        """
        if self.client is None or self.ip is None:
            return

        if self._registered:
            try:
                await self.client.deregister_instance(DeregisterInstanceParam(
                    service_name=self.cfg.service_name,
                    group_name=self.cfg.group_name,
                    cluster_name=self.cfg.cluster_name,
                    ip=self.ip,
                    port=self.cfg.http_port,
                    ephemeral=True,
                ))
                logger.info("Nacos deregistered %s:%d", self.ip, self.cfg.grpc_port)
            except Exception as e:
                logger.warning("Nacos deregister failed (ephemeral will auto-expire ~15s): %s", e)

        try:
            await self.client.shutdown()
        except Exception as e:
            logger.warning("Nacos client shutdown error: %s", e)
        finally:
            self.client = None
            self._registered = False

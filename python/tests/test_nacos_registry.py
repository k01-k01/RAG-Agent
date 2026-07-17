import os
import socket
import unittest
from unittest.mock import patch

from nacos_registry import _detect_outbound_ip


class DetectOutboundIpTest(unittest.TestCase):
    def test_uses_service_ip_when_it_belongs_to_host(self):
        with (
            patch.dict(os.environ, {"SERVICE_IP": "192.168.206.127"}),
            patch(
                "nacos_registry._interface_ipv4s",
                return_value={"en0": ["192.168.206.127"]},
            ),
        ):
            self.assertEqual(
                _detect_outbound_ip("localhost", 8848),
                "192.168.206.127",
            )

    def test_ignores_stale_service_ip(self):
        with (
            patch.dict(os.environ, {"SERVICE_IP": "192.0.2.10"}),
            patch(
                "nacos_registry._interface_ipv4s",
                return_value={"en0": ["192.168.206.127"]},
            ),
        ):
            self.assertEqual(
                _detect_outbound_ip("localhost", 8848),
                "192.168.206.127",
            )

    def test_prefers_physical_interface_over_vpn_route(self):
        with (
            patch.dict(os.environ, {"SERVICE_IP": ""}),
            patch(
                "nacos_registry._interface_ipv4s",
                return_value={
                    "utun1024": ["198.18.0.1"],
                    "en0": ["192.168.206.127"],
                },
            ),
            patch.object(socket.socket, "connect") as connect,
        ):
            self.assertEqual(
                _detect_outbound_ip("localhost", 8848),
                "192.168.206.127",
            )
            connect.assert_not_called()


if __name__ == "__main__":
    unittest.main()

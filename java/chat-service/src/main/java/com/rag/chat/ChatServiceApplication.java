package com.rag.chat;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

/**
 * chat-service 入口。
 * 启用服务发现（Nacos）：本服务的 HTTP 8082 端口会被 Gateway 通过 lb://chat-service 发现；
 * 同时本服务内自定义的 gRPC NameResolver 通过 Nacos 拉 Python gRPC server 实例列表。
 */
@SpringBootApplication
@EnableDiscoveryClient
public class ChatServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChatServiceApplication.class, args);
    }
}
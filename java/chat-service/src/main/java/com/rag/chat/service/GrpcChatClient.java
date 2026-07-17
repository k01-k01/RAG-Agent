package com.rag.chat.service;

import com.rag.chat.dto.ChatRequest;
import com.rag.chat.grpc.ChatGrpcClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

/**
 * gRPC 通道的聊天客户端：包装 ChatGrpcClient 让 ChatController 通过统一接口调用。
 * <p>
 * 仅在 {@code chat.client.protocol=grpc} 时由 Spring 加载。
 * HTTP 模式下，{@link HttpChatClient} 替代它（用 @ConditionalOnMissingBean 兜底）。
 */
@Component("grpcChatClient")
@ConditionalOnProperty(name = "chat.client.protocol", havingValue = "grpc")
public class GrpcChatClient {

    @Autowired
    private ChatGrpcClient delegate;

    public Flux<String> chatStream(ChatRequest request) {
        return delegate.chatStream(request);
    }
}

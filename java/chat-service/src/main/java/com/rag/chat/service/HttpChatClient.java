package com.rag.chat.service;

import com.rag.chat.dto.ChatRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * HTTP 通道的聊天客户端：现有 WebClient + SSE 透传逻辑。
 * <p>
 * 从 ChatController 抽出，保留原始实现（包括"双重 data: 包装坑"的 byte 解码方案），
 * 仅供 protocol=http 时使用。
 */
@Component
@ConditionalOnMissingBean(name = "grpcChatClient")
public class HttpChatClient {

    private static final Logger logger = LoggerFactory.getLogger(HttpChatClient.class);

    @Autowired
    private WebClient pythonWebClient;

    public Flux<String> chatStream(ChatRequest request) {
        String knowledgeBaseId = request.getKnowledgeBaseId();
        String conversationId = request.getConversationId();

        Map<String, Object> pythonRequestBody = new HashMap<>();
        pythonRequestBody.put("message", request.getMessage());
        if (knowledgeBaseId != null && !knowledgeBaseId.isEmpty()) {
            pythonRequestBody.put("knowledge_base_id", knowledgeBaseId);
        }
        if (conversationId != null && !conversationId.isEmpty()) {
            pythonRequestBody.put("conversation_id", conversationId);
        }

        logger.debug("HTTP chatStream → POST /api/chat/stream, body={}", pythonRequestBody);

        return pythonWebClient.post()
                .uri("/api/chat/stream")
                .bodyValue(pythonRequestBody)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchangeToFlux(response -> {
                    if (!response.statusCode().is2xxSuccessful()) {
                        logger.error("Python service returned status: {}", response.statusCode());
                        return Flux.just(
                                "event: error\ndata: {\"type\":\"error\",\"content\":\"Python服务返回错误: " + response.statusCode() + "\"}\n\n");
                    }
                    return response.bodyToFlux(DataBuffer.class)
                            .map(buffer -> {
                                String chunk = StandardCharsets.UTF_8.decode(buffer.asByteBuffer()).toString();
                                DataBufferUtils.release(buffer);
                                logger.trace("SSE raw chunk: {}", chunk);
                                return chunk;
                            });
                })
                .doOnNext(data -> logger.trace("SSE forwarded chunk: {}", data))
                .doOnError(e -> logger.error("Error calling Python SSE: {}", e.getMessage()))
                .onErrorResume(e -> Flux.just(
                        "event: error\ndata: {\"type\":\"error\",\"content\":\"服务暂时不可用，请稍后再试。\"}\n\n"
                ));
    }
}

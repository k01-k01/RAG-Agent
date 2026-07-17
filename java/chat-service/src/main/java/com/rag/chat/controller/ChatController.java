package com.rag.chat.controller;

import com.rag.chat.cache.L2SemanticCache;
import com.rag.chat.cache.L2SemanticCache.L2Entry;
import com.rag.chat.dto.ChatRequest;
import com.rag.chat.grpc.ConversationGrpcClient;
import com.rag.chat.service.CacheService;
import com.rag.chat.service.CacheService.CacheEntry;
import com.rag.chat.service.GrpcChatClient;
import com.rag.chat.service.HttpChatClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Semaphore;



/**
 * 聊天控制器：HTTP/SSE 入口（前端调用），内部按 chat.client.protocol 配置
 * 走 HTTP（{@link HttpChatClient}）或 gRPC（{@link GrpcChatClient}）。
 * <p>
 * HTTP 端点（/api/chat/stream）始终保留 —— 走 SSE 与前端通信；
 * "HTTP/gRPC 二选一"指的是 chat-service 内部调 Python 的通道，与前端无关。
 * <p>
 * 缓存策略（改造后 L1+L2 都由 Java 端处理）：
 * <ol>
 *   <li>先查 L1（Redis 精确匹配）</li>
 *   <li>L1 miss → 算 query embedding → 查 L2（pgvector 语义匹配）</li>
 *   <li>L2 miss → gRPC ChatStream → Python Agent（query 仍以字符串传）</li>
 * </ol>
 */
@RestController
@RequestMapping("/api/chat")
public class ChatController {

    private static final Logger logger = LoggerFactory.getLogger(ChatController.class);

    // 限制缓存命中时异步保存对话的并发数，防止高并发下压垮 Python 端
    private static final Semaphore CACHE_SAVE_SEMAPHORE = new Semaphore(5);

    @Autowired
    private CacheService cacheService;

    @Autowired
    private L2SemanticCache l2Cache;

    @Autowired(required = false)
    @Qualifier("httpChatClient")
    private HttpChatClient httpChatClient;

    @Autowired(required = false)
    @Qualifier("grpcChatClient")
    private GrpcChatClient grpcChatClient;

    @Autowired(required = false)
    private ConversationGrpcClient conversationGrpcClient;

    /**
     * HTTP 通道下保存对话到 Python 的 WebClient 注入（保留原 ChatController 行为）。
     */
    @Autowired(required = false)
    private WebClient pythonWebClient;

    @Value("${chat.client.protocol:http}")
    private String protocol;

    /**
     * POST 方式 SSE 流式聊天接口
     * 前端通过 fetch + ReadableStream 调用
     * <p>
     * 缓存策略：
     * 1. 先检查一级缓存（Redis 精确匹配）
     * 2. 命中则模拟流式输出返回
     * 3. 未命中则检查二级缓存（pgvector 语义匹配，由 Java 本地 ONNX 算 query embedding）
     * 4. 二级命中则模拟流式输出并回填 L1
     * 5. 二级 miss 则调用 Python 侧接口（HTTP 或 gRPC）
     * <p>
     * 注意：使用 TEXT_PLAIN_VALUE 而非 TEXT_EVENT_STREAM_VALUE，
     * 因为 Python 后端已经返回了完整的 SSE 格式（event:/data: 行），
     * 如果使用 TEXT_EVENT_STREAM_VALUE，Spring WebFlux 会对 Flux&lt;String&gt;
     * 的每个元素自动添加 "data:" 前缀，导致 SSE 格式被破坏。
     */
    @PostMapping(value = "/stream", produces = MediaType.TEXT_PLAIN_VALUE)
    public Flux<String> chatStream(@RequestBody ChatRequest request) {
        String message = request.getMessage();
        String knowledgeBaseId = request.getKnowledgeBaseId();
        String conversationId = request.getConversationId();

        logger.debug("Chat request: message={}, kbId={}, convId={}, protocol={}",
                message, knowledgeBaseId, conversationId, protocol);

        // ========== L1 缓存检查（Redis 精确匹配，按知识库 ID 隔离） ==========
        CacheEntry cacheEntry = cacheService.getCachedAnswerWithType(message, knowledgeBaseId);
        if (cacheEntry != null) {
            String cachedAnswer = cacheEntry.getAnswer();
            String agentType = cacheEntry.getAgentType();
            logger.info("L1 cache HIT for message: '{}', agent_type={}, returning cached answer (length: {})",
                    message, agentType, cachedAnswer.length());
            return buildCacheHitFlux(cachedAnswer, agentType, message, conversationId,
                    cacheEntry.getSources());
        }

        logger.debug("L1 cache MISS for message: '{}', trying L2 (pgvector)", message);

        // ========== L2 缓存检查（pgvector 语义匹配，Java 端 ONNX 算 query embedding） ==========
        Optional<L2Entry> l2Hit = l2Cache.findSimilar(message, knowledgeBaseId);
        if (l2Hit.isPresent()) {
            L2Entry entry = l2Hit.get();
            String cachedAnswer = entry.answer();
            String agentType = entry.agentType() != null ? entry.agentType() : "chat";
            String sources = entry.sources();
            logger.info("L2 cache HIT for message: '{}', similarity={}, agent_type={}, answer_length={}",
                    message, String.format("%.4f", entry.similarity()),
                    agentType, cachedAnswer.length());

            // 回填 L1（下次相同问题走精确匹配，零网络）
            cacheService.setCachedAnswer(message, cachedAnswer, agentType, sources, knowledgeBaseId);

            return buildCacheHitFlux(cachedAnswer, agentType, message, conversationId, sources);
        }

        logger.debug("L2 cache MISS for message: '{}', calling Python service via {}", message, protocol);

        // ========== L1 + L2 都未命中：按 protocol 走 HTTP 或 gRPC 调 Python ==========
        if ("grpc".equals(protocol) && grpcChatClient != null) {
            return grpcChatClient.chatStream(request);
        }
        if (httpChatClient == null) {
            // 兜底：protocol=grpc 但 grpcChatClient 注入失败,又没 HttpChatClient 兜底
            return Flux.just("event: error\ndata: {\"type\":\"error\",\"content\":\"无可用聊天通道 (grpcChatClient/httpChatClient 均未注入)}\n\n");
        }
        return httpChatClient.chatStream(request);
    }

    /**
     * 构造缓存命中时的 SSE 流：agent 事件 + conversation_id 事件 + 缓存提示 + 模拟流式输出。
     * 命中 L1 或 L2 都复用同一套逻辑。
     */
    private Flux<String> buildCacheHitFlux(String cachedAnswer, String agentType,
                                           String message, String conversationId,
                                           String sources) {
        // ===== 异步保存对话到数据库（不阻塞 SSE 流响应） =====
        // 使用信号量控制并发，超出限制时跳过保存（不影响主流程）
        if (CACHE_SAVE_SEMAPHORE.tryAcquire()) {
            try {
                if ("grpc".equals(protocol) && conversationGrpcClient != null) {
                    // gRPC 通道
                    conversationGrpcClient.saveMessageAsync(
                            conversationId, message, cachedAnswer,
                            agentType, sources);
                    CACHE_SAVE_SEMAPHORE.release();
                } else if (pythonWebClient != null) {
                    // HTTP 通道（保留原 ChatController 实现）
                    saveConversationViaHttp(conversationId, message, cachedAnswer, agentType, sources);
                } else {
                    logger.warn("No channel available to save conversation, releasing semaphore");
                    CACHE_SAVE_SEMAPHORE.release();
                }
            } catch (Exception e) {
                logger.error("Failed to dispatch conversation save: {}", e.getMessage());
                CACHE_SAVE_SEMAPHORE.release();
            }
        } else {
            logger.warn("Cache save queue full, skipping conversation save for message: '{}'", message);
        }

        // 构建事件列表：先发送 agent 类型事件
        List<String> events = new ArrayList<>();
        events.add(String.format(
                "event: agent\ndata: {\"type\":\"agent\",\"content\":\"%s\"}\n\n",
                agentType
        ));

        // 如果有 conversationId，发送 conversation_id 事件
        if (conversationId != null && !conversationId.isEmpty()) {
            events.add(String.format(
                    "event: conversation_id\ndata: {\"type\":\"conversation_id\",\"content\":\"%s\"}\n\n",
                    conversationId
            ));
        }

        // 发送缓存命中提示
        events.add("event: message\ndata: {\"type\":\"text\",\"content\":\"⚡ [命中缓存]\\n\\n\"}\n\n");

        // ✅ 补发 sources 事件：L1/L2 命中时，前端应看到检索来源卡片
        // sources 已是 JSON 字符串，原样嵌入 data 字段即可
        if (sources != null && !sources.isEmpty()) {
            events.add(String.format(
                    "event: message\ndata: {\"type\":\"sources\",\"content\":%s}\n\n",
                    sources
            ));
        }

        // 分开发射每个事件，然后模拟流式输出
        return Flux.fromIterable(events)
                .concatWith(cacheService.simulateStreamFromCache(cachedAnswer));
    }

    /**
     * GET 方式 SSE 流式聊天接口（用于测试）
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_PLAIN_VALUE)
    public Flux<String> chatStreamGet(
            @RequestParam String message,
            @RequestParam(required = false) String knowledgeBaseId,
            @RequestParam(required = false) String conversationId) {

        ChatRequest request = new ChatRequest(message, knowledgeBaseId, conversationId);
        return chatStream(request);
    }

    /**
     * 通过 HTTP 异步保存对话到 Python（保留原 ChatController 实现，
     * 行为：fire-and-forget，失败仅 log，不抛异常）。
     */
    private void saveConversationViaHttp(
            String conversationId, String message, String answer,
            String agentType, String sources) {
        Map<String, Object> saveBody = new HashMap<>();
        saveBody.put("message", message);
        saveBody.put("answer", answer);
        saveBody.put("agent_type", agentType);
        saveBody.put("sources", sources);
        if (conversationId != null && !conversationId.isEmpty()) {
            saveBody.put("conversation_id", conversationId);
        }

        pythonWebClient.post()
                .uri("/api/conversations/save_message")
                .bodyValue(saveBody)
                .retrieve()
                .bodyToMono(String.class)
                .subscribe(
                        result -> {
                            CACHE_SAVE_SEMAPHORE.release();
                            logger.info("Saved conversation via cache: {}", result);
                        },
                        error -> {
                            CACHE_SAVE_SEMAPHORE.release();
                            logger.error("Failed to save conversation via cache: {}", error.getMessage());
                        }
                );
    }
}

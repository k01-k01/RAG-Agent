package com.rag.chat.grpc;

import com.rag.chat.cache.L2SemanticCache;
import com.rag.chat.embedding.BgeM3Embedder;
import com.rag.chat.service.CacheService;
import com.rag.proto.cache.v1.CacheServiceGrpc;
import com.rag.proto.cache.v1.ClearL1Request;
import com.rag.proto.cache.v1.ClearL1Response;
import com.rag.proto.cache.v1.SetCacheRequest;
import com.rag.proto.cache.v1.SetCacheResponse;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * gRPC server 实现：接收 Python → Java 的缓存写入与清空请求。
 * <p>
 * 写回链路（改造后）：
 * <ol>
 *   <li>Python Agent 生成 answer → 流结束后调 notify_java_set_cache → 本类 SetCache</li>
 *   <li>写 L1（Redis 精确匹配）</li>
 *   <li>Java 算 question embedding → 写 L2（pgvector 语义匹配）</li>
 * </ol>
 * <p>
 * L2 写入失败不影响 L1 已写入的结果和本次 gRPC 调用的成功返回。
 * <p>
 * 与现有 HTTP {@link com.rag.chat.controller.CacheController} 并行存在，
 * 灰度期间由 Python 端 USE_GRPC_CACHE_CALLBACK 环境变量决定走 gRPC 还是 HTTP。
 */
@Component
public class CacheServiceImpl extends CacheServiceGrpc.CacheServiceImplBase {

    private static final Logger logger = LoggerFactory.getLogger(CacheServiceImpl.class);

    @Autowired
    private CacheService cacheService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private BgeM3Embedder bgeM3Embedder;

    @Autowired
    private L2SemanticCache l2SemanticCache;

    @Override
    public void setCache(SetCacheRequest request, StreamObserver<SetCacheResponse> responseObserver) {
        String question = request.getQuestion();
        String answer = request.getAnswer();
        String agentType = request.getAgentType();
        String sources = request.getSources();
        String knowledgeBaseId = request.getKnowledgeBaseId();

        if (question == null || question.isEmpty()) {
            logger.warn("gRPC SetCache: question is empty");
            responseObserver.onNext(SetCacheResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("question is required")
                    .build());
            responseObserver.onCompleted();
            return;
        }
        if (answer == null || answer.isEmpty()) {
            logger.warn("gRPC SetCache: answer is empty for question: {}", question);
            responseObserver.onNext(SetCacheResponse.newBuilder()
                    .setSuccess(false)
                    .setMessage("answer is required")
                    .build());
            responseObserver.onCompleted();
            return;
        }

        // 复用 cacheService.setCachedAnswer —— 业务逻辑零修改
        // agentType 为空时给默认值 "chat"，与 CacheController.setCache 行为一致
        String effectiveAgentType = (agentType == null || agentType.isEmpty()) ? "chat" : agentType;
        // sources/knowledgeBaseId 为空时传 null，让 CacheService 内部判断
        String effectiveSources = (sources == null || sources.isEmpty()) ? null : sources;
        String effectiveKbId = (knowledgeBaseId == null || knowledgeBaseId.isEmpty()) ? null : knowledgeBaseId;

        // 1) 写 L1 (Redis) —— 现有逻辑
        cacheService.setCachedAnswer(question, answer, effectiveAgentType, effectiveSources, effectiveKbId);

        // 2) 写 L2 (pgvector) —— 新增：Java 端算 question embedding，与 L2 查询用同一份 ONNX
        //    L2 写入失败不影响 L1 写入和本次 gRPC 返回（l2SemanticCache.upsert 内部 catch + log）
        // BgeM3Embedder.embed() 现在走 gRPC，返回 float[] 或 null（gRPC 失败时降级）。
        // L1 (Redis) 已先写入；L2 写入失败只记日志，不影响 SetCache 返回值。
        if (bgeM3Embedder.isReady()) {
            float[] embedding = bgeM3Embedder.embed(question);
            if (embedding == null) {
                logger.warn("L2 upsert skipped: BgeM3Embedder returned null (gRPC call failed)");
            } else {
                l2SemanticCache.upsert(question, answer, effectiveAgentType,
                        effectiveSources, effectiveKbId, embedding);
            }
        } else {
            logger.warn("L2 upsert skipped: BgeM3Embedder not ready");
        }

        logger.info("gRPC SetCache - question: {}, agent_type={}, has_sources={}, kbId={}, answer length: {}",
                question, effectiveAgentType, effectiveSources != null, effectiveKbId, answer.length());

        responseObserver.onNext(SetCacheResponse.newBuilder()
                .setSuccess(true)
                .setMessage("Cache set successfully")
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void clearL1(ClearL1Request request, StreamObserver<ClearL1Response> responseObserver) {
        try {
            // 与 CacheController.clearL1Cache 行为一致：只删 cache:* 前缀，不误删 documents:processing
            Set<String> cacheKeys = redisTemplate.keys("cache:*");
            int deletedCount = 0;
            if (cacheKeys != null && !cacheKeys.isEmpty()) {
                deletedCount = cacheKeys.size();
                redisTemplate.delete(cacheKeys);
            }
            logger.info("gRPC ClearL1: deleted {} cache keys", deletedCount);
            responseObserver.onNext(ClearL1Response.newBuilder()
                    .setSuccess(true)
                    .setDeletedCount(deletedCount)
                    .setMessage("一级缓存（Redis）已清空，共删除 " + deletedCount + " 个缓存项")
                    .build());
        } catch (Exception e) {
            logger.error("gRPC ClearL1 failed: {}", e.getMessage(), e);
            responseObserver.onNext(ClearL1Response.newBuilder()
                    .setSuccess(false)
                    .setDeletedCount(0)
                    .setMessage("清空一级缓存失败: " + e.getMessage())
                    .build());
        } finally {
            responseObserver.onCompleted();
        }
    }
}

package com.rag.chat.cache;

import com.rag.chat.embedding.BgeM3Embedder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * 二级语义缓存（pgvector 向量匹配）。
 * <p>
 * 行为与原 Python 端 modules/cache/semantic_cache.py 一致：
 * <ul>
 *   <li>查询：算 question 的 1024 维向量，按 knowledge_base_id 过滤 + cosine 阈值，取最相似的 1 条</li>
 *   <li>写入：存 question 原文 + answer 原文 + 向量 + 24h TTL，knowledge_base_id 可空</li>
 * </ul>
 * <p>
 * 关键不变量：embedding 由 Java 端 BgeM3Embedder 算（与读 L2 时同一份代码），
 * 保证 L2 读和写用同一份 ONNX，命中时 cosine 不会因为 tokenizer/normalize 微小差异而 0.94 失败。
 */
@Component
public class L2SemanticCache {

    private static final Logger logger = LoggerFactory.getLogger(L2SemanticCache.class);

    private final JdbcTemplate jdbc;
    private final BgeM3Embedder embedder;
    private final double threshold;

    public L2SemanticCache(JdbcTemplate jdbc,
                           BgeM3Embedder embedder,
                           @Value("${cache.l2.threshold:0.95}") double threshold) {
        this.jdbc = jdbc;
        this.embedder = embedder;
        this.threshold = threshold;
        logger.info("L2SemanticCache initialized, threshold={}", threshold);
    }

    /**
     * 在 pgvector cache_entries 中找与 question 语义最相似的条目。
     * <p>
     * SQL 语义与 Python 端 find_similar_question 保持一致：
     * <ol>
     *   <li>kb_id 不为空：先匹配 kb_id 相等的，再匹配 IS NULL；按 similarity 降序</li>
     *   <li>kb_id 为空：只匹配 IS NULL</li>
     *   <li>过滤 expires_at > NOW() 和 similarity >= threshold</li>
     * </ol>
     *
     * @param question      用户问题
     * @param knowledgeBaseId 知识库 ID（可空）
     * @return 命中时返回 L2Entry；miss 返回 Optional.empty()
     */
    public Optional<L2Entry> findSimilar(String question, String knowledgeBaseId) {
        if (question == null || question.isBlank()) {
            return Optional.empty();
        }
        try {
            float[] embedding = embedder.embed(question);
            String vecStr = BgeM3Embedder.toPgVectorString(embedding);

            List<L2Entry> results;
            if (knowledgeBaseId != null && !knowledgeBaseId.isEmpty()) {
                results = jdbc.query(
                        """
                        SELECT question, answer, agent_type, sources,
                               1 - (embedding <=> CAST(? AS vector)) AS similarity
                        FROM cache_entries
                        WHERE expires_at > NOW()
                          AND (knowledge_base_id = CAST(? AS uuid) OR knowledge_base_id IS NULL)
                          AND 1 - (embedding <=> CAST(? AS vector)) >= ?
                        ORDER BY
                            CASE WHEN knowledge_base_id = CAST(? AS uuid) THEN 0 ELSE 1 END,
                            similarity DESC
                        LIMIT 1
                        """,
                        (rs, rowNum) -> new L2Entry(
                                rs.getString("question"),
                                rs.getString("answer"),
                                rs.getString("agent_type"),
                                rs.getString("sources"),
                                rs.getDouble("similarity")
                        ),
                        vecStr, knowledgeBaseId, vecStr, threshold, knowledgeBaseId
                );
            } else {
                results = jdbc.query(
                        """
                        SELECT question, answer, agent_type, sources,
                               1 - (embedding <=> CAST(? AS vector)) AS similarity
                        FROM cache_entries
                        WHERE expires_at > NOW()
                          AND knowledge_base_id IS NULL
                          AND 1 - (embedding <=> CAST(? AS vector)) >= ?
                        ORDER BY similarity DESC
                        LIMIT 1
                        """,
                        (rs, rowNum) -> new L2Entry(
                                rs.getString("question"),
                                rs.getString("answer"),
                                rs.getString("agent_type"),
                                rs.getString("sources"),
                                rs.getDouble("similarity")
                        ),
                        vecStr, vecStr, threshold
                );
            }

            if (!results.isEmpty()) {
                L2Entry hit = results.get(0);
                logger.info("L2 cache HIT! similarity={}, agent_type={}, has_sources={}, cached_q='{}...'",
                        String.format("%.4f", hit.similarity()),
                        hit.agentType(), hit.sources() != null && !hit.sources().isEmpty(),
                        hit.question().length() > 50 ? hit.question().substring(0, 50) : hit.question());
                return Optional.of(hit);
            }
            logger.debug("L2 cache MISS for question: '{}'", question.substring(0, Math.min(50, question.length())));
            return Optional.empty();
        } catch (Exception e) {
            logger.error("L2 findSimilar: query failed, skipping L2: {}", e.getMessage());
            return Optional.empty();
        }
    }

    /**
     * 写入一条缓存条目。embedding 已由 Java 端算好。
     * <p>
     * 与 Python 端 set_cached_answer 行为一致：24h TTL，knowledge_base_id 可空。
     * 异常仅 log 不抛错（写 L2 失败不影响主流程和 L1 写入）。
     */
    public void upsert(String question, String answer, String agentType,
                       String sourcesJson, String knowledgeBaseId, float[] embedding) {
        if (question == null || question.isBlank() || answer == null || answer.isBlank()) {
            logger.warn("L2 upsert skipped: empty question or answer");
            return;
        }
        try {
            String vecStr = BgeM3Embedder.toPgVectorString(embedding);
            String agent = (agentType == null || agentType.isBlank()) ? "chat" : agentType;

            int rows;
            if (knowledgeBaseId != null && !knowledgeBaseId.isEmpty()) {
                rows = jdbc.update(
                        """
                        INSERT INTO cache_entries
                            (question, answer, agent_type, sources, knowledge_base_id, embedding, expires_at)
                        VALUES (?, ?, ?, ?, CAST(? AS uuid), CAST(? AS vector), NOW() + INTERVAL '24 hours')
                        """,
                        question, answer, agent, sourcesJson, knowledgeBaseId, vecStr
                );
            } else {
                rows = jdbc.update(
                        """
                        INSERT INTO cache_entries
                            (question, answer, agent_type, sources, knowledge_base_id, embedding, expires_at)
                        VALUES (?, ?, ?, ?, NULL, CAST(? AS vector), NOW() + INTERVAL '24 hours')
                        """,
                        question, answer, agent, sourcesJson, vecStr
                );
            }
            logger.info("L2 cache SET: question='{}', agent_type={}, has_sources={}, kb_id={}, answer_len={}, rows={}",
                    question.substring(0, Math.min(50, question.length())),
                    agent,
                    sourcesJson != null && !sourcesJson.isEmpty(),
                    knowledgeBaseId == null ? "null" : knowledgeBaseId,
                    answer.length(),
                    rows);
        } catch (Exception e) {
            logger.error("L2 upsert failed (L1 already written): {}", e.getMessage());
        }
    }

    /**
     * L2 缓存条目：与 CacheService.CacheEntry 字段对齐（answer / agentType / sources），
     * 多带 question（供日志/调试用）和 similarity（命中分数）。
     */
    public record L2Entry(
            String question,
            String answer,
            String agentType,
            String sources,
            double similarity
    ) {}
}

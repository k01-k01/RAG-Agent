import axios from 'axios';

const api = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json',
  },
});

// 请求拦截器
api.interceptors.request.use(
  (config) => {
    return config;
  },
  (error) => {
    return Promise.reject(error);
  }
);

// 响应拦截器
api.interceptors.response.use(
  (response) => {
    return response.data;
  },
  (error) => {
    console.error('API Error:', error);
    return Promise.reject(error);
  }
);

// ==================== 知识库 API ====================

export interface KnowledgeBase {
  id: string;
  name: string;
  createdAt: string;
}

export function listKnowledgeBases(): Promise<KnowledgeBase[]> {
  return api.get('/knowledge-bases') as Promise<KnowledgeBase[]>;
}

export function createKnowledgeBase(name: string): Promise<KnowledgeBase> {
  return api.post('/knowledge-bases', { name }) as Promise<KnowledgeBase>;
}

export function deleteKnowledgeBase(id: string): Promise<{ message: string }> {
  return api.delete(`/knowledge-bases/${id}`) as Promise<{ message: string }>;
}

export function updateKnowledgeBase(id: string, name: string): Promise<KnowledgeBase> {
  return api.put(`/knowledge-bases/${id}`, { name }) as Promise<KnowledgeBase>;
}

// ==================== 文档 API ====================

export interface DocumentItem {
  id: string;
  knowledgeBaseId: string;
  name: string;
  filePath: string;
  fileType: string;
  fileSize: number;
  status: string;
  summary?: string;
  tocStatus?: string;
  createdAt: string;
}


export function listDocuments(kbId: string): Promise<DocumentItem[]> {
  return api.get(`/knowledge-bases/${kbId}/documents`) as Promise<DocumentItem[]>;
}

export function uploadDocument(kbId: string, file: File): Promise<DocumentItem> {
  const formData = new FormData();
  formData.append('file', file);
  return api.post(`/knowledge-bases/${kbId}/documents`, formData, {
    headers: {
      'Content-Type': 'multipart/form-data',
    },
  }) as Promise<DocumentItem>;
}

export function deleteDocument(kbId: string, docId: string): Promise<{ message: string }> {
  return api.delete(`/knowledge-bases/${kbId}/documents/${docId}`) as Promise<{ message: string }>;
}

// ==================== 聊天 API ====================

export interface ChatMessage {
  id: string;
  role: 'user' | 'assistant';
  content: string;
  agentType?: 'rag' | 'chat';
  sources?: { title: string; content: string }[];
  timestamp: number;
}

export interface SSEChatEvent {
  type: 'text' | 'agent' | 'conversation_id' | 'sources' | 'done' | 'error' | 'thinking' | 'observation' | 'tool_call' | 'evaluation';
  content?: string;
  conversationId?: string;
  args?: Record<string, any>;  // tool_call 事件的参数
}




/**
 * 发送聊天消息并通过 SSE 接收流式响应
 * @param message 用户消息
 * @param onEvent 事件回调
 * @param knowledgeBaseId 知识库ID（可选）
 * @param conversationId 对话ID（可选）
 * @returns AbortController 用于取消请求
 */
export function sendChatMessage(
  message: string,
  onEvent: (event: SSEChatEvent) => void,
  knowledgeBaseId?: string,
  conversationId?: string
): AbortController {
  const controller = new AbortController();

  // 使用 POST 请求，将参数放在请求体中，避免 URL 编码问题
  const body: Record<string, string> = { message };
  if (knowledgeBaseId) {
    body.knowledge_base_id = knowledgeBaseId;
  }
  if (conversationId) {
    body.conversation_id = conversationId;
  }

  const url = `/api/chat/stream`;
  console.log('[SSE] Starting POST fetch to:', url, 'body:', body);

  fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Accept': 'text/plain, */*',
      'Cache-Control': 'no-cache',
    },
    body: JSON.stringify(body),
    signal: controller.signal,
  })

    .then(async (response) => {
      console.log('[SSE] Response received, status:', response.status, 'ok:', response.ok);

      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`);
      }

      const reader = response.body?.getReader();
      console.log('[SSE] Reader:', reader ? 'available' : 'null');
      if (!reader) {
        throw new Error('No reader available');
      }

      const decoder = new TextDecoder();
      // buffer 用于存储跨 chunk 边界的部分行
      let buffer = '';
      let chunkCount = 0;

      while (true) {
        const { done, value } = await reader.read();
        if (done) {
          console.log('[SSE] Stream done, total chunks:', chunkCount);
          break;
        }

        chunkCount++;
        const text = decoder.decode(value, { stream: true });
        console.log(`[SSE] Chunk #${chunkCount}, length: ${text.length}`);
        buffer += text;

        // 按行分块解析：每个 \n\n 之前的所有行都属于同一个 SSE 事件，
        // 每完成一个事件立刻派发，保证 token 级别的流式渲染。
        let dispatchIndex = 0;
        let lineStart = 0;
        let pendingEvent: string | null = null;
        const dataLines: string[] = [];
        let sawAnyLine = false;

        for (let i = 0; i < buffer.length; i++) {
          if (buffer[i] !== '\n') continue;
          const isBareLf = i > 0 && buffer[i - 1] === '\r';
          const lineEnd = isBareLf ? i - 1 : i;
          const line = buffer.slice(lineStart, lineEnd);
          sawAnyLine = true;

          if (line === '') {
            // 空行 = 当前事件结束，立即派发
            if (pendingEvent !== null || dataLines.length > 0) {
              const data = dataLines.join('\n');
              if (data.length > 0) {
                try {
                  const parsed = JSON.parse(data);
                  console.log(
                    '[SSE] Event:',
                    parsed.type,
                    parsed.content?.slice(0, 50) || ''
                  );
                  onEvent(parsed as SSEChatEvent);
                } catch (e) {
                  console.warn('[SSE] Failed to parse data JSON:', data.slice(0, 200));
                }
              }
              pendingEvent = null;
              dataLines.length = 0;
            }
            dispatchIndex = i + 1;
          } else if (line.startsWith('event:')) {
            pendingEvent = line.slice(6).trim();
          } else if (line.startsWith('data:')) {
            dataLines.push(line.slice(5).trimStart());
          }
          // 注释行（: 前缀）忽略

          lineStart = i + 1;
        }

        if (dispatchIndex > 0) {
          buffer = buffer.slice(dispatchIndex);
        }
        if (!sawAnyLine && buffer.length > 50000) {
          console.warn('[SSE] Buffer too large without line break, resetting. Buffer size:', buffer.length);
          buffer = '';
          pendingEvent = null;
          dataLines.length = 0;
        }

      }
    })
    .catch((err) => {
      if (err.name === 'AbortError') {
        console.log('[SSE] Request aborted');
        return; // 用户取消
      }
      console.error('[SSE] Connection error:', err);
      onEvent({ type: 'error', content: '连接失败，请检查网络后重试。' });
    });

  return controller;
}

// ==================== 对话管理 API ====================

export interface Conversation {
  id: string;
  title: string;
  created_at: string;
  updated_at: string;
  message_count: number;
}

export interface ConversationDetail {
  id: string;
  title: string;
  created_at: string;
  updated_at: string;
  messages: ChatMessage[];
}

export interface ConversationListResponse {
  conversations: Conversation[];
}

/**
 * 获取所有对话列表
 */
export function listConversations(): Promise<ConversationListResponse> {
  return api.get('/conversations') as Promise<ConversationListResponse>;
}

/**
 * 获取单个对话及其所有消息
 */
export function getConversation(id: string): Promise<ConversationDetail> {
  return api.get(`/conversations/${id}`) as Promise<ConversationDetail>;
}

/**
 * 删除对话
 */
export function deleteConversation(id: string): Promise<{ success: boolean; message: string }> {
  return api.delete(`/conversations/${id}`) as Promise<{ success: boolean; message: string }>;
}

/**
 * 更新对话标题
 */
export function updateConversationTitle(id: string, title: string): Promise<{ success: boolean; message: string }> {
  return api.put(`/conversations/${id}/title`, { title }) as Promise<{ success: boolean; message: string }>;
}

// ==================== 缓存管理 API ====================

/**
 * 清除所有缓存（一级 Redis + 二级 pgvector）
 * 调用 Python 后端的 /api/cache/l2/clear 接口，
 * Python 端会自动联动清空 Java 端的一级缓存（Redis）。
 */
export function clearAllCache(): Promise<{ success: boolean; message: string }> {
  return api.post('/cache/l2/clear') as Promise<{ success: boolean; message: string }>;
}

// ==================== LLM 配置 API ====================

export interface LLMConfig {
  provider: string;
  model: string;
}

export interface LLMProviderUpdateResponse {
  success: boolean;
  provider: string;
  model: string;
  message: string;
}

/**
 * 获取当前 LLM 配置
 */
export function getCurrentLLMConfig(): Promise<LLMConfig> {
  return api.get('/llm/config') as Promise<LLMConfig>;
}

/**
 * 更新 DeepSeek LLM 配置
 * @param config 要更新的配置项
 */
export function updateLLMConfig(
  config: { api_key?: string; api_base?: string; model?: string }
): Promise<LLMProviderUpdateResponse> {
  return api.put('/llm/config', config) as Promise<LLMProviderUpdateResponse>;
}

export default api;

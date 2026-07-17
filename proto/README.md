# RAG Proto

服务间 gRPC 契约的 source of truth，Java chat-service ↔ Python FastAPI 通信使用。

## 目录结构

```
proto/
├── common/v1/common.proto           # Source, Error 等公共消息
├── chat/v1/chat.proto               # 流式聊天（server streaming）
├── cache/v1/cache.proto             # 一级缓存（写入/清空）
└── conversation/v1/conversation.proto  # 对话消息保存
```

## 命名约定

| 层 | 命名 | 例子 |
|----|------|------|
| .proto | snake_case | `knowledge_base_id` |
| Java 生成代码 | camelCase | `getKnowledgeBaseId()` |
| Python 生成代码 | snake_case | `request.knowledge_base_id` |
| 现有 JSON / 前端 | snake_case | `knowledge_base_id` |

proto 字段名 = Python 字段名 = 现有 JSON 字段名。两端不维护 proto 之外的映射表。

## 生成代码

### Java（chat-service）

Maven 编译期由 `protobuf-maven-plugin` 自动扫描 `proto/**/*.proto`，输出到 `target/generated-sources/{protobuf,protobuf-grpc}/`，由 `protoSourceRoot=${project.basedir}/../../proto` 配置。

```bash
cd java/chat-service
mvn clean install   # 自动生成 stub
```

### Python

```bash
cd python
python scripts/generate_proto.py
```

输出到 `python/generated/`，**已 gitignored**。

## 修改约定

- proto 文件是 source of truth，**只手动改**。
- 任何语言都不要手改 `generated/` 下的代码。
- proto 字段变更必须同步刷新两端的生成代码。

## 端口分配

| 服务 | gRPC 端口 | HTTP 端口 |
|------|----------|----------|
| chat-service | 50052 | 8082 |
| Python FastAPI | 50051 | 8000 |

## 切换协议

`application.yml` 的 `chat.client.protocol: http|grpc` 控制 chat-service 内部走 HTTP WebClient 还是 gRPC client。HTTP 旧路径保留以便快速回滚。

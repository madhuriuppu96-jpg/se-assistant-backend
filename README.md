# SE Assistant Backend

An AI-powered Software Engineering Assistant backend built with Spring Boot (WebFlux), PostgreSQL (pgvector), and Claude (via AWS Bedrock).

**Full project architecture:** [SE Assistant — Project Architecture](https://docs.google.com/document/d/10_uX209MxOdS-cHkVwnTrvAS3yJ-Y6NLumXs-Hmb8Z8/edit?tab=t.0)

## Architecture

```
React Frontend (:5173) → Spring Boot (:8080) → Claude (Bedrock)
                                             ↔ MCP Server (:8081) → GitHub API
                                             ↔ PostgreSQL (pgvector)
                                             ↔ Local ONNX Embedding Model
```

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Framework | Spring Boot 3.5 (WebFlux) | Reactive HTTP server on Netty |
| Language | Java 21 | |
| Database | PostgreSQL 16 + pgvector | Structured data + vector embeddings |
| LLM | Claude Sonnet via AWS Bedrock | Chat responses, code review |
| Embeddings | all-MiniLM-L6-v2 (ONNX, local) | Convert text to 384-dim vectors |
| Tools | MCP Server (Node.js) | GitHub PR fetching for Claude |
| Migrations | Flyway | Version-controlled schema changes |

## Features

### Three AI Agents

1. **PR Assistant** — Code reviews, PR descriptions, refactoring, bug debugging. Has tool access (GitHub PRs via MCP).
2. **Spike Detector** — Analyzes PRDs for risky/unclear areas needing investigation.
3. **Ask Anything** — Q&A grounded in uploaded Knowledge Base documents (RAG).

### RAG Pipeline (Knowledge Base)

```
Upload file → Extract text (PDFBox for PDFs) → Chunk (1000 chars, 200 overlap)
→ Embed locally (ONNX) → Store in pgvector → Ready for retrieval
```

At query time:
```
User question → Embed query → Cosine similarity search (top 5 chunks)
→ Inject into Claude's system prompt → Claude answers grounded in documents
```

### Streaming Responses

- Server-Sent Events (SSE) for real-time token-by-token streaming
- Bedrock event stream binary format parsed into text deltas
- Non-blocking reactive pipeline (WebFlux + Reactor)

### Tool Use (MCP Integration)

- PR Assistant can call external tools via Model Context Protocol
- Tool definitions fetched from MCP server at startup
- Multi-turn tool loop: Claude requests tool → backend calls MCP → feeds result back → up to 5 iterations

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/chat/{agentId}/session` | Create new chat session |
| POST | `/api/chat/{agentId}` | Send message, receive SSE stream |
| POST | `/api/knowledge/upload` | Upload file (multipart) |
| GET | `/api/knowledge/documents` | List uploaded documents |
| DELETE | `/api/knowledge/documents/{id}` | Delete document and its chunks |

## Project Structure

```
src/main/java/com/seassistant/se_assistant_backend/
├── chat/
│   ├── ChatController.java        # REST endpoints for chat
│   ├── ChatService.java           # Orchestrates Claude calls, RAG retrieval, tool loop
│   ├── ChatRequest.java           # Request DTO
│   └── ChatMessage.java           # Message model
├── knowledge/
│   ├── KnowledgeController.java   # REST endpoints for file upload/list/delete
│   ├── KnowledgeService.java      # Upload, PDF extraction, delegates to EmbeddingProcessor
│   ├── EmbeddingProcessor.java    # Async chunking + embedding in background
│   ├── Document.java              # JPA entity
│   ├── DocumentRepository.java
│   ├── Chunk.java                 # JPA entity (with vector column)
│   └── ChunkRepository.java       # Native SQL for vector insert + similarity search
├── embedding/
│   └── EmbeddingService.java      # Local ONNX model: tokenize → forward pass → mean pool → normalize
├── session/
│   ├── ChatSession.java           # JPA entity (JSONB messages)
│   └── SessionRepository.java
├── mcp/
│   └── McpClient.java             # Fetches tool defs, calls tools on MCP server
├── config/
│   ├── AnthropicConfig.java       # WebClient bean for Bedrock
│   ├── BedrockStreamParser.java   # Parses AWS event stream binary format
│   └── CorsConfig.java            # CORS for frontend origins
└── SeAssistantBackendApplication.java
```

## Database Schema (Flyway Migrations)

- `V1` — `documents` table (file metadata)
- `V2` — `chunks` table with pgvector extension, IVFFLAT index
- `V3` — `sessions` table (JSONB messages)
- `V4` — Update embedding dimension from 1024 to 384 (for local model)
- `V5` — Replace IVFFLAT with HNSW index (works with small datasets)

## Running Locally

### Prerequisites

- Java 21
- PostgreSQL 16 with pgvector extension
- Node.js (for MCP server)

### Setup

```bash
# Create database
createdb se_assistant
psql -d se_assistant -c "CREATE EXTENSION IF NOT EXISTS vector;"

# Set environment variables
export ANTHROPIC_AUTH_TOKEN=your-bedrock-auth-token
export ANTHROPIC_BEDROCK_BASE_URL=your-bedrock-gateway-url

# Run (first startup downloads ~90MB ONNX model from HuggingFace)
./mvnw spring-boot:run
```

### With more heap (needed if processing large PDFs):
```bash
./mvnw spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx512m"
```

## Design Decisions: Pros and Cons

### Why WebFlux (Reactive) over Spring MVC (Servlet)?

**Pros:**
- Handles thousands of concurrent SSE streams on few threads (Netty event loop)
- Non-blocking I/O — threads never sit idle waiting for Bedrock/DB responses
- Natural fit for streaming use case (Flux<String> maps directly to SSE)

**Cons:**
- Harder to debug — stack traces show reactor internals, not your code
- Blocking operations (ONNX embedding, DB writes) must be explicitly offloaded to `Schedulers.boundedElastic()`
- Servlet-based APIs (MultipartFile) don't work — must use reactive equivalents (FilePart)
- Mental model shift: you're building a pipeline of transformations, not a sequence of steps

### Why pgvector over a Dedicated Vector Database (Pinecone, Weaviate)?

**Pros:**
- Single database for everything (sessions, documents, vectors) — no infrastructure sprawl
- Familiar PostgreSQL — same queries, same tooling, same backups
- Free, self-hosted, no API keys needed
- HNSW index provides good performance for our scale (hundreds to thousands of chunks)

**Cons:**
- Single-machine — can't horizontally scale vector search across nodes
- Less optimized than purpose-built vector DBs for billion-scale datasets
- Hibernate doesn't understand the `vector` type natively — requires native SQL for inserts

### Why Local ONNX Embeddings over an API (Titan, Voyage)?

**Pros:**
- No network latency — embedding takes ~10ms locally vs ~200ms via API
- Free — no per-token costs
- Private — text never leaves the machine
- Works offline, no API key dependencies

**Cons:**
- Uses JVM memory (~100MB for model weights + inference buffers)
- Lower quality than larger models (384 dims vs 1024 dims)
- CPU-only — slower for large batch processing vs GPU-backed APIs
- Must manage model file downloads

### Why Manual RAG Pipeline over LangChain/Spring AI?

**Pros:**
- Full understanding and control of every step
- Minimal dependencies — no framework lock-in
- Simple pipeline doesn't benefit from framework abstraction
- Easier to debug when issues arise (we know exactly what each line does)

**Cons:**
- More code to write and maintain
- More bugs to hit (we encountered 7 during implementation)
- Harder to swap components (changing embedding model requires code changes)
- No built-in features like re-ranking, hybrid search, conversation memory management

### Why MCP (Model Context Protocol) over Embedding Tools Directly?

**Pros:**
- Decoupled — add/remove tools without touching the backend
- Each tool server can use whatever language/stack fits
- Standardized protocol — works with any MCP-compatible client
- Security boundary — Claude never gets direct API keys

**Cons:**
- Extra process to run and monitor
- Network hop adds latency to tool calls
- One more thing that can fail (MCP server down = tools unavailable)

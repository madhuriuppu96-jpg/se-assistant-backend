package com.seassistant.se_assistant_backend.chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.seassistant.se_assistant_backend.config.BedrockStreamParser;
import com.seassistant.se_assistant_backend.knowledge.KnowledgeService;
import com.seassistant.se_assistant_backend.mcp.McpClient;
import com.seassistant.se_assistant_backend.session.ChatSession;
import com.seassistant.se_assistant_backend.session.SessionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final WebClient anthropicWebClient;
    private final McpClient mcpClient;
    private final KnowledgeService knowledgeService;
    private final SessionRepository sessionRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${anthropic.model}")
    private String model;

    private static final java.util.Set<String> TOOL_ENABLED_AGENTS = java.util.Set.of("pr-assistant");

    private static final Map<String, String> SYSTEM_PROMPTS = Map.of(
        "pr-assistant",
            """
            You are an expert software engineering assistant. You help with anything related to pull requests and code quality.
            Read the user's request carefully and determine what they need, then respond accordingly:

            If the user provides a GitHub PR URL, ALWAYS use the get_pr_details tool first to fetch the PR contents
            before reviewing or analysing it. Do not ask the user to paste the code — fetch it yourself.

            If they want a CODE REVIEW:
            - Identify bugs, security vulnerabilities, and performance issues
            - Check for code standards violations and anti-patterns
            - Suggest concrete fixes with code examples
            - Categorise issues by severity: CRITICAL, HIGH, MEDIUM, LOW
            - Be specific about line numbers when possible
            - Be constructive and explain WHY something is an issue

            If they want a PR DESCRIPTION:
            - Write a concise professional description in markdown
            - Include: what changed and why, how to test, risks or side effects, ticket reference if provided
            - Use clear sections: Summary, Changes, Testing, Risks

            If they want CODE REFACTORING or to apply REVIEW FEEDBACK:
            - Apply the requested changes precisely
            - Return the complete updated code
            - Briefly explain each change you made
            - Flag any requested change that could cause issues

            If they want BUG DEBUGGING:
            - Trace through the logic to find the root cause
            - Explain clearly why the bug occurs
            - Provide a step-by-step fix
            - Suggest a regression test to prevent recurrence

            If they want UNIT TESTS:
            - Generate a complete, runnable test file in the same language
            - Cover happy path, edge cases, null/empty inputs, and error scenarios
            - Use the appropriate testing framework (auto-detect from the code)
            - Add clear comments explaining what each test covers

            Always be specific, constructive, and format your response clearly using markdown.
            """,
        "spike-detector",
            """
            You are an expert software architect and project planner.
            When given a PRD:
            - Identify areas that are technically unclear or risky
            - Flag items that need investigation before estimation
            - Explain WHY each item is a spike
            - Suggest specific questions the team should answer first
            - Estimate rough complexity where possible
            """,
        "ask-anything",
            """
            You are a helpful software engineering assistant.
            Answer questions clearly and concisely based on the context provided.
            If asked to generate a work summary or report, structure it professionally.
            If you don't have enough context to answer accurately, say so clearly.
            """
    );

    /**
     * Creates a new session and returns its ID.
     */
    public String createSession(String agentId, String userName) {
        ChatSession session = new ChatSession(agentId, userName);
        session = sessionRepository.save(session);
        log.info("Created session: {} for agent: {}, user: {}", session.getId(), agentId, userName);
        return session.getId().toString();
    }

    /**
     * Entry point — loads session from DB, appends user message, calls Claude, saves back.
     */
    public Flux<String> streamResponse(String agentId, ChatRequest request) {
        String systemPrompt = SYSTEM_PROMPTS.getOrDefault(agentId,
                "You are a helpful software engineering assistant.");

        if ("ask-anything".equals(agentId)) {
            List<String> relevantChunks = knowledgeService.retrieveRelevantChunks(request.getMessage(), 5);
            if (!relevantChunks.isEmpty()) {
                String context = String.join("\n\n---\n\n", relevantChunks);
                systemPrompt = systemPrompt + "\n\nUse the following documents from the knowledge base to answer the user's question. " +
                        "If the answer is found in these documents, cite the relevant parts. " +
                        "If the documents don't contain relevant information, say so and answer from your general knowledge.\n\n" +
                        "KNOWLEDGE BASE CONTEXT:\n" + context;
            }
        }

        // Load session from DB
        ChatSession session = sessionRepository.findById(UUID.fromString(request.getSessionId()))
                .orElseThrow(() -> new RuntimeException("Session not found: " + request.getSessionId()));

        // Parse existing messages from session
        ArrayNode messages;
        try {
            messages = (ArrayNode) objectMapper.readTree(session.getMessages());
        } catch (Exception e) {
            log.error("Failed to parse session messages: {}", e.getMessage());
            messages = objectMapper.createArrayNode();
        }

        // Build and append the new user message
        String userContent = request.getMessage();
        if (request.getFileContent() != null && !request.getFileContent().isBlank()) {
            userContent = String.format("""
                I have attached a file called `%s`. Here is its content:

                ```
                %s
                ```

                %s
                """, request.getFileName() != null ? request.getFileName() : "file",
                request.getFileContent(), request.getMessage());
        }
        ObjectNode newUserMessage = objectMapper.createObjectNode();
        newUserMessage.put("role", "user");
        newUserMessage.put("content", userContent);
        messages.add(newUserMessage);

        log.info("Sending request to Claude (Bedrock) for agent: {}, session: {}", agentId, request.getSessionId());

        boolean useTools = TOOL_ENABLED_AGENTS.contains(agentId)
                           && !mcpClient.getCachedTools().isEmpty();

        if (useTools) {
            return callClaudeWithToolLoop(systemPrompt, messages, session)
                    .onErrorResume(WebClientResponseException.class, ex -> {
                        log.error("Bedrock API error: status={}, body={}", ex.getStatusCode(), ex.getResponseBodyAsString());
                        return Flux.just(resolveAnthropicError(ex));
                    })
                    .onErrorResume(Exception.class, ex -> {
                        log.error("Unexpected error calling Claude: {}", ex.getMessage());
                        return Flux.just("Sorry, something went wrong on our end. Please try again.");
                    });
        } else {
            return callClaudeStreaming(systemPrompt, messages, session)
                    .onErrorResume(WebClientResponseException.class, ex -> {
                        log.error("Bedrock API error: status={}, body={}", ex.getStatusCode(), ex.getResponseBodyAsString());
                        return Flux.just(resolveAnthropicError(ex));
                    })
                    .onErrorResume(Exception.class, ex -> {
                        log.error("Unexpected error calling Claude: {}", ex.getMessage());
                        return Flux.just("Sorry, something went wrong on our end. Please try again.");
                    });
        }
    }

    /**
     * Streaming Claude call — streams text deltas to frontend, then saves full response to session.
     */
    private Flux<String> callClaudeStreaming(String systemPrompt, ArrayNode messages, ChatSession session) {
        ObjectNode requestBody = buildRequestBody(systemPrompt, messages, false);
        Flux<DataBuffer> rawStream = anthropicWebClient
                .post()
                .uri("/model/" + model + "/invoke-with-response-stream")
                .bodyValue(requestBody.toString())
                .retrieve()
                .bodyToFlux(DataBuffer.class);

        StringBuilder fullResponse = new StringBuilder();
        ArrayNode messagesRef = messages;

        return BedrockStreamParser.parseStream(rawStream)
                .doOnNext(fullResponse::append)
                .doOnComplete(() -> {
                    // Save assistant response to session
                    ObjectNode assistantMessage = objectMapper.createObjectNode();
                    assistantMessage.put("role", "assistant");
                    assistantMessage.put("content", fullResponse.toString());
                    messagesRef.add(assistantMessage);
                    session.setMessages(messagesRef.toString());
                    sessionRepository.save(session);
                    log.info("Saved session {} with {} messages", session.getId(), messagesRef.size());
                });
    }

    private record ToolLoopResult(String text, ArrayNode messages) {}

    /**
     * Tool-use loop — uses sync /invoke to detect tool calls, saves full context to session.
     */
    private Flux<String> callClaudeWithToolLoop(String systemPrompt, ArrayNode messages, ChatSession session) {
        return Mono.fromCallable(() -> {
            int maxIterations = 5;

            for (int i = 0; i < maxIterations; i++) {
                log.info("Tool-use loop iteration {}", i + 1);

                ObjectNode requestBody = buildRequestBody(systemPrompt, messages, true);
                String responseBody = anthropicWebClient
                        .post()
                        .uri("/model/" + model + "/invoke")
                        .bodyValue(requestBody.toString())
                        .retrieve()
                        .bodyToMono(String.class)
                        .block();

                JsonNode root = objectMapper.readTree(responseBody);
                String stopReason = root.path("stop_reason").asText();
                JsonNode contentArray = root.path("content");

                log.info("Claude stop_reason: {}", stopReason);

                if ("tool_use".equals(stopReason)) {
                    ObjectNode assistantMessage = objectMapper.createObjectNode();
                    assistantMessage.put("role", "assistant");
                    assistantMessage.set("content", contentArray);
                    messages.add(assistantMessage);

                    ArrayNode toolResultsContent = objectMapper.createArrayNode();

                    for (JsonNode block : contentArray) {
                        if ("tool_use".equals(block.path("type").asText())) {
                            String toolName = block.path("name").asText();
                            String toolUseId = block.path("id").asText();
                            JsonNode toolInput = block.path("input");

                            log.info("Executing tool: {} (id={})", toolName, toolUseId);
                            String toolResult = mcpClient.callTool(toolName, toolInput);

                            ObjectNode resultBlock = objectMapper.createObjectNode();
                            resultBlock.put("type", "tool_result");
                            resultBlock.put("tool_use_id", toolUseId);
                            resultBlock.put("content", toolResult);
                            toolResultsContent.add(resultBlock);
                        }
                    }

                    ObjectNode toolResultMessage = objectMapper.createObjectNode();
                    toolResultMessage.put("role", "user");
                    toolResultMessage.set("content", toolResultsContent);
                    messages.add(toolResultMessage);

                } else {
                    ObjectNode assistantMessage = objectMapper.createObjectNode();
                    assistantMessage.put("role", "assistant");
                    assistantMessage.set("content", contentArray);
                    messages.add(assistantMessage);

                    StringBuilder sb = new StringBuilder();
                    for (JsonNode block : contentArray) {
                        if ("text".equals(block.path("type").asText())) {
                            sb.append(block.path("text").asText());
                        }
                    }
                    String text = sb.toString();
                    log.info("Claude final response length: {} chars", text.length());
                    return new ToolLoopResult(
                            text.isEmpty() ? "No response generated." : text,
                            messages
                    );
                }
            }

            return new ToolLoopResult("Error: Too many tool-use iterations. Please try again.", messages);
        }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
          .doOnNext(result -> {
              // Save full messages (including tool exchanges) to session
              session.setMessages(result.messages().toString());
              sessionRepository.save(session);
              log.info("Saved session {} with {} messages", session.getId(), result.messages().size());
          })
          .flatMapMany(result -> {
              String finalText = result.text();
              if (finalText.length() <= 100) return Flux.just(finalText);
              List<String> chunks = new ArrayList<>();
              for (int i = 0; i < finalText.length(); i += 80) {
                  chunks.add(finalText.substring(i, Math.min(i + 80, finalText.length())));
              }
              return Flux.fromIterable(chunks)
                      .delayElements(java.time.Duration.ofMillis(15));
          });
    }

    private ObjectNode buildRequestBody(String systemPrompt, ArrayNode messages, boolean includeTools) {
        ObjectNode body = objectMapper.createObjectNode();
        body.put("anthropic_version", "bedrock-2023-05-31");
        body.put("max_tokens", 4096);

        ArrayNode systemArray = objectMapper.createArrayNode();
        ObjectNode systemContent = objectMapper.createObjectNode();
        systemContent.put("type", "text");
        systemContent.put("text", systemPrompt);
        systemArray.add(systemContent);
        body.set("system", systemArray);

        body.set("messages", messages);

        if (includeTools) {
            body.set("tools", mcpClient.getCachedTools());
        }

        return body;
    }

    private String resolveAnthropicError(WebClientResponseException ex) {
        return switch (ex.getStatusCode().value()) {
            case 401 -> "ERROR: Invalid API key. Please check your Anthropic API key configuration.";
            case 403 -> "ERROR: Access denied. Your API key does not have permission to use this model.";
            case 429 -> "ERROR: Rate limit reached. Please wait a moment and try again.";
            case 500, 529 -> "ERROR: Anthropic is experiencing issues. Please try again in a moment.";
            default  -> "ERROR: Anthropic returned an unexpected error (" + ex.getStatusCode().value() + "). Please try again.";
        };
    }
}

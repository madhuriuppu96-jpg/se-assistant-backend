package com.seassistant.se_assistant_backend.chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.seassistant.se_assistant_backend.mcp.McpClient;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final WebClient anthropicWebClient;
    private final McpClient mcpClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${anthropic.model}")
    private String model;

    // Agents that have access to MCP tools
    private static final java.util.Set<String> TOOL_ENABLED_AGENTS = java.util.Set.of("pr-assistant");

    // System prompts for each agent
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
     * Entry point — routes to tool-use loop for pr-assistant, simple call for others.
     */
    public Flux<String> streamResponse(String agentId, ChatRequest request) {
        String systemPrompt = SYSTEM_PROMPTS.getOrDefault(agentId,
                "You are a helpful software engineering assistant.");

        ArrayNode messages = buildMessages(
                request.getConversationHistory(),
                request.getMessage(),
                request.getFileContent(),
                request.getFileName()
        );

        log.info("Sending request to Claude (Bedrock) for agent: {}", agentId);

        boolean useTools = TOOL_ENABLED_AGENTS.contains(agentId)
                           && !mcpClient.getCachedTools().isEmpty();

        if (useTools) {
            return callClaudeWithToolLoop(systemPrompt, messages)
                    .onErrorResume(WebClientResponseException.class, ex -> {
                        log.error("Bedrock API error: status={}, body={}", ex.getStatusCode(), ex.getResponseBodyAsString());
                        return Flux.just(resolveAnthropicError(ex));
                    })
                    .onErrorResume(Exception.class, ex -> {
                        log.error("Unexpected error calling Claude: {}", ex.getMessage());
                        return Flux.just("Sorry, something went wrong on our end. Please try again.");
                    });
        } else {
            return callClaude(buildRequestBody(systemPrompt, messages, false))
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
     * Tool-use loop for agents that have MCP tools available.
     *
     * Flow:
     *   1. Call Claude with tools array
     *   2. If stop_reason == "tool_use" → execute each tool via MCP → append results to messages
     *   3. Call Claude again with the tool results
     *   4. Repeat until stop_reason == "end_turn" (Claude gives a final text response)
     *
     * We cap at 5 iterations to avoid infinite loops.
     */
    private Flux<String> callClaudeWithToolLoop(String systemPrompt, ArrayNode messages) {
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
                    // Claude wants to use a tool
                    // 1. Append Claude's response (with tool_use blocks) to messages as "assistant"
                    ObjectNode assistantMessage = objectMapper.createObjectNode();
                    assistantMessage.put("role", "assistant");
                    assistantMessage.set("content", contentArray);
                    messages.add(assistantMessage);

                    // 2. Execute each tool_use block and collect results
                    ArrayNode toolResultsContent = objectMapper.createArrayNode();

                    for (JsonNode block : contentArray) {
                        if ("tool_use".equals(block.path("type").asText())) {
                            String toolName = block.path("name").asText();
                            String toolUseId = block.path("id").asText();
                            JsonNode toolInput = block.path("input");

                            log.info("Executing tool: {} (id={})", toolName, toolUseId);
                            String toolResult = mcpClient.callTool(toolName, toolInput);

                            // Build tool_result block
                            ObjectNode resultBlock = objectMapper.createObjectNode();
                            resultBlock.put("type", "tool_result");
                            resultBlock.put("tool_use_id", toolUseId);
                            resultBlock.put("content", toolResult);
                            toolResultsContent.add(resultBlock);
                        }
                    }

                    // 3. Append tool results as a "user" message (Anthropic's required format)
                    ObjectNode toolResultMessage = objectMapper.createObjectNode();
                    toolResultMessage.put("role", "user");
                    toolResultMessage.set("content", toolResultsContent);
                    messages.add(toolResultMessage);

                    // Loop again — Claude will now read the tool results and give a final answer

                } else {
                    // stop_reason == "end_turn" — Claude gave a final text response
                    StringBuilder sb = new StringBuilder();
                    for (JsonNode block : contentArray) {
                        if ("text".equals(block.path("type").asText())) {
                            sb.append(block.path("text").asText());
                        }
                    }
                    String text = sb.toString();
                    log.info("Claude final response length: {} chars", text.length());
                    return text.isEmpty() ? "No response generated." : text;
                }
            }

            return "Error: Too many tool-use iterations. Please try again.";
        }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
          .flatMapMany(Flux::just);
    }

    /**
     * Simple single-shot Claude call (no tool loop).
     */
    private Flux<String> callClaude(ObjectNode requestBody) {
        return anthropicWebClient
                .post()
                .uri("/model/" + model + "/invoke")
                .bodyValue(requestBody.toString())
                .retrieve()
                .bodyToMono(String.class)
                .flatMapMany(body -> {
                    try {
                        JsonNode root = objectMapper.readTree(body);
                        JsonNode contentArray = root.path("content");
                        StringBuilder sb = new StringBuilder();
                        for (JsonNode block : contentArray) {
                            if ("text".equals(block.path("type").asText())) {
                                sb.append(block.path("text").asText());
                            }
                        }
                        String text = sb.toString();
                        if (!text.isEmpty()) return Flux.just(text);
                    } catch (Exception e) {
                        log.error("Failed to parse Bedrock response: {}", e.getMessage());
                    }
                    return Flux.empty();
                });
    }

    /**
     * Builds the messages array.
     * - Applies cache_control to the last 3 history messages
     * - If a file is attached, prepends its content to the user's message
     */
    private ArrayNode buildMessages(List<ChatMessage> history,
                                    String newMessage,
                                    String fileContent,
                                    String fileName) {
        ArrayNode messages = objectMapper.createArrayNode();

        int historySize = history != null ? history.size() : 0;
        int cacheableCount = Math.min(historySize, 3);

        if (history != null) {
            for (int i = 0; i < history.size(); i++) {
                ChatMessage msg = history.get(i);
                ObjectNode messageNode = objectMapper.createObjectNode();
                messageNode.put("role", msg.getRole());

                boolean shouldCache = i >= (historySize - cacheableCount);
                if (shouldCache) {
                    ArrayNode contentArray = objectMapper.createArrayNode();
                    ObjectNode contentItem = objectMapper.createObjectNode();
                    contentItem.put("type", "text");
                    contentItem.put("text", msg.getContent());
                    ObjectNode cacheControl = objectMapper.createObjectNode();
                    cacheControl.put("type", "ephemeral");
                    contentItem.set("cache_control", cacheControl);
                    contentArray.add(contentItem);
                    messageNode.set("content", contentArray);
                } else {
                    messageNode.put("content", msg.getContent());
                }
                messages.add(messageNode);
            }
        }

        String userContent = newMessage;
        if (fileContent != null && !fileContent.isBlank()) {
            userContent = String.format("""
                I have attached a file called `%s`. Here is its content:

                ```
                %s
                ```

                %s
                """, fileName != null ? fileName : "file", fileContent, newMessage);
        }

        ObjectNode newUserMessage = objectMapper.createObjectNode();
        newUserMessage.put("role", "user");
        newUserMessage.put("content", userContent);
        messages.add(newUserMessage);

        return messages;
    }

    /**
     * Builds the Bedrock request body.
     *
     * @param includeTools  if true, attaches the MCP tool definitions so Claude can use them
     */
    private ObjectNode buildRequestBody(String systemPrompt, ArrayNode messages, boolean includeTools) {
        ObjectNode body = objectMapper.createObjectNode();
        body.put("anthropic_version", "bedrock-2023-05-31");
        body.put("max_tokens", 4096);

        // System prompt
        ArrayNode systemArray = objectMapper.createArrayNode();
        ObjectNode systemContent = objectMapper.createObjectNode();
        systemContent.put("type", "text");
        systemContent.put("text", systemPrompt);
        systemArray.add(systemContent);
        body.set("system", systemArray);

        body.set("messages", messages);

        // Attach tool definitions so Claude knows what tools are available
        if (includeTools) {
            body.set("tools", mcpClient.getCachedTools());
        }

        return body;
    }

    /**
     * Maps Bedrock HTTP error codes to user-friendly messages.
     */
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

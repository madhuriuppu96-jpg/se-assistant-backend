package com.seassistant.se_assistant_backend.chat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class ChatService {

    private final WebClient anthropicWebClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${anthropic.model}")
    private String model;

    // System prompts for each agent
    // These are cached on the Anthropic side since they never change
    private static final Map<String, String> SYSTEM_PROMPTS = Map.of(
        "pr-reviewer",
            """
            You are an expert code reviewer with deep knowledge of software engineering best practices.
            When reviewing code:
            - Identify bugs, security vulnerabilities, and performance issues
            - Check for code standards violations and anti-patterns
            - Suggest concrete fixes with code examples
            - Categorise issues by severity: CRITICAL, HIGH, MEDIUM, LOW
            - Be specific about line numbers when possible
            - Be constructive and explain WHY something is an issue
            Format your response clearly with sections for each issue found.
            """,
        "bug-debugger",
            """
            You are an expert software debugger.
            When given a bug description and code:
            - Trace through the logic to find the root cause
            - Explain clearly why the bug occurs
            - Provide a step-by-step fix
            - Suggest a regression test to prevent recurrence
            Be precise and methodical in your analysis.
            """,
        "test-generator",
            """
            You are an expert in software testing.
            When given a code file:
            - Generate a complete, runnable test file in the same language
            - Cover happy path, edge cases, null/empty inputs, and error scenarios
            - Use the appropriate testing framework (auto-detect from the code)
            - Add clear comments explaining what each test covers
            - Suggest what to mock and why
            """,
        "pr-description",
            """
            You are an expert at writing clear, professional pull request descriptions.
            When given a diff or changed files and a ticket description:
            - Write a concise summary of what changed and why
            - Include how to test the changes
            - Note any risks or side effects
            - Reference the ticket
            Format using markdown with clear sections.
            """,
        "pr-refiner",
            """
            You are an expert at refactoring and improving code.
            When given code and feedback/requested changes:
            - Apply the requested changes precisely
            - Return the complete updated file
            - Briefly explain each change you made
            - Point out if any requested change could cause issues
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
     * Streams a response from Claude for the given agent and request.
     * Returns a Flux<String> — each item is one word/token as it arrives.
     */
    public Flux<String> streamResponse(String agentId, ChatRequest request) {
        String systemPrompt = SYSTEM_PROMPTS.getOrDefault(agentId,
                "You are a helpful software engineering assistant.");

        // Build the messages array with conversation history + new message
        ArrayNode messages = buildMessages(
                request.getConversationHistory(),
                request.getMessage(),
                request.getFileContent(),
                request.getFileName()
        );

        // Build the full Anthropic API request body
        ObjectNode requestBody = buildRequestBody(systemPrompt, messages);

        log.info("Sending request to Claude for agent: {}", agentId);

        return anthropicWebClient
                .post()
                .uri("/v1/messages")
                .bodyValue(requestBody.toString())
                .retrieve()
                .bodyToFlux(String.class)
                // Parse each SSE chunk and extract just the text delta
                .flatMap(this::extractTextFromChunk)
                // Handle errors from Anthropic gracefully
                .onErrorResume(WebClientResponseException.class, ex -> {
                    log.error("Anthropic API error: status={}, body={}", ex.getStatusCode(), ex.getResponseBodyAsString());
                    return Flux.just(resolveAnthropicError(ex));
                })
                .onErrorResume(Exception.class, ex -> {
                    log.error("Unexpected error calling Claude: {}", ex.getMessage());
                    return Flux.just("Sorry, something went wrong on our end. Please try again.");
                });
    }

    /**
     * Builds the messages array.
     * - Applies cache_control to all messages except the last (max 4 breakpoints)
     * - If a file is attached, prepends its content to the user's message
     */
    private ArrayNode buildMessages(List<ChatMessage> history,
                                    String newMessage,
                                    String fileContent,
                                    String fileName) {
        ArrayNode messages = objectMapper.createArrayNode();

        // Add conversation history with cache breakpoints
        // We cache up to 3 history messages (leaving 1 breakpoint for system prompt)
        int historySize = history != null ? history.size() : 0;
        int cacheableCount = Math.min(historySize, 3);

        if (history != null) {
            for (int i = 0; i < history.size(); i++) {
                ChatMessage msg = history.get(i);
                ObjectNode messageNode = objectMapper.createObjectNode();
                messageNode.put("role", msg.getRole());

                // Apply cache_control to the last `cacheableCount` history messages
                boolean shouldCache = i >= (historySize - cacheableCount);
                if (shouldCache) {
                    // Use array content format to attach cache_control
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

        // Build the new user message
        // If a file is attached, prepend its content before the user's question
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
     * Builds the full Anthropic API request body with:
     * - model
     * - system prompt (with cache_control — this is always the same, so it's a cache hit after first request)
     * - messages
     * - stream: true
     */
    private ObjectNode buildRequestBody(String systemPrompt, ArrayNode messages) {
        ObjectNode body = objectMapper.createObjectNode();
        body.put("model", model);
        body.put("max_tokens", 4096);
        body.put("stream", true);

        // System prompt with cache_control — always the same, always a cache hit
        ArrayNode systemArray = objectMapper.createArrayNode();
        ObjectNode systemContent = objectMapper.createObjectNode();
        systemContent.put("type", "text");
        systemContent.put("text", systemPrompt);
        ObjectNode cacheControl = objectMapper.createObjectNode();
        cacheControl.put("type", "ephemeral");
        systemContent.set("cache_control", cacheControl);
        systemArray.add(systemContent);
        body.set("system", systemArray);

        body.set("messages", messages);
        return body;
    }

    /**
     * Parses one SSE chunk from Anthropic.
     * Anthropic streams events like:
     *   data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Hello"}}
     *
     * We extract just the "text" from text_delta events.
     * All other event types (ping, message_start, etc.) are ignored.
     */
    private Flux<String> extractTextFromChunk(String chunk) {
        try {
            // SSE lines start with "data: " — strip that prefix
            if (!chunk.startsWith("data: ")) return Flux.empty();
            String json = chunk.substring(6).trim();

            // Stream end marker
            if ("[DONE]".equals(json)) return Flux.empty();

            JsonNode node = objectMapper.readTree(json);
            String type = node.path("type").asText();

            // Only process text delta events
            if ("content_block_delta".equals(type)) {
                String deltaType = node.path("delta").path("type").asText();
                if ("text_delta".equals(deltaType)) {
                    String text = node.path("delta").path("text").asText();
                    if (!text.isEmpty()) return Flux.just(text);
                }
            }
        } catch (Exception e) {
            log.warn("Could not parse SSE chunk: {}", chunk);
        }
        return Flux.empty();
    }

    /**
     * Maps Anthropic HTTP error codes to user-friendly messages.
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

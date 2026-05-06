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
        "pr-assistant",
            """
            You are an expert software engineering assistant. You help with anything related to pull requests and code quality.
            Read the user's request carefully and determine what they need, then respond accordingly:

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
     * Streams a response from Claude via the Bedrock gateway.
     * Returns a Flux<String> — each item is one token as it arrives.
     *
     * Bedrock streaming uses a binary AWS event stream format.
     * Each frame is: 4-byte total length | 4-byte headers length | 4-byte CRC |
     *                headers bytes | payload bytes | 4-byte message CRC
     * The payload is a JSON object like:
     *   {"bytes":"<base64-encoded-anthropic-event-json>"}
     * We base64-decode the bytes field to get the normal Anthropic SSE JSON.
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

        ObjectNode requestBody = buildRequestBody(systemPrompt, messages);

        log.info("Sending request to Claude (Bedrock) for agent: {}", agentId);

        // Use /invoke (non-streaming) and collect the full response.
        // Bedrock's binary event stream format requires careful frame boundary
        // handling that doesn't map cleanly onto WebClient's byte[] chunks.
        // We get the full response then emit it as a single Flux item.
        return anthropicWebClient
                .post()
                .uri("/model/" + model + "/invoke")
                .bodyValue(requestBody.toString())
                .retrieve()
                .bodyToMono(String.class)
                .flatMapMany(body -> {
                    try {
                        JsonNode root = objectMapper.readTree(body);
                        // Bedrock response: {"content":[{"type":"text","text":"..."}], ...}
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
                })
                .onErrorResume(WebClientResponseException.class, ex -> {
                    log.error("Bedrock API error: status={}, body={}", ex.getStatusCode(), ex.getResponseBodyAsString());
                    return Flux.just(resolveAnthropicError(ex));
                })
                .onErrorResume(Exception.class, ex -> {
                    log.error("Unexpected error calling Claude: {}", ex.getMessage());
                    return Flux.just("Sorry, something went wrong on our end. Please try again.");
                });
    }

    /**
     * Parses a raw Bedrock binary event stream frame and extracts the text delta.
     *
     * Frame layout:
     *   [0-3]   total length (4 bytes, big-endian int)
     *   [4-7]   headers length (4 bytes, big-endian int)
     *   [8-11]  prelude CRC (4 bytes)
     *   [12 .. 12+headersLen-1]  headers
     *   [12+headersLen .. totalLen-5]  payload (JSON)
     *   [totalLen-4 .. totalLen-1]  message CRC
     *
     * Payload JSON looks like: {"bytes":"<base64>"}
     * The base64 decodes to the normal Anthropic streaming event JSON.
     */
    private Flux<String> extractTextFromBedrockFrame(byte[] frame) {
        try {
            if (frame.length < 12) return Flux.empty();

            // Parse frame header to find payload boundaries
            int totalLen   = java.nio.ByteBuffer.wrap(frame, 0, 4).getInt();
            int headersLen = java.nio.ByteBuffer.wrap(frame, 4, 4).getInt();
            int payloadStart = 12 + headersLen;
            int payloadEnd   = totalLen - 4;  // last 4 bytes are message CRC

            if (payloadStart >= payloadEnd || payloadEnd > frame.length) return Flux.empty();

            String payloadJson = new String(frame, payloadStart, payloadEnd - payloadStart);
            JsonNode payloadNode = objectMapper.readTree(payloadJson);

            // Payload has a "bytes" field containing base64-encoded Anthropic event JSON
            String b64 = payloadNode.path("bytes").asText();
            if (b64.isEmpty()) return Flux.empty();

            byte[] decoded = java.util.Base64.getDecoder().decode(b64);
            JsonNode event = objectMapper.readTree(decoded);

            String type = event.path("type").asText();
            if ("content_block_delta".equals(type)) {
                String deltaType = event.path("delta").path("type").asText();
                if ("text_delta".equals(deltaType)) {
                    String text = event.path("delta").path("text").asText();
                    if (!text.isEmpty()) return Flux.just(text);
                }
            }
        } catch (Exception e) {
            log.debug("Could not parse Bedrock frame ({} bytes): {}", frame.length, e.getMessage());
        }
        return Flux.empty();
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
        // Bedrock uses anthropic_version instead of model (model goes in the URL)
        body.put("anthropic_version", "bedrock-2023-05-31");
        body.put("max_tokens", 4096);
        // No "stream: true" — streaming is controlled by the /invoke-with-response-stream endpoint

        // System prompt
        ArrayNode systemArray = objectMapper.createArrayNode();
        ObjectNode systemContent = objectMapper.createObjectNode();
        systemContent.put("type", "text");
        systemContent.put("text", systemPrompt);
        systemArray.add(systemContent);
        body.set("system", systemArray);

        body.set("messages", messages);
        return body;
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

package com.seassistant.se_assistant_backend.mcp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.Collections;

/**
 * McpClient — talks to the MCP server (se-assistant-mcp running on port 8081).
 *
 * Responsibilities:
 *   1. On startup: call GET /tools/list and cache the tool definitions
 *   2. On demand: call POST /tools/call to execute a tool Claude requested
 *
 * The cached tool definitions are included in every Claude request for
 * the pr-assistant agent so Claude knows what tools are available.
 */
@Slf4j
@Component
public class McpClient {

    private final WebClient mcpWebClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private ArrayNode cachedTools = objectMapper.createArrayNode();

    public McpClient(@Value("${mcp.base-url}") String mcpBaseUrl) {
        this.mcpWebClient = WebClient.builder()
                .baseUrl(mcpBaseUrl)
                .defaultHeader("Content-Type", "application/json")
                .build();
    }

    /**
     * Called once at startup — fetches tool definitions from the MCP server
     * and caches them in memory.
     *
     * If the MCP server is not running, logs a warning and continues with no tools.
     * The pr-assistant agent will still work — it just won't have GitHub access.
     */
    @PostConstruct
    public void loadTools() {
        log.info("Fetching tool definitions from MCP server...");
        try {
            String response = mcpWebClient
                    .get()
                    .uri("/tools/list")
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();  // block is fine here — this only runs once at startup

            JsonNode root = objectMapper.readTree(response);
            JsonNode toolsNode = root.path("tools");

            if (toolsNode.isArray()) {
                cachedTools = transformTools((ArrayNode) toolsNode);
                log.info("MCP tools loaded: {}",
                    cachedTools.findValuesAsText("name"));
            } else {
                log.warn("MCP server returned unexpected tools format: {}", response);
            }
        } catch (Exception e) {
            log.warn("Could not connect to MCP server at startup: {}. " +
                     "GitHub tools will be unavailable.", e.getMessage());
        }
    }

    /**
     * Returns the cached tool definitions as a JSON array.
     * This is included in Claude requests so Claude knows what tools exist.
     *
     * Returns an empty array if MCP server was unavailable at startup.
     */
    public ArrayNode getCachedTools() {
        return cachedTools;
    }

    /**
     * Transforms MCP tool definitions to the format expected by Anthropic's API.
     * MCP uses "inputSchema" (camelCase), Anthropic expects "input_schema" (snake_case).
     */
    private ArrayNode transformTools(ArrayNode mcpTools) {
        ArrayNode transformed = objectMapper.createArrayNode();
        for (JsonNode tool : mcpTools) {
            ObjectNode t = objectMapper.createObjectNode();
            t.put("name", tool.path("name").asText());
            t.put("description", tool.path("description").asText());
            t.set("input_schema", tool.path("inputSchema"));
            transformed.add(t);
        }
        return transformed;
    }

    /**
     * Executes a tool by calling POST /tools/call on the MCP server.
     *
     * @param toolName  the name of the tool e.g. "get_pr_details"
     * @param toolInput the input JSON node Claude provided e.g. {"url": "https://github.com/..."}
     * @return the tool result as a string (formatted PR details, etc.)
     */
    public String callTool(String toolName, JsonNode toolInput) {
        log.info("Calling MCP tool: {} with input: {}", toolName, toolInput);

        try {
            ObjectNode requestBody = objectMapper.createObjectNode();
            requestBody.put("name", toolName);
            requestBody.set("input", toolInput);

            String response = mcpWebClient
                    .post()
                    .uri("/tools/call")
                    .bodyValue(requestBody.toString())
                    .retrieve()
                    .bodyToMono(String.class)
                    .block();

            JsonNode root = objectMapper.readTree(response);

            if (root.has("error")) {
                String error = root.path("error").asText();
                log.error("MCP tool {} returned error: {}", toolName, error);
                return "Error fetching PR details: " + error;
            }

            String result = root.path("result").asText();
            log.info("MCP tool {} completed, result length: {} chars", toolName, result.length());
            return result;

        } catch (Exception e) {
            log.error("Failed to call MCP tool {}: {}", toolName, e.getMessage());
            return "Error: Could not fetch PR details. Make sure the MCP server is running.";
        }
    }
}

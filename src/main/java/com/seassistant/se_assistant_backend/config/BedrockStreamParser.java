package com.seassistant.se_assistant_backend.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Flux;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Parses AWS Event Stream binary frames from Bedrock's invoke-with-response-stream endpoint.
 *
 * Frame format:
 *   [4 bytes total length][4 bytes headers length][4 bytes prelude CRC]
 *   [headers...][payload...][4 bytes message CRC]
 */
@Slf4j
public class BedrockStreamParser {

    private static final ObjectMapper objectMapper = new ObjectMapper();
    private final ByteBuffer accumulated = ByteBuffer.allocate(1024 * 1024); // 1MB buffer

    public List<String> parse(DataBuffer dataBuffer) {
        List<String> textDeltas = new ArrayList<>();

        byte[] bytes = new byte[dataBuffer.readableByteCount()];
        dataBuffer.read(bytes);
        DataBufferUtils.release(dataBuffer);

        accumulated.put(bytes);
        accumulated.flip();

        while (accumulated.remaining() >= 12) {
            accumulated.mark();

            int totalLength = accumulated.getInt();
            int headersLength = accumulated.getInt();
            int preludeCrc = accumulated.getInt(); // skip CRC

            if (accumulated.remaining() < totalLength - 12) {
                // incomplete frame, wait for more data
                accumulated.reset();
                break;
            }

            // skip headers
            byte[] headerBytes = new byte[headersLength];
            accumulated.get(headerBytes);

            // read payload
            int payloadLength = totalLength - 12 - headersLength - 4; // minus prelude(12) + headers + message CRC(4)
            byte[] payloadBytes = new byte[payloadLength];
            accumulated.get(payloadBytes);

            // skip message CRC
            accumulated.getInt();

            // parse payload
            String textDelta = extractTextDelta(payloadBytes);
            if (textDelta != null) {
                textDeltas.add(textDelta);
            }
        }

        // compact remaining bytes for next call
        accumulated.compact();

        return textDeltas;
    }

    private String extractTextDelta(byte[] payloadBytes) {
        try {
            String payload = new String(payloadBytes, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(payload);

            // Bedrock wraps the Anthropic event in a "bytes" field (base64-encoded)
            JsonNode bytesNode = root.path("bytes");
            if (bytesNode.isMissingNode()) return null;

            String decoded = new String(
                java.util.Base64.getDecoder().decode(bytesNode.asText()),
                StandardCharsets.UTF_8
            );

            JsonNode event = objectMapper.readTree(decoded);
            String type = event.path("type").asText();

            if ("content_block_delta".equals(type)) {
                return event.path("delta").path("text").asText("");
            }
        } catch (Exception e) {
            log.debug("Skipping non-text frame: {}", e.getMessage());
        }
        return null;
    }

    public static Flux<String> parseStream(Flux<DataBuffer> dataBufferFlux) {
        BedrockStreamParser parser = new BedrockStreamParser();
        return dataBufferFlux.flatMapIterable(parser::parse);
    }
}

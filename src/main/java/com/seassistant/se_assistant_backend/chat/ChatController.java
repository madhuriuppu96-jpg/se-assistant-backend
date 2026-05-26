package com.seassistant.se_assistant_backend.chat;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/chat")
@RequiredArgsConstructor
@CrossOrigin(origins = {"http://localhost:5173", "http://localhost:5174"})
public class ChatController {

    private final ChatService chatService;

    @PostMapping("/{agentId}/session")
    public Map<String, String> createSession(
            @PathVariable String agentId,
            @RequestBody Map<String, String> body
    ) {
        String userName = body.getOrDefault("userName", "anonymous");
        String sessionId = chatService.createSession(agentId, userName);
        return Map.of("sessionId", sessionId);
    }

    @PostMapping(
        value = "/{agentId}",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<String> chat(
            @PathVariable String agentId,
            @RequestBody ChatRequest request
    ) {
        log.info("Chat request received for agent: {}, session: {}", agentId, request.getSessionId());
        return chatService.streamResponse(agentId, request);
    }
}

package com.seassistant.se_assistant_backend.chat;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@Slf4j
@RestController
@RequestMapping("/api/chat")
@RequiredArgsConstructor
// Allow requests from React dev server
@CrossOrigin(origins = "http://localhost:5173")
public class ChatController {

    private final ChatService chatService;

    /**
     * POST /api/chat/{agentId}
     *
     * Accepts a chat request from React and streams Claude's response
     * back as Server-Sent Events (text/event-stream).
     *
     * React receives each token as it arrives and appends it to the chat window.
     */
    @PostMapping(
        value = "/{agentId}",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE  // tells React this is a stream
    )
    public Flux<String> chat(
            @PathVariable String agentId,
            @RequestBody ChatRequest request
    ) {
        log.info("Chat request received for agent: {}", agentId);
        return chatService.streamResponse(agentId, request);
    }
}

package com.seassistant.se_assistant_backend.chat;

import lombok.Data;
import java.util.List;

/**
 * The request body React sends to our backend.
 *
 * agentId            — which agent to use e.g. "pr-reviewer"
 * message            — the user's latest message
 * fileContent        — text content of any attached file (read on frontend, sent as string)
 * fileName           — original filename e.g. "UserService.java"
 * conversationHistory — all previous messages in this session (for context)
 */
@Data
public class ChatRequest {
    private String agentId;
    private String message;
    private String fileContent;
    private String fileName;
    private List<ChatMessage> conversationHistory;
}

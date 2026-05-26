package com.seassistant.se_assistant_backend.chat;

import lombok.Data;

@Data
public class ChatRequest {
    private String sessionId;
    private String message;
    private String fileContent;
    private String fileName;
    private String userName;
}

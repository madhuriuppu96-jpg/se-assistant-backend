package com.seassistant.se_assistant_backend.session;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface SessionRepository extends JpaRepository<ChatSession, UUID> {
}

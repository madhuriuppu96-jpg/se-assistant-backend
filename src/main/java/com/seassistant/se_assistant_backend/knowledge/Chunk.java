package com.seassistant.se_assistant_backend.knowledge;

import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "chunks")
@Data
@NoArgsConstructor
public class Chunk {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "document_id", nullable = false)
    private UUID documentId;

    @Column(name = "content", nullable = false, columnDefinition = "TEXT")
    private String content;

    @Column(name = "embedding", columnDefinition = "vector(1024)")
    private String embedding;

    @Column(name = "chunk_index", nullable = false)
    private int chunkIndex;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    public Chunk(UUID documentId, String content, int chunkIndex) {
        this.documentId = documentId;
        this.content = content;
        this.chunkIndex = chunkIndex;
        this.createdAt = LocalDateTime.now();
    }
}

package com.seassistant.se_assistant_backend.knowledge;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface ChunkRepository extends JpaRepository<Chunk, UUID> {

    List<Chunk> findByDocumentId(UUID documentId);

    void deleteByDocumentId(UUID documentId);

    @Modifying
    @Query(value = """
        INSERT INTO chunks (id, document_id, content, embedding, chunk_index, created_at)
        VALUES (:id, :documentId, :content, cast(:embedding as vector), :chunkIndex, now())
        """, nativeQuery = true)
    void insertWithEmbedding(@Param("id") UUID id,
                             @Param("documentId") UUID documentId,
                             @Param("content") String content,
                             @Param("embedding") String embedding,
                             @Param("chunkIndex") int chunkIndex);

    @Query(value = """
        SELECT c.id, c.document_id, c.content, c.embedding, c.chunk_index, c.created_at
        FROM chunks c
        WHERE c.embedding IS NOT NULL
        ORDER BY c.embedding <=> cast(:queryEmbedding as vector)
        LIMIT :limit
        """, nativeQuery = true)
    List<Chunk> findSimilarChunks(@Param("queryEmbedding") String queryEmbedding, @Param("limit") int limit);
}

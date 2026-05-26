package com.seassistant.se_assistant_backend.knowledge;

import com.seassistant.se_assistant_backend.embedding.EmbeddingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class EmbeddingProcessor {

    private final ChunkRepository chunkRepository;
    private final EmbeddingService embeddingService;

    @Async
    @Transactional
    public void processDocument(UUID documentId, String content) {
        try {
            List<String> chunks = chunkText(content);
            log.info("Split document {} into {} chunks, starting embedding...", documentId, chunks.size());

            for (int i = 0; i < chunks.size(); i++) {
                List<Float> embedding = embeddingService.embed(chunks.get(i));
                String embeddingStr = embeddingService.embeddingToString(embedding);
                chunkRepository.insertWithEmbedding(UUID.randomUUID(), documentId, chunks.get(i), embeddingStr, i);
                log.info("Embedded chunk {}/{} for document {}", i + 1, chunks.size(), documentId);
            }

            log.info("Finished embedding all chunks for document: {}", documentId);
        } catch (Exception e) {
            log.error("Background embedding failed for document {}: {}", documentId, e.getMessage(), e);
        }
    }

    private List<String> chunkText(String text) {
        int chunkSize = 1000;
        int overlap = 200;
        List<String> chunks = new ArrayList<>();
        if (text.length() <= chunkSize) {
            chunks.add(text);
            return chunks;
        }

        int start = 0;
        while (start < text.length()) {
            int end = Math.min(start + chunkSize, text.length());

            if (end < text.length()) {
                int lastNewline = text.lastIndexOf('\n', end);
                if (lastNewline > start + chunkSize / 2) {
                    end = lastNewline + 1;
                }
            }

            chunks.add(text.substring(start, end));

            if (end == text.length()) break;

            int nextStart = end - overlap;
            if (nextStart <= start) nextStart = end;
            start = nextStart;
        }

        return chunks;
    }
}

package com.seassistant.se_assistant_backend.knowledge;

import com.seassistant.se_assistant_backend.embedding.EmbeddingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.text.PDFTextStripper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class KnowledgeService {

    private final DocumentRepository documentRepository;
    private final ChunkRepository chunkRepository;
    private final EmbeddingService embeddingService;
    private final EmbeddingProcessor embeddingProcessor;

    @Value("${file.upload-dir}")
    private String uploadDir;

    private static final int CHUNK_SIZE = 1000;
    private static final int CHUNK_OVERLAP = 200;

    public Document uploadAndProcess(String fileName, byte[] fileBytes) throws IOException {
        Path uploadPath = Paths.get(uploadDir).toAbsolutePath();
        Files.createDirectories(uploadPath);

        String fileType = extractFileType(fileName);
        Path filePath = uploadPath.resolve(UUID.randomUUID() + "_" + fileName);
        Files.write(filePath, fileBytes);

        Document document = new Document(fileName, fileType, filePath.toString());
        document = documentRepository.save(document);
        log.info("Saved document: {} (id={})", fileName, document.getId());

        // Extract text content based on file type
        String content;
        if ("pdf".equalsIgnoreCase(fileType)) {
            content = extractTextFromPdf(fileBytes);
        } else {
            content = new String(fileBytes);
        }

        log.info("Extracted {} characters from {}", content.length(), fileName);

        // Embed chunks in background (separate bean so @Async proxy works)
        UUID docId = document.getId();
        embeddingProcessor.processDocument(docId, content);

        return document;
    }

    private String extractTextFromPdf(byte[] pdfBytes) throws IOException {
        try (PDDocument doc = Loader.loadPDF(pdfBytes)) {
            PDFTextStripper stripper = new PDFTextStripper();
            return stripper.getText(doc);
        }
    }

    public List<Document> listDocuments() {
        return documentRepository.findAll();
    }

    @Transactional
    public void deleteDocument(UUID documentId) {
        chunkRepository.deleteByDocumentId(documentId);
        documentRepository.deleteById(documentId);
        log.info("Deleted document and chunks: {}", documentId);
    }

    public List<String> retrieveRelevantChunks(String query, int topK) {
        List<Float> queryEmbedding = embeddingService.embed(query);
        String embeddingStr = embeddingService.embeddingToString(queryEmbedding);

        List<Chunk> similar = chunkRepository.findSimilarChunks(embeddingStr, topK);
        List<String> results = new ArrayList<>();
        for (Chunk chunk : similar) {
            results.add(chunk.getContent());
        }

        log.info("Retrieved {} relevant chunks for query", results.size());
        return results;
    }

    private List<String> chunkText(String text) {
        List<String> chunks = new ArrayList<>();
        if (text.length() <= CHUNK_SIZE) {
            chunks.add(text);
            return chunks;
        }

        int start = 0;
        while (start < text.length()) {
            int end = Math.min(start + CHUNK_SIZE, text.length());

            if (end < text.length()) {
                int lastNewline = text.lastIndexOf('\n', end);
                if (lastNewline > start + CHUNK_SIZE / 2) {
                    end = lastNewline + 1;
                }
            }

            chunks.add(text.substring(start, end));

            if (end == text.length()) break;

            int nextStart = end - CHUNK_OVERLAP;
            if (nextStart <= start) nextStart = end;
            start = nextStart;
        }

        return chunks;
    }

    private String extractFileType(String fileName) {
        if (fileName == null || !fileName.contains(".")) return "txt";
        return fileName.substring(fileName.lastIndexOf('.') + 1);
    }
}

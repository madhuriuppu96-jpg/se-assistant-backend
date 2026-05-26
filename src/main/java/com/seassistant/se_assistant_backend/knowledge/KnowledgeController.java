package com.seassistant.se_assistant_backend.knowledge;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.multipart.FilePart;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/knowledge")
@RequiredArgsConstructor
@CrossOrigin(origins = {"http://localhost:5173", "http://localhost:5174"})
public class KnowledgeController {

    private final KnowledgeService knowledgeService;

    @PostMapping(value = "/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public Mono<ResponseEntity<Map<String, String>>> uploadDocument(@RequestPart("file") FilePart filePart) {
        return DataBufferUtils.join(filePart.content())
                .map(dataBuffer -> {
                    byte[] bytes = new byte[dataBuffer.readableByteCount()];
                    dataBuffer.read(bytes);
                    DataBufferUtils.release(dataBuffer);
                    return bytes;
                })
                .flatMap(bytes -> Mono.fromCallable(() -> {
                    String fileName = filePart.filename();
                    Document document = knowledgeService.uploadAndProcess(fileName, bytes);
                    return ResponseEntity.ok(Map.of(
                        "id", document.getId().toString(),
                        "fileName", document.getFileName(),
                        "fileType", document.getFileType(),
                        "uploadedAt", document.getUploadedAt().toString()
                    ));
                }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()))
                .onErrorResume(e -> {
                    log.error("Upload failed: {}", e.getMessage());
                    return Mono.just(ResponseEntity.internalServerError()
                            .body(Map.<String, String>of("error", "Failed to process file: " + e.getMessage())));
                });
    }

    @GetMapping("/documents")
    public List<Document> listDocuments() {
        return knowledgeService.listDocuments();
    }

    @DeleteMapping("/documents/{id}")
    public ResponseEntity<?> deleteDocument(@PathVariable UUID id) {
        knowledgeService.deleteDocument(id);
        return ResponseEntity.ok(Map.of("deleted", id.toString()));
    }
}

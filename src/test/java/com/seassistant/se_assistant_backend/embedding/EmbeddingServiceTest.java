package com.seassistant.se_assistant_backend.embedding;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class EmbeddingServiceTest {

    private static EmbeddingService embeddingService;

    @BeforeAll
    static void setUp() throws Exception {
        embeddingService = new EmbeddingService();
        embeddingService.init();
    }

    @Test
    void shouldGenerateEmbeddingWith384Dimensions() {
        List<Float> embedding = embeddingService.embed("hello world");

        assertEquals(384, embedding.size());
    }

    @Test
    void shouldGenerateNormalizedVector() {
        List<Float> embedding = embeddingService.embed("test sentence");

        double norm = 0;
        for (float v : embedding) {
            norm += v * v;
        }
        norm = Math.sqrt(norm);

        assertEquals(1.0, norm, 0.001);
    }

    @Test
    void similarTextsShouldHaveHighCosineSimilarity() {
        List<Float> emb1 = embeddingService.embed("how do I authenticate?");
        List<Float> emb2 = embeddingService.embed("login and authentication flow");
        List<Float> emb3 = embeddingService.embed("best pizza recipe in new york");

        double simRelated = cosineSimilarity(emb1, emb2);
        double simUnrelated = cosineSimilarity(emb1, emb3);

        assertTrue(simRelated > simUnrelated,
                "Related texts should be more similar. Related: " + simRelated + ", Unrelated: " + simUnrelated);
        assertTrue(simRelated > 0.5, "Related texts should have similarity > 0.5, got: " + simRelated);
    }

    @Test
    void shouldConvertEmbeddingToPostgresFormat() {
        List<Float> embedding = embeddingService.embed("test");
        String pgVector = embeddingService.embeddingToString(embedding);

        assertTrue(pgVector.startsWith("["));
        assertTrue(pgVector.endsWith("]"));
        assertEquals(383, pgVector.chars().filter(c -> c == ',').count());
    }

    private double cosineSimilarity(List<Float> a, List<Float> b) {
        double dot = 0;
        for (int i = 0; i < a.size(); i++) {
            dot += a.get(i) * b.get(i);
        }
        // Vectors are already normalized, so dot product = cosine similarity
        return dot;
    }
}

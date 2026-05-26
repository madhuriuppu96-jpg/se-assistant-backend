package com.seassistant.se_assistant_backend.embedding;

import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
import ai.onnxruntime.*;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.InputStream;
import java.net.URL;
import java.nio.LongBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Slf4j
@Service
public class EmbeddingService {

    private static final String MODEL_DIR = "models/all-MiniLM-L6-v2";
    private static final String ONNX_URL = "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/main/onnx/model.onnx";
    private static final String TOKENIZER_URL = "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/main/tokenizer.json";
    private static final int EMBEDDING_DIM = 384;

    private OrtEnvironment env;
    private OrtSession session;
    private HuggingFaceTokenizer tokenizer;

    @PostConstruct
    public void init() throws Exception {
        Path modelDir = Paths.get(MODEL_DIR);
        Files.createDirectories(modelDir);

        Path onnxPath = modelDir.resolve("model.onnx");
        Path tokenizerPath = modelDir.resolve("tokenizer.json");

        if (!Files.exists(onnxPath)) {
            log.info("Downloading ONNX model (first time only)...");
            downloadFile(ONNX_URL, onnxPath);
            log.info("Model downloaded.");
        }

        if (!Files.exists(tokenizerPath)) {
            log.info("Downloading tokenizer...");
            downloadFile(TOKENIZER_URL, tokenizerPath);
            log.info("Tokenizer downloaded.");
        }

        env = OrtEnvironment.getEnvironment();
        OrtSession.SessionOptions opts = new OrtSession.SessionOptions();
        opts.setIntraOpNumThreads(4);
        session = env.createSession(onnxPath.toString(), opts);

        tokenizer = HuggingFaceTokenizer.newInstance(tokenizerPath);
        log.info("Local embedding model loaded (all-MiniLM-L6-v2, {} dims)", EMBEDDING_DIM);
    }

    public List<Float> embed(String text) {
        try {
            var encoding = tokenizer.encode(text);
            long[] inputIds = encoding.getIds();
            long[] attentionMask = encoding.getAttentionMask();
            long[] tokenTypeIds = new long[inputIds.length];

            int seqLen = inputIds.length;
            long[] shape = {1, seqLen};

            OnnxTensor inputIdsTensor = OnnxTensor.createTensor(env, LongBuffer.wrap(inputIds), shape);
            OnnxTensor attentionMaskTensor = OnnxTensor.createTensor(env, LongBuffer.wrap(attentionMask), shape);
            OnnxTensor tokenTypeIdsTensor = OnnxTensor.createTensor(env, LongBuffer.wrap(tokenTypeIds), shape);

            Map<String, OnnxTensor> inputs = Map.of(
                "input_ids", inputIdsTensor,
                "attention_mask", attentionMaskTensor,
                "token_type_ids", tokenTypeIdsTensor
            );

            OrtSession.Result result = session.run(inputs);

            // Output shape: [1, seqLen, 384] — we mean-pool over the sequence dimension
            float[][][] output = (float[][][]) result.get(0).getValue();
            float[] pooled = meanPool(output[0], attentionMask);

            // Normalize
            float norm = 0;
            for (float v : pooled) norm += v * v;
            norm = (float) Math.sqrt(norm);

            List<Float> embedding = new ArrayList<>(EMBEDDING_DIM);
            for (float v : pooled) {
                embedding.add(v / norm);
            }

            inputIdsTensor.close();
            attentionMaskTensor.close();
            tokenTypeIdsTensor.close();
            result.close();

            return embedding;
        } catch (Exception e) {
            log.error("Embedding failed: {}", e.getMessage());
            throw new RuntimeException("Embedding generation failed", e);
        }
    }

    public String embeddingToString(List<Float> embedding) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < embedding.size(); i++) {
            if (i > 0) sb.append(",");
            sb.append(embedding.get(i));
        }
        sb.append("]");
        return sb.toString();
    }

    private float[] meanPool(float[][] tokenEmbeddings, long[] attentionMask) {
        float[] pooled = new float[EMBEDDING_DIM];
        int count = 0;
        for (int i = 0; i < tokenEmbeddings.length; i++) {
            if (attentionMask[i] == 1) {
                for (int j = 0; j < EMBEDDING_DIM; j++) {
                    pooled[j] += tokenEmbeddings[i][j];
                }
                count++;
            }
        }
        if (count > 0) {
            for (int j = 0; j < EMBEDDING_DIM; j++) {
                pooled[j] /= count;
            }
        }
        return pooled;
    }

    private void downloadFile(String url, Path destination) throws Exception {
        try (InputStream in = new URL(url).openStream()) {
            Files.copy(in, destination);
        }
    }
}

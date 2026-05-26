-- Update embedding dimension from 1024 to 384 for local all-MiniLM-L6-v2 model
DROP INDEX IF EXISTS chunks_embedding_idx;

ALTER TABLE chunks
    ALTER COLUMN embedding TYPE vector(384);

CREATE INDEX ON chunks USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);

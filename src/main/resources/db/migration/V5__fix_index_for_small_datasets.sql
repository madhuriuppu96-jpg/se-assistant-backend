-- IVFFLAT index requires many rows (>= lists count) to work properly.
-- Replace with HNSW which works with any number of rows.
DROP INDEX IF EXISTS chunks_embedding_idx;

CREATE INDEX ON chunks USING hnsw (embedding vector_cosine_ops);

-- Enable pgvector extension — allows storing vector embeddings
CREATE EXTENSION IF NOT EXISTS vector;

-- Chunks table — stores text chunks + their embeddings from uploaded documents
CREATE TABLE chunks (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    document_id UUID NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    content     TEXT NOT NULL,
    embedding   vector(1024),
    chunk_index INT NOT NULL,
    created_at  TIMESTAMP DEFAULT now()
);

-- Index for fast cosine similarity search
CREATE INDEX ON chunks USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);

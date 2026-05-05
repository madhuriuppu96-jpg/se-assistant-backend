-- Documents table — stores metadata about uploaded files
CREATE TABLE documents (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    file_name   VARCHAR(255) NOT NULL,
    file_type   VARCHAR(50),
    file_path   VARCHAR(500),
    uploaded_at TIMESTAMP DEFAULT now()
);

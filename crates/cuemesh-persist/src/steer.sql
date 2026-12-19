-- Execution-local FIFO. A reserved input cannot be replayed across an uncertain write.
CREATE TABLE IF NOT EXISTS steer_inputs (
    run_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    input_id TEXT NOT NULL UNIQUE,
    key_hash TEXT NOT NULL,
    content TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, key_hash)
);
CREATE INDEX IF NOT EXISTS steer_pending ON steer_inputs(state, run_id, seq);

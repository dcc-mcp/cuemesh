-- PostgreSQL migration 005; SQLite uses the same partial expression index.
-- Historical prompt dispatch may belong to an earlier attempt. Look it up by
-- exact session/run identity without loading the session event stream.
CREATE INDEX IF NOT EXISTS prompt_started_by_run
    ON events(session_id, json_extract(data_json,'$.run_id'))
    WHERE event_type='prompt.started';

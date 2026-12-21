CREATE TABLE visits (
    peer_id    INTEGER NOT NULL REFERENCES peers (id),
    visited_at TEXT    NOT NULL
);

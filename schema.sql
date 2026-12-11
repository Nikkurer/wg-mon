CREATE TABLE IF NOT EXISTS source (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    name TEXT NOT NULL,
    public_key TEXT NOT NULL,
    attempted INTEGER NOT NULL,
    available INTEGER NOT NULL,
    interrupted INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS peer (
    public_key TEXT PRIMARY KEY,
    client_id TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    initial_rx INTEGER NOT NULL,
    initial_tx INTEGER NOT NULL,
    seen INTEGER NOT NULL,
    rx INTEGER NOT NULL,
    tx INTEGER NOT NULL,
    missing INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS peer_client ON peer(client_id);
CREATE TABLE IF NOT EXISTS traffic (
    public_key TEXT NOT NULL REFERENCES peer(public_key),
    resolution INTEGER NOT NULL,
    start INTEGER NOT NULL,
    rx INTEGER NOT NULL,
    tx INTEGER NOT NULL,
    PRIMARY KEY (resolution, start, public_key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS traffic_peer ON traffic(public_key, start);
CREATE TABLE IF NOT EXISTS gap (
    public_key TEXT NOT NULL REFERENCES peer(public_key),
    start INTEGER NOT NULL,
    end INTEGER NOT NULL CHECK (end > start),
    reason TEXT NOT NULL,
    rx INTEGER NOT NULL,
    tx INTEGER NOT NULL,
    PRIMARY KEY (public_key, start, end, reason)
) WITHOUT ROWID;

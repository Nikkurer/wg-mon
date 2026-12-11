"""Persistent counter checkpoints and UTC traffic buckets."""

from contextlib import contextmanager
import sqlite3
import uuid

MINUTE = 60
HOUR = 3600
DAY = 86400
PERIODS = {"24h": DAY, "7d": 7 * DAY, "30d": 30 * DAY, "all": None}

SCHEMA = """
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
"""


class Store:
    def __init__(self, path, interval=60):
        self.path = path
        self.interval = interval
        with self.connection() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript(SCHEMA)

    @contextmanager
    def connection(self, *, write=False):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db
            if db.in_transaction:
                db.commit()
        finally:
            db.close()

    def record(self, at, interface):
        """Commit the entire snapshot with its deltas or roll everything back."""
        with self.connection(write=True) as db:
            source = db.execute("SELECT * FROM source").fetchone()
            if source and at <= source["attempted"]:
                return
            name, server_key, peers = interface if interface is not None else ("", "", None)
            if source:
                if ((name and name != source["name"])
                    or (server_key and server_key != source["public_key"])):
                    # The state directory belongs to one interface and server key.
                    self._unavailable(db, at)
                    return False
            elif peers is None:
                return
            else:
                db.execute("INSERT INTO source VALUES (1, ?, ?, ?, 1, 0)", (name, server_key, at))

            if peers is None:
                self._unavailable(db, at)
                return

            interrupted = bool(source and source["interrupted"])
            previous = {row["public_key"]: row for row in db.execute("SELECT * FROM peer")}
            for key, (rx, tx) in peers.items():
                old = previous.pop(key, None)
                if old is None:
                    db.execute(
                        "INSERT INTO peer VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)",
                        (key, str(uuid.uuid4()), at, rx, tx, at, rx, tx),
                    )
                    continue
                start = old["seen"]
                if rx < old["rx"] or tx < old["tx"]:
                    # A reset loses the tail of the previous run. The current
                    # counters account for traffic since the reset.
                    self._gap(db, key, start, at, "counter_reset", rx, tx)
                elif old["missing"]:
                    self._gap(db, key, start, at, "peer_missing", 0, 0)
                elif interrupted or at - start > self.interval * 1.5:
                    self._gap(db, key, start, at, "poll_gap", rx - old["rx"], tx - old["tx"])
                else:
                    bucket = (at - 1) // MINUTE * MINUTE
                    db.execute(
                        """INSERT INTO traffic VALUES (?, ?, ?, ?, ?)
                           ON CONFLICT DO UPDATE SET rx = rx + excluded.rx, tx = tx + excluded.tx""",
                        (key, MINUTE, bucket, rx - old["rx"], tx - old["tx"]),
                    )
                db.execute(
                    "UPDATE peer SET seen = ?, rx = ?, tx = ?, missing = 0 WHERE public_key = ?",
                    (at, rx, tx, key),
                )
            db.executemany(
                "UPDATE peer SET missing = 1 WHERE public_key = ? AND missing = 0",
                ((key,) for key in previous),
            )
            db.execute("UPDATE source SET attempted = ?, available = 1, interrupted = 0", (at,))

    @staticmethod
    def _unavailable(db, at):
        db.execute("UPDATE source SET attempted = ?, available = 0, interrupted = 1", (at,))

    @staticmethod
    def _gap(db, key, start, end, reason, rx, tx):
        db.execute("INSERT INTO gap VALUES (?, ?, ?, ?, ?, ?)", (key, start, end, reason, rx, tx))

    def confirm_rotation(self, old_key, new_key):
        """Associate observed keys based on an operator-confirmed rotation."""
        if not old_key or not new_key or old_key == new_key:
            raise ValueError("rotation requires two distinct public keys")
        with self.connection(write=True) as db:
            old = db.execute("SELECT * FROM peer WHERE public_key = ?", (old_key,)).fetchone()
            new = db.execute("SELECT * FROM peer WHERE public_key = ?", (new_key,)).fetchone()
            if old is None or new is None:
                raise ValueError("both keys must have been observed")
            if old["client_id"] == new["client_id"]:
                return old["client_id"]
            last_old = db.execute(
                "SELECT max(seen) FROM peer WHERE client_id = ?", (old["client_id"],)
            ).fetchone()[0]
            first_new = db.execute(
                "SELECT min(first_seen) FROM peer WHERE client_id = ?", (new["client_id"],)
            ).fetchone()[0]
            if (last_old != old["seen"] or first_new != new["first_seen"]
                or last_old >= first_new or not old["missing"]):
                raise ValueError("rotation requires non-overlapping observations and an absent old key")
            db.execute(
                "UPDATE peer SET client_id = ? WHERE client_id = ?",
                (old["client_id"], new["client_id"]),
            )
            self._gap(db, old_key, old["seen"], new["first_seen"], "rotation",
                      new["initial_rx"], new["initial_tx"])
            return old["client_id"]

    def compact(self, now):
        with self.connection(write=True) as db:
            self._roll_up(db, MINUTE, HOUR, (now - 7 * DAY) // HOUR * HOUR)
            self._roll_up(db, HOUR, DAY, (now - 90 * DAY) // DAY * DAY)

    @staticmethod
    def _roll_up(db, source, target, cutoff):
        db.execute(
            """INSERT INTO traffic
               SELECT public_key, ?, start / ? * ?, sum(rx), sum(tx)
               FROM traffic WHERE resolution = ? AND start < ?
               GROUP BY public_key, start / ?
               ON CONFLICT DO UPDATE SET rx = rx + excluded.rx, tx = tx + excluded.tx""",
            (target, target, target, source, cutoff, target),
        )
        db.execute("DELETE FROM traffic WHERE resolution = ? AND start < ?", (source, cutoff))

    def report(self, key, period, resolution, now):
        with self.connection() as db:
            db.execute("BEGIN")
            peers = db.execute(
                """SELECT * FROM peer WHERE client_id =
                   (SELECT client_id FROM peer WHERE public_key = ?)
                   ORDER BY first_seen, public_key""",
                (key,),
            ).fetchall()
            if not peers:
                return None
            first = peers[0]
            source = db.execute("SELECT * FROM source").fetchone()
            known_since = first["first_seen"]
            last = max(peers, key=lambda row: row["seen"])
            fresh = source["available"] and now - source["attempted"] <= self.interval * 1.5
            end = source["attempted"] if fresh else max(now, source["attempted"])
            requested_start = end - PERIODS[period] if period != "all" else known_since
            start = max(requested_start, known_since)
            hourly_cutoff = (now - 90 * DAY) // DAY * DAY
            if resolution == HOUR and start < hourly_cutoff:
                raise ValueError("hourly series is retained for 90 days; request day resolution")
            series = {
                bucket: {"start": bucket, "rx": None, "tx": None, "flags": set()}
                for bucket in range(start // resolution * resolution, end, resolution)
            }
            flags = set()
            if requested_start < known_since:
                flags.add("before_accounting")
                if series and known_since % resolution:
                    series[known_since // resolution * resolution]["flags"].add("before_accounting")
            totals = {"rx": 0, "tx": 0}
            traffic = db.execute(
                """SELECT t.* FROM traffic t JOIN peer p USING (public_key)
                   WHERE p.client_id = ? AND t.start < ? AND t.start + t.resolution > ?""",
                (first["client_id"], end, start),
            )
            for row in traffic:
                bucket = row["start"] // resolution * resolution
                # Exclude an aggregate crossing the requested boundary.
                if row["start"] < requested_start and requested_start > known_since:
                    flags.add("partial_bucket")
                    series[bucket]["flags"].add("partial_bucket")
                    continue
                for direction in totals:
                    totals[direction] += row[direction]
                    series[bucket][direction] = (series[bucket][direction] or 0) + row[direction]

            gaps = db.execute(
                """SELECT g.* FROM gap g JOIN peer p USING (public_key)
                   WHERE p.client_id = ? AND g.end > ? AND g.start < ? ORDER BY g.start""",
                (first["client_id"], start, end),
            )
            uncertain = []
            for gap in gaps:
                included = gap["start"] >= start and gap["end"] <= end
                self._mark(series, resolution, start, end, gap["start"], gap["end"], gap["reason"])
                flags.add(gap["reason"])
                if included:
                    for direction in totals:
                        totals[direction] += gap[direction]
                uncertain.append({
                    "start": gap["start"], "end": gap["end"], "reason": gap["reason"],
                    "rx": gap["rx"], "tx": gap["tx"], "included_in_total": included,
                })

            if end > last["seen"]:
                reason = "peer_missing" if last["missing"] else "poll_gap"
                self._mark(series, resolution, start, end, last["seen"], end, reason)
                flags.add(reason)
            return {
                "client_id": first["client_id"], "public_key": key,
                "accounting_started_at": known_since,
                "initial": {"rx": first["initial_rx"], "tx": first["initial_tx"]},
                "last_sample_at": last["seen"],
                "requested_start": requested_start, "start": start, "end": end,
                "complete": not flags, "flags": sorted(flags),
                "totals": totals, "resolution": resolution,
                "series": [dict(point, flags=sorted(point["flags"])) for point in series.values()],
                "uncertain_intervals": uncertain,
            }

    @staticmethod
    def _mark(series, resolution, start, end, gap_start, gap_end, reason):
        first = max(start, gap_start) // resolution * resolution
        for bucket in range(first, min(end, gap_end), resolution):
            series[bucket]["flags"].add(reason)

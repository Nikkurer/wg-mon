package main

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

const (
	minute int64 = 60
	hour         = 3600
	day          = 86400
)

var errWrongSource = errors.New("state database belongs to a different interface or server key")

type counters struct {
	RX int64 `json:"rx"`
	TX int64 `json:"tx"`
}

type snapshot struct {
	name, key string
	peers     map[string]counters
}

type store struct {
	db       *sql.DB
	interval int64
}

func openStore(ctx context.Context, path string, interval int64) (*store, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	uri := url.URL{Scheme: "file", Path: absolute, RawQuery: "_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)&_txlock=immediate"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	if _, err = db.ExecContext(ctx, "PRAGMA journal_mode=WAL"); err == nil {
		_, err = db.ExecContext(ctx, schema)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &store{db, interval}, nil
}

type sourceState struct {
	name, key              string
	attempted              int64
	available, interrupted bool
}

func loadSource(ctx context.Context, tx *sql.Tx) (sourceState, error) {
	var s sourceState
	err := tx.QueryRowContext(ctx, "SELECT name, public_key, attempted, available, interrupted FROM source").
		Scan(&s.name, &s.key, &s.attempted, &s.available, &s.interrupted)
	return s, err
}

type peer struct {
	key, id          string
	first, seen      int64
	initial, current counters
	missing          bool
}

const peerColumns = "public_key, client_id, first_seen, initial_rx, initial_tx, seen, rx, tx, missing"

func scanPeer(row interface{ Scan(...any) error }) (peer, error) {
	var p peer
	err := row.Scan(&p.key, &p.id, &p.first, &p.initial.RX, &p.initial.TX, &p.seen, &p.current.RX, &p.current.TX, &p.missing)
	return p, err
}

func loadPeers(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]peer, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+peerColumns+" FROM peer "+query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var peers []peer
	for rows.Next() {
		p, err := scanPeer(rows)
		if err != nil {
			return nil, err
		}
		peers = append(peers, p)
	}
	return peers, rows.Err()
}

func (s *store) record(ctx context.Context, at int64, snap snapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	previous, err := loadSource(ctx, tx)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if exists && at <= previous.attempted {
		return nil
	}
	wrongSource := exists && ((snap.name != "" && snap.name != previous.name) ||
		(snap.key != "" && snap.key != previous.key))
	if snap.peers == nil || wrongSource {
		if !exists {
			return nil
		}
		if _, err := tx.ExecContext(ctx, "UPDATE source SET attempted=?, available=0, interrupted=1", at); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		if wrongSource {
			return errWrongSource
		}
		return nil
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, "INSERT INTO source VALUES (1, ?, ?, ?, 1, 0)", snap.name, snap.key, at); err != nil {
			return err
		}
	}
	peers, err := loadPeers(ctx, tx, "")
	if err != nil {
		return err
	}
	known := make(map[string]bool, len(peers))
	for _, p := range peers {
		current, found := snap.peers[p.key]
		if !found {
			if !p.missing {
				if _, err := tx.ExecContext(ctx, "UPDATE peer SET missing=1 WHERE public_key=?", p.key); err != nil {
					return err
				}
			}
			continue
		}
		known[p.key] = true
		if err := s.recordPeer(ctx, tx, at, previous.interrupted, p, current); err != nil {
			return err
		}
	}
	for key, current := range snap.peers {
		if known[key] {
			continue
		}
		id, err := uuid.NewRandom()
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO peer VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)",
			key, id.String(), at, current.RX, current.TX, at, current.RX, current.TX); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE source SET attempted=?, available=1, interrupted=0", at); err != nil {
		return err
	}
	return tx.Commit()
}

func insertGap(ctx context.Context, tx *sql.Tx, key string, start, end int64, reason string, c counters) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO gap VALUES (?, ?, ?, ?, ?, ?)", key, start, end, reason, c.RX, c.TX)
	return err
}

func (s *store) recordPeer(ctx context.Context, tx *sql.Tx, at int64, interrupted bool, p peer, current counters) error {
	delta := counters{current.RX - p.current.RX, current.TX - p.current.TX}
	var err error
	switch {
	case delta.RX < 0 || delta.TX < 0:
		err = insertGap(ctx, tx, p.key, p.seen, at, "counter_reset", current)
	case p.missing:
		err = insertGap(ctx, tx, p.key, p.seen, at, "peer_missing", counters{})
	case interrupted || at-p.seen > s.interval+s.interval/2:
		err = insertGap(ctx, tx, p.key, p.seen, at, "poll_gap", delta)
	default:
		bucket := (at - 1) / minute * minute
		_, err = tx.ExecContext(ctx, `INSERT INTO traffic VALUES (?, ?, ?, ?, ?)
   ON CONFLICT DO UPDATE SET rx=rx+excluded.rx, tx=tx+excluded.tx`, p.key, minute, bucket, delta.RX, delta.TX)
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE peer SET seen=?, rx=?, tx=?, missing=0 WHERE public_key=?", at, current.RX, current.TX, p.key)
	return err
}

func (s *store) compact(ctx context.Context, now int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := rollUp(ctx, tx, minute, hour, (now-7*day)/hour*hour); err != nil {
		return err
	}
	if err := rollUp(ctx, tx, hour, day, (now-90*day)/day*day); err != nil {
		return err
	}
	return tx.Commit()
}

func rollUp(ctx context.Context, tx *sql.Tx, source, target, cutoff int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO traffic
  SELECT public_key, ?, start / ? * ?, sum(rx), sum(tx)
  FROM traffic WHERE resolution=? AND start<? GROUP BY public_key, start / ?
  ON CONFLICT DO UPDATE SET rx=rx+excluded.rx, tx=tx+excluded.tx`, target, target, target, source, cutoff, target)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM traffic WHERE resolution=? AND start<?", source, cutoff)
	return err
}

func (s *store) rotate(ctx context.Context, oldKey, newKey string) (string, error) {
	if oldKey == "" || newKey == "" || oldKey == newKey {
		return "", errors.New("rotation requires two distinct public keys")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	old, err := scanPeer(tx.QueryRowContext(ctx, "SELECT "+peerColumns+" FROM peer WHERE public_key=?", oldKey))
	if err != nil {
		return "", fmt.Errorf("load old key: %w", err)
	}
	next, err := scanPeer(tx.QueryRowContext(ctx, "SELECT "+peerColumns+" FROM peer WHERE public_key=?", newKey))
	if err != nil {
		return "", fmt.Errorf("load new key: %w", err)
	}
	if old.id == next.id {
		return old.id, nil
	}
	var lastOld, firstNew int64
	err = tx.QueryRowContext(ctx, `SELECT
  (SELECT max(seen) FROM peer WHERE client_id=?),
  (SELECT min(first_seen) FROM peer WHERE client_id=?)`, old.id, next.id).Scan(&lastOld, &firstNew)
	if err != nil {
		return "", err
	}
	if lastOld != old.seen || firstNew != next.first || lastOld >= firstNew || !old.missing {
		return "", errors.New("rotation requires non-overlapping observations and an absent old key")
	}
	if _, err := tx.ExecContext(ctx, "UPDATE peer SET client_id=? WHERE client_id=?", old.id, next.id); err != nil {
		return "", err
	}
	if err := insertGap(ctx, tx, oldKey, old.seen, next.first, "rotation", next.initial); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return old.id, nil
}

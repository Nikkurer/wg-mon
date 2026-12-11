package main

import (
	"context"
	"database/sql"
	"errors"
	"slices"
)

var periods = map[string]int64{"24h": day, "7d": 7 * day, "30d": 30 * day, "all": 0}
var errHourlyRetention = errors.New("hourly series is retained for 90 days; request day resolution")

type point struct {
	Start int64    `json:"start"`
	RX    *int64   `json:"rx"`
	TX    *int64   `json:"tx"`
	Flags []string `json:"flags"`
}

type gap struct {
	Start  int64  `json:"start"`
	End    int64  `json:"end"`
	Reason string `json:"reason"`
	counters
	Included bool `json:"included_in_total"`
}

type report struct {
	ClientID          string   `json:"client_id"`
	PublicKey         string   `json:"public_key"`
	AccountingStarted int64    `json:"accounting_started_at"`
	Initial           counters `json:"initial"`
	LastSample        int64    `json:"last_sample_at"`
	RequestedStart    int64    `json:"requested_start"`
	Start             int64    `json:"start"`
	End               int64    `json:"end"`
	Complete          bool     `json:"complete"`
	Flags             []string `json:"flags"`
	Totals            counters `json:"totals"`
	Resolution        int64    `json:"resolution"`
	Series            []point  `json:"series"`
	Gaps              []gap    `json:"uncertain_intervals"`
}

func (s *store) report(ctx context.Context, key string, window, resolution, now int64) (*report, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	peers, err := loadPeers(ctx, tx, `WHERE client_id=(
  SELECT client_id FROM peer WHERE public_key=?) ORDER BY first_seen, public_key`, key)
	if err != nil || len(peers) == 0 {
		return nil, err
	}
	first, last := peers[0], peers[0]
	for _, p := range peers {
		if p.seen > last.seen {
			last = p
		}
	}
	source, err := loadSource(ctx, tx)
	if err != nil {
		return nil, err
	}
	end := max(now, source.attempted)
	if source.available && now-source.attempted <= s.interval+s.interval/2 {
		end = source.attempted
	}
	requested := first.first
	if window > 0 {
		requested = end - window
	}
	start := max(first.first, requested)
	if resolution == hour && start < (now-90*day)/day*day {
		return nil, errHourlyRetention
	}
	r := &report{
		ClientID: first.id, PublicKey: key, AccountingStarted: first.first, Initial: first.initial,
		LastSample: last.seen, RequestedStart: requested, Start: start, End: end, Resolution: resolution,
		Flags: []string{}, Series: []point{}, Gaps: []gap{},
	}
	for bucket := start / resolution * resolution; bucket < end; bucket += resolution {
		r.Series = append(r.Series, point{Start: bucket, Flags: []string{}})
	}
	if requested < first.first {
		r.addFlag("before_accounting")
		if len(r.Series) > 0 && first.first%resolution != 0 {
			r.Series[0].addFlag("before_accounting")
		}
	}
	if err := r.readTraffic(ctx, tx); err != nil {
		return nil, err
	}
	if err := r.readGaps(ctx, tx); err != nil {
		return nil, err
	}
	if end > last.seen {
		reason := "poll_gap"
		if last.missing {
			reason = "peer_missing"
		}
		r.mark(last.seen, end, reason)
	}
	r.Complete = len(r.Flags) == 0
	slices.Sort(r.Flags)
	for i := range r.Series {
		slices.Sort(r.Series[i].Flags)
	}
	return r, nil
}

func (r *report) addFlag(reason string) {
	if !slices.Contains(r.Flags, reason) {
		r.Flags = append(r.Flags, reason)
	}
}

func (p *point) addFlag(reason string) {
	if !slices.Contains(p.Flags, reason) {
		p.Flags = append(p.Flags, reason)
	}
}

func (r *report) mark(start, end int64, reason string) {
	r.addFlag(reason)
	for t := max(r.Start, start) / r.Resolution * r.Resolution; t < min(r.End, end); t += r.Resolution {
		r.seriesPoint(t).addFlag(reason)
	}
}

func (r *report) seriesPoint(at int64) *point {
	return &r.Series[at/r.Resolution-r.Start/r.Resolution]
}

func (r *report) readTraffic(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT t.start,t.rx,t.tx FROM traffic t JOIN peer p USING (public_key)
  WHERE p.client_id=? AND t.start<? AND t.start+t.resolution>?`, r.ClientID, r.End, r.Start)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var at int64
		var delta counters
		if err := rows.Scan(&at, &delta.RX, &delta.TX); err != nil {
			return err
		}
		p := r.seriesPoint(max(at, r.Start))
		if at < r.RequestedStart && r.RequestedStart > r.AccountingStarted {
			r.addFlag("partial_bucket")
			p.addFlag("partial_bucket")
			continue
		}
		r.Totals.RX += delta.RX
		r.Totals.TX += delta.TX
		if p.RX != nil {
			delta.RX += *p.RX
			delta.TX += *p.TX
		}
		p.RX, p.TX = &delta.RX, &delta.TX
	}
	return rows.Err()
}

func (r *report) readGaps(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT g.start,g.end,g.reason,g.rx,g.tx FROM gap g JOIN peer p USING (public_key)
  WHERE p.client_id=? AND g.end>? AND g.start<? ORDER BY g.start`, r.ClientID, r.Start, r.End)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var g gap
		if err := rows.Scan(&g.Start, &g.End, &g.Reason, &g.RX, &g.TX); err != nil {
			return err
		}
		r.mark(g.Start, g.End, g.Reason)
		g.Included = g.Start >= r.Start && g.End <= r.End
		if g.Included {
			r.Totals.RX += g.RX
			r.Totals.TX += g.TX
		}
		r.Gaps = append(r.Gaps, g)
	}
	return rows.Err()
}

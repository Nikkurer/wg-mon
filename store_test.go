package main

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
)

const start = 20000 * day

func TestAccounting(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "traffic.sqlite3")
	open := func() *store {
		t.Helper()
		s, err := openStore(ctx, path, minute)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.db.Close() })
		return s
	}
	s := open()
	record := func(offset int64, peers map[string]counters) {
		t.Helper()
		if err := s.record(ctx, start+offset, snapshot{"wg0", "server", peers}); err != nil {
			t.Fatal(err)
		}
	}
	report := func(offset int64, key string, window, resolution int64) *report {
		t.Helper()
		r, err := s.report(ctx, key, window, resolution, start+offset)
		if err != nil || r == nil {
			t.Fatalf("report: %v, %v", r, err)
		}
		return r
	}
	record(0, map[string]counters{"old": {120, 50}})
	record(60, map[string]counters{"old": {150, 52}})
	s.db.Close()
	s = open()
	record(60, map[string]counters{"old": {150, 52}})
	record(120, map[string]counters{"old": {152, 71}})
	r := report(120, "old", 0, hour)
	if r.Initial != (counters{120, 50}) || r.Totals != (counters{32, 21}) || !r.Complete {
		t.Fatalf("restart or duplicate changed accounting: %+v", r)
	}
	record(180, nil)
	record(240, map[string]counters{"old": {182, 91}})
	record(300, map[string]counters{"old": {3, 5}})
	record(360, map[string]counters{"new": {7, 8}})
	record(420, map[string]counters{"new": {27, 38}})
	for range 2 {
		id, err := s.rotate(ctx, "old", "new")
		if err != nil || id != r.ClientID {
			t.Fatalf("rotation: %q, %v", id, err)
		}
	}
	for _, offset := range []int64{420, 8 * day, 8 * day, 92 * day, 92 * day} {
		if err := s.compact(ctx, start+offset); err != nil {
			t.Fatal(err)
		}
		got := report(offset, "new", 0, day)
		if got.ClientID != r.ClientID || got.Totals != (counters{92, 84}) ||
			got.Complete || len(got.Gaps) != 3 || !slices.Contains(got.Series[0].Flags, "poll_gap") ||
			got.Series[0].RX == nil || *got.Series[0].RX != 52 {
			t.Fatalf("incorrect report after rotation or compaction at %d: totals %+v, gaps %+v", offset, got.Totals, got.Gaps)
		}
	}
}

func TestGapAcrossPeriodBoundary(t *testing.T) {
	ctx := context.Background()
	s, err := openStore(ctx, filepath.Join(t.TempDir(), "traffic.sqlite3"), minute)
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	for _, sample := range []struct{ at, bytes int64 }{{start, 100}, {start + day + 60, 200}} {
		if err := s.record(ctx, sample.at, snapshot{"wg0", "server", map[string]counters{"peer": {sample.bytes, sample.bytes}}}); err != nil {
			t.Fatal(err)
		}
	}
	r, err := s.report(ctx, "peer", day, hour, start+day+60)
	if err != nil {
		t.Fatal(err)
	}
	if r.Totals != (counters{}) || len(r.Gaps) != 1 || r.Gaps[0].Included || r.Series[0].RX != nil {
		t.Fatalf("uncertain traffic was assigned to the requested window: %+v", r.Gaps)
	}
}

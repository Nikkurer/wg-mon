package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const defaultAdminSocket = "/run/wg-admin/wg-admin.sock"

type adminClient struct{ http *http.Client }

func newAdminClient(path string) adminClient {
	dialer := &net.Dialer{}
	return adminClient{&http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dialer.DialContext(ctx, "unix", path) },
		},
	}}
}

func (a adminClient) read(ctx context.Context) (snapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/interface/status", nil)
	if err != nil {
		return snapshot{}, err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return snapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return snapshot{}, fmt.Errorf("wg-admin returned HTTP %d", resp.StatusCode)
	}
	var body struct {
		Status string
		Data   struct {
			Name  string
			Key   string `json:"public_key"`
			State string
			Peers []struct {
				Key string `json:"public_key"`
				RX  *int64 `json:"transfer_rx"`
				TX  *int64 `json:"transfer_tx"`
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return snapshot{}, err
	}
	data := body.Data
	if body.Status != "ok" || data.Name == "" {
		return snapshot{}, errors.New("invalid wg-admin snapshot")
	}
	snap := snapshot{name: data.Name, key: data.Key}
	if data.State == "DOWN" {
		return snap, nil
	}
	if data.State != "UP" || data.Key == "" {
		return snapshot{}, errors.New("wg-admin did not return live interface counters")
	}
	snap.peers = make(map[string]counters, len(data.Peers))
	for _, p := range data.Peers {
		_, duplicate := snap.peers[p.Key]
		if duplicate || p.Key == "" || p.RX == nil || p.TX == nil || *p.RX < 0 || *p.TX < 0 {
			return snapshot{}, errors.New("wg-admin returned invalid peer counters")
		}
		snap.peers[p.Key] = counters{*p.RX, *p.TX}
	}
	return snap, nil
}

func (s *store) collect(ctx context.Context, admin adminClient) {
	var nextCompact time.Time
	previousStatus := ""
	for ctx.Err() == nil {
		started := time.Now()
		snap, readErr := admin.read(ctx)
		if ctx.Err() != nil {
			return
		}
		now := time.Now().Unix()
		status := "available"
		if readErr != nil {
			status = readErr.Error()
		} else if snap.peers == nil {
			status = "interface down"
		}
		if err := s.record(ctx, now, snap); err != nil {
			status = err.Error()
		}
		if status != previousStatus {
			log.Printf("Interface counters: %s", status)
			previousStatus = status
		}
		if !started.Before(nextCompact) {
			if err := s.compact(ctx, now); err != nil {
				log.Printf("Compact traffic: %v", err)
			} else {
				nextCompact = started.Add(time.Hour)
			}
		}
		timer := time.NewTimer(time.Until(started.Add(time.Duration(s.interval) * time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("Write report: %v", err)
	}
}

func (s *store) handleReport(w http.ResponseWriter, r *http.Request) {
	fail := func(code int, message string) { writeJSON(w, code, map[string]string{"error": message}) }
	if r.URL.Path != "/v1/traffic" {
		fail(404, "not_found")
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		fail(405, "method_not_allowed")
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || strings.Count(r.URL.RawQuery, "&") > 2 || len(q["public_key"]) != 1 ||
		q.Get("public_key") == "" || len(q["period"]) > 1 || len(q["bucket"]) > 1 {
		fail(400, "invalid_request")
		return
	}
	period := q.Get("period")
	if !q.Has("period") {
		period = "24h"
	}
	window, ok := periods[period]
	bucket := q.Get("bucket")
	if !q.Has("bucket") {
		bucket = "hour"
		if period == "all" || period == "30d" {
			bucket = "day"
		}
	}
	resolution := map[string]int64{"hour": hour, "day": day}[bucket]
	if !ok || resolution == 0 {
		fail(400, "invalid_request")
		return
	}
	result, err := s.report(r.Context(), q.Get("public_key"), window, resolution, time.Now().Unix())
	switch {
	case errors.Is(err, errHourlyRetention):
		fail(400, "invalid_request")
	case err != nil:
		log.Printf("Read traffic report: %v", err)
		fail(503, "storage_unavailable")
	case result == nil:
		fail(404, "peer_not_observed")
	default:
		writeJSON(w, 200, result)
	}
}

func serve(ctx context.Context, s *store, admin adminClient, path, dbPath string) error {
	lockPath := strings.TrimSuffix(dbPath, filepath.Ext(dbPath)) + ".lock"
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock collector state: %w", err)
	}
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSocket != 0 {
		conn, dialErr := net.DialTimeout("unix", path, time.Second)
		if dialErr == nil {
			conn.Close()
			return errors.New("reporting socket already has a listener")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return dialErr
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(path, 0660); err != nil {
		return err
	}
	server := &http.Server{
		Handler: http.HandlerFunc(s.handleReport), ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	collected := make(chan struct{})
	go func() { defer close(collected); s.collect(ctx, admin) }()
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err = <-served:
	case <-ctx.Done():
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if shutdownErr := server.Shutdown(shutdown); shutdownErr != nil {
		server.Close()
		if err == nil {
			err = shutdownErr
		}
	}
	<-collected
	return err
}

func run(ctx context.Context, args []string) error {
	global := flag.NewFlagSet("wg-mon", flag.ContinueOnError)
	dbPath := global.String("db", "/var/lib/wg-mon/traffic.sqlite3", "SQLite database")
	global.Usage = func() {
		fmt.Fprintln(global.Output(), "Usage: wg-mon [--db PATH] {serve|checkpoint|confirm-rotation} [options]")
		global.PrintDefaults()
	}
	if err := global.Parse(args); err != nil {
		return err
	}
	if global.NArg() == 0 {
		global.Usage()
		return errors.New("command required")
	}
	command := global.Arg(0)
	options := flag.NewFlagSet(command, flag.ContinueOnError)
	interval := int64(60)
	adminPath := defaultAdminSocket
	socketPath := "/run/wg-mon/wg-mon.sock"
	switch command {
	case "serve":
		options.StringVar(&socketPath, "socket", socketPath, "reporting Unix socket")
		fallthrough
	case "checkpoint":
		options.StringVar(&adminPath, "admin-socket", adminPath, "wg-admin Unix socket")
		options.Int64Var(&interval, "interval", interval, "polling interval in seconds")
	case "confirm-rotation":
		options.Usage = func() { fmt.Fprintln(options.Output(), "Usage: wg-mon confirm-rotation OLD_KEY NEW_KEY") }
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	if err := options.Parse(global.Args()[1:]); err != nil {
		return err
	}
	required := 0
	if command == "confirm-rotation" {
		required = 2
	}
	if options.NArg() != required {
		options.Usage()
		return errors.New("unexpected number of arguments")
	}
	if interval < 1 || interval > int64((1<<63-1)/time.Second) {
		return errors.New("invalid polling interval")
	}
	s, err := openStore(ctx, *dbPath, interval)
	if err != nil {
		return err
	}
	defer s.db.Close()
	admin := newAdminClient(adminPath)
	defer admin.http.CloseIdleConnections()
	switch command {
	case "serve":
		return serve(ctx, s, admin, socketPath, *dbPath)
	case "checkpoint":
		snap, err := admin.read(ctx)
		if err != nil {
			return err
		}
		if snap.peers == nil {
			return errors.New("interface is down")
		}
		return s.record(ctx, time.Now().Unix(), snap)
	default:
		id, err := s.rotate(ctx, options.Arg(0), options.Arg(1))
		if err == nil {
			fmt.Println(id)
		}
		return err
	}
}

func main() {
	syscall.Umask(0077)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Fatal(err)
	}
}

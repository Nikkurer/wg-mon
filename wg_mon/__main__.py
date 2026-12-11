"""Run the collector and reporting API, or confirm a key rotation."""

import argparse
from contextlib import closing
import fcntl
import http.client
from http.server import BaseHTTPRequestHandler
import json
import logging
import os
from pathlib import Path
import signal
from socketserver import ThreadingUnixStreamServer
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlsplit

from .store import DAY, HOUR, PERIODS, Store
from .unix_http import UnixHTTPConnection

LOG = logging.getLogger("wg-mon")


def read_interface(path):
    with closing(UnixHTTPConnection(path)) as conn:
        conn.request("GET", "/interface/status")
        with conn.getresponse() as response:
            if response.status != 200:
                raise ValueError(f"wg-admin returned HTTP {response.status}")
            status = json.load(response)
    if status["status"] != "ok":
        raise ValueError("wg-admin did not return a successful snapshot")
    data = status["data"]
    name, server_key = data["name"], data["public_key"]
    if not isinstance(name, str) or not isinstance(server_key, str):
        raise ValueError("wg-admin returned invalid interface identifiers")
    if data["state"] == "DOWN":
        return name, server_key, None
    if data["state"] != "UP" or not name or not server_key:
        raise ValueError("wg-admin did not return live interface counters")
    raw_peers = data["peers"]
    if raw_peers is None:
        raw_peers = []
    if not isinstance(raw_peers, list):
        raise ValueError("wg-admin returned an invalid peer list")
    peers = {}
    for peer in raw_peers:
        key, rx, tx = peer["public_key"], peer["transfer_rx"], peer["transfer_tx"]
        if (not isinstance(key, str) or not key or key in peers
            or any(type(value) is not int or not 0 <= value < 2**63 for value in (rx, tx))):
            raise ValueError("wg-admin returned invalid peer counters")
        peers[key] = rx, tx
    return name, server_key, peers


def collect(store, admin_socket, stop):
    next_compact = 0
    source_available = None
    while not stop.is_set():
        started = time.monotonic()
        try:
            interface = read_interface(admin_socket)
        except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError) as error:
            if source_available is not False:
                LOG.warning("wg-admin snapshot unavailable: %s", error)
            interface = None
        now = int(time.time())
        try:
            accepted = store.record(now, interface)
            available = interface is not None and interface[2] is not None and accepted is not False
            if available != source_available:
                LOG.info("Interface counters %s", "available" if available else "unavailable")
                if accepted is False:
                    LOG.error("State database belongs to a different interface or server key")
                source_available = available
            if started >= next_compact:
                store.compact(now)
                next_compact = started + HOUR
        except sqlite3.Error:
            LOG.exception("Could not save traffic snapshot")
        stop.wait(max(0, store.interval - (time.monotonic() - started)))


class APIHandler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(10)
        super().setup()

    def address_string(self):
        return "unix"

    def log_message(self, format, *args):
        # Query strings contain peer identifiers.
        pass

    def send_json(self, code, body):
        data = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path != "/v1/traffic":
            self.send_json(404, {"error": "not_found"})
            return
        try:
            query = parse_qs(url.query, keep_blank_values=True, max_num_fields=3)
            key, = query["public_key"]
            period, = query.get("period", ["24h"])
            bucket, = query.get("bucket", ["day" if period in ("30d", "all") else "hour"])
            if not key or period not in PERIODS:
                raise ValueError("public_key and a valid period are required")
            resolution = {"hour": HOUR, "day": DAY}[bucket]
            report = self.server.store.report(key, period, resolution, int(time.time()))
        except (KeyError, ValueError):
            self.send_json(400, {"error": "invalid_request",
                                 "detail": "Specify public_key, period (24h, 7d, 30d, all) "
                                           "and bucket (hour or day). Use day for older data."})
            return
        except sqlite3.Error:
            LOG.exception("Could not read traffic report")
            self.send_json(503, {"error": "storage_unavailable"})
            return
        if report is None:
            self.send_json(404, {"error": "peer_not_observed"})
            return
        self.send_json(200, report)


def serve(args, store):
    stop = threading.Event()
    lock_path = Path(args.db).with_suffix(".lock")
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("A collector already uses this state database")
        socket_path = Path(args.socket)
        if socket_path.is_socket():
            try:
                with closing(UnixHTTPConnection(socket_path, timeout=1)) as conn:
                    conn.connect()
            except ConnectionRefusedError:
                socket_path.unlink()
            else:
                raise SystemExit("Reporting socket already has a listener")
        with ThreadingUnixStreamServer(args.socket, APIHandler) as server:
            server.store = store
            os.chmod(socket_path, 0o660)
            worker = threading.Thread(
                target=collect, args=(store, args.admin_socket, stop), name="collector"
            )
            server.timeout = 0.5
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda *_: stop.set())
            worker.start()
            try:
                while not stop.is_set() and worker.is_alive():
                    server.handle_request()
            finally:
                stop.set()
                worker.join()
                socket_path.unlink(missing_ok=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="/var/lib/wg-mon/traffic.sqlite3")
    commands = parser.add_subparsers(dest="command", required=True)
    service = commands.add_parser("serve")
    service.add_argument("--socket", default="/run/wg-mon/wg-mon.sock")
    service.add_argument("--admin-socket", default="/run/wg-admin/wg-admin.sock")
    service.add_argument("--interval", type=int, default=60)
    checkpoint = commands.add_parser("checkpoint")
    checkpoint.add_argument("--admin-socket", default="/run/wg-admin/wg-admin.sock")
    checkpoint.add_argument("--interval", type=int, default=60)
    rotation = commands.add_parser("confirm-rotation")
    rotation.add_argument("old_key")
    rotation.add_argument("new_key")
    args = parser.parse_args()
    if getattr(args, "interval", 60) < 1:
        parser.error("--interval must be positive")
    os.umask(0o077)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    store = Store(args.db, interval=getattr(args, "interval", 60))
    if args.command == "serve":
        return serve(args, store)
    if args.command == "checkpoint":
        try:
            interface = read_interface(args.admin_socket)
            if interface[2] is None:
                raise ValueError("interface is down")
            if store.record(int(time.time()), interface) is False:
                raise ValueError("state database belongs to a different interface or server key")
        except (OSError, http.client.HTTPException, ValueError, TypeError, KeyError, sqlite3.Error) as error:
            parser.error(f"checkpoint failed: {error}")
        return 0
    try:
        print(store.confirm_rotation(args.old_key, args.new_key))
    except ValueError as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

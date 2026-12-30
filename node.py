"""A three-node logical-clock service, using only the Python standard library."""
import copy
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = {address.rsplit(":", 1)[0]: address
         for address in os.environ["PEERS"].split(",") if address}
HOST = os.environ.get("LISTEN_HOST", "0.0.0.0")
PORT = int(os.environ.get("LISTEN_PORT", "8000"))


def before(x, y):
    names = x.keys() | y.keys()
    return (all(x.get(n, 0) <= y.get(n, 0) for n in names)
            and any(x.get(n, 0) < y.get(n, 0) for n in names))


class Node:
    def __init__(self):
        self.lock = threading.RLock()
        self.lamport = 0
        self.vc = {}
        self.messages = []
        self.seen = defaultdict(int)
        self.pending = []
        self.store = defaultdict(list)
        self.write_counters = defaultdict(int)
        self.balance = 1000
        self.snapshots = {}
        self.seq = 0
        self.received = set()
        self.channels = {peer: queue.Queue() for peer in PEERS}
        for peer, address in PEERS.items():
            threading.Thread(target=self._send, args=(peer, address),
                             daemon=True).start()

    def _send(self, peer, address):
        """One reliable FIFO channel per peer, independent of other peers."""
        outbox = self.channels[peer]
        while True:
            payload = outbox.get()
            request = urllib.request.Request(
                f"http://{address}/internal", json.dumps(payload).encode(),
                {"Content-Type": "application/json"}, method="POST")
            while True:
                try:
                    with urllib.request.urlopen(request, timeout=0.6) as response:
                        if response.status == 200:
                            break
                except (OSError, urllib.error.URLError):
                    pass
                time.sleep(0.08)
            outbox.task_done()

    def _enqueue(self, peer, kind, data):
        # Caller holds the state lock. Queue insertion orders all channel events.
        self.seq += 1
        self.channels[peer].put({"id": f"{NODE_ID}:{self.seq}", "source": NODE_ID,
                                 "kind": kind, "data": copy.deepcopy(data)})

    def _broadcast(self, kind, data):
        for peer in PEERS:
            self._enqueue(peer, kind, data)

    def say(self, text):
        if not isinstance(text, str):
            raise ValueError("chat text must be a string")
        with self.lock:
            self.lamport += 1
            self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
            msg = {"text": text, "from": NODE_ID, "lamport": self.lamport,
                   "vc": dict(self.vc)}
            msg["seen"] = dict(self.seen)
            self.messages.append(msg)
            self.seen[NODE_ID] += 1
            self._broadcast("chat", msg)
            self._drain_pending()
            return copy.deepcopy(msg)

    def receive(self, envelope):
        with self.lock:
            event_id = envelope["id"]
            if event_id in self.received:
                return
            self._receive_event(envelope)
            self.received.add(event_id)

    def _receive_event(self, envelope):
        if envelope["kind"] == "chat":
            self.pending.append(envelope["data"])
            self._drain_pending()
        elif envelope["kind"] == "version":
            data = envelope["data"]
            self._merge_version(data["key"], data["version"])
        elif envelope["kind"] == "transfer":
            amount = envelope["data"]["amount"]
            source = envelope["source"]
            self._accept_transfer(source, amount)
        elif envelope["kind"] == "marker":
            self._marker(envelope["data"]["id"], envelope["source"])
        else:
            raise ValueError("unknown internal event")

    def _ready(self, msg):
        return all(self.seen[name] >= count for name, count in msg["seen"].items())

    def _deliver(self, msg):
        self.lamport = max(self.lamport, msg["lamport"]) + 1
        for name, count in msg["vc"].items():
            self.vc[name] = max(count, self.vc.get(name, 0))
        self.vc[NODE_ID] = self.vc.get(NODE_ID, 0) + 1
        self.messages.append(msg)
        self.seen[msg["from"]] += 1

    def _drain_pending(self):
        # A newly delivered prerequisite can unlock multiple waiting messages.
        while True:
            for i, msg in enumerate(self.pending):
                if self._ready(msg):
                    self.pending.pop(i)
                    self._deliver(msg)
                    break
            else:
                return


    def _merge_version(self, key, version):
        clock = version["vc"]
        self.write_counters[key] = max(self.write_counters[key], clock.get(NODE_ID, 0))
        current = self.store[key]
        # Reject a duplicate or a version dominated by a known newer version.
        if any(v["vc"] == clock or before(clock, v["vc"]) for v in current):
            return
        self.store[key] = [v for v in current if not before(v["vc"], clock)]
        self.store[key].append(version)

    def put(self, key, value, context):
        if (not isinstance(context, dict)
                or any(type(count) is not int or count < 0 for count in context.values())):
            raise ValueError("context must be a vector of nonnegative integers")
        with self.lock:
            clock = {name: count for name, count in context.items() if count}
            counter = max(clock.get(NODE_ID, 0), self.write_counters[key]) + 1
            clock[NODE_ID] = counter
            self.write_counters[key] = counter
            version = {"value": value, "vc": clock}
            self._merge_version(key, version)
            self._broadcast("version", {"key": key, "version": version})
            return copy.deepcopy(version)

    def get(self, key):
        with self.lock:
            return copy.deepcopy(self.store.get(key, []))


    def transfer(self, target, amount):
        if target not in PEERS or type(amount) is not int or amount <= 0:
            raise ValueError("invalid transfer")
        with self.lock:
            self.balance -= amount
            self._enqueue(target, "transfer", {"amount": amount})
            return {"ok": True}

    def _accept_transfer(self, source, amount):
        # Record incoming money only on channels whose marker has not arrived.
        for snap in self.snapshots.values():
            if source in snap["open"]:
                snap["in_flight"][source].append(amount)
        self.balance += amount

    def _record_snapshot(self, sid):
        self.snapshots[sid] = {
            "balance": self.balance,
            "in_flight": {peer: [] for peer in PEERS},
            "open": set(PEERS),
        }
        # Enqueue all markers before unlocking: later transfers cannot overtake them.
        self._broadcast("marker", {"id": sid})

    def snapshot(self):
        with self.lock:
            sid = uuid.uuid4().hex
            self._record_snapshot(sid)
            return sid

    def _marker(self, sid, source):
        if sid not in self.snapshots:
            self._record_snapshot(sid)
        self.snapshots[sid]["open"].discard(source)

    def snapshot_result(self, sid):
        with self.lock:
            snap = self.snapshots.get(sid)
            if snap is None:
                return None
            return {"done": not snap["open"], "balance": snap["balance"],
                    "in_flight": copy.deepcopy(snap["in_flight"])}



NODE = Node()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass  # Sender will retry the same event ID if the reply was lost.

    def body(self):
        data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
        if not isinstance(data, dict):
            raise ValueError("JSON object required")
        return data

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with NODE.lock:
                result = {"messages": copy.deepcopy(NODE.messages)}
            return self.reply(200, result)
        if self.path == "/balance":
            with NODE.lock:
                balance = NODE.balance
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            result = NODE.snapshot_result(self.path[len("/snapshot/"):])
            return self.reply(200, result) if result is not None else self.reply(404, {"error": "unknown snapshot"})
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])
            return self.reply(200, {"versions": NODE.get(key)})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        try:
            if self.path == "/say":
                return self.reply(200, NODE.say(self.body()["text"]))
            if self.path == "/transfer":
                data = self.body()
                return self.reply(200, NODE.transfer(data["to"], data["amount"]))
            if self.path == "/snapshot":
                return self.reply(200, {"id": NODE.snapshot()})
            if self.path == "/internal":
                NODE.receive(self.body())
                return self.reply(200, {"ok": True})
            self.reply(404, {"error": "not implemented"})
        except (KeyError, ValueError, TypeError):
            self.reply(400, {"error": "invalid request"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            try:
                data = self.body()
                key = urllib.parse.unquote(self.path[4:])
                return self.reply(200, NODE.put(key, data["value"], data.get("context", {})))
            except (KeyError, ValueError, TypeError):
                return self.reply(400, {"error": "invalid request"})
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()

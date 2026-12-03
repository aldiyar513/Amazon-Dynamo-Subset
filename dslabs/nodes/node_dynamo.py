from dataclasses import dataclass, field
from typing import Any
import json
from dslabs.protocols import Message, Scheduler, Transport
from dslabs.vector_clock import increment_clock, compare_clocks, merge_clocks
from dslabs.hash_ring import build_ring,  select_replicas, select_fallback

@dataclass
class NodeDynamo:
    """
    Dynamo-inspired key-value store.
    """

    node_id: str
    peers: list[str]
    transport: Transport
    scheduler: Scheduler
    # Key-value store
    store: dict[str, Any] = field(default_factory=dict)
    # Append-only log of everything delivered, in delivery order
    log: list[tuple[str, Any]] = field(default_factory=list)

    # Number of distinct nodes required to confirm a write
    write_quorum: int = 2

    # Local counter used to create unique request IDs
    request_counter: int = 0

    # Request ID -> set of nodes that have acknowledged the write
    pending_writes: dict[str, set[str]] = field(default_factory=dict)
    hints: dict[str, dict[str, Any]] = field(default_factory=dict) 

    successful_writes: set[str] = field(default_factory=set)
    # write time outs 
    write_timeout_ms: int = 500 
    # read time outs
    read_timeout_ms: int = 500 
    
    timed_out_writes: set[str] = field(default_factory=set)
    timed_out_reads: set[str] = field(default_factory=set)

    # Reading Writes 
    read_quorum: int = 2
    pending_read_keys: dict[str, str] = field(default_factory=dict)
    pending_reads: dict[str, dict[str, Any]] = field(default_factory=dict)
    completed_reads: dict[str, list[tuple[Any, dict[str, int]]]] = field(default_factory=dict)

    storage_path: str | None = None

    known_members: set[str] = field(default_factory=set)

    gossip_interval_ms: int = 1000

    last_seen: dict[str, int] = field(default_factory=dict)
    suspected_nodes: set[str] = field(default_factory=set)
    failure_timeout_ms: int = 3000

    health_check_interval_ms: int = 1000
    clocks: dict[str, dict[str, int]] = field(default_factory=dict) 

    versions: dict[str, list[tuple[Any, dict[str, int]]]] = field(default_factory=dict) 
    replication_factor: int = 3
    issued_write_counters: dict[str, int] = field(default_factory=dict)

    sync_interval_ms: int = 2_000
    sync_peer_index: int = field(default=0, init=False)

    # Client-facing API
    def client_put(self, key: str, value: Any, context: list[dict[str, int]] | None = None) -> str:
        self.request_counter += 1
        request_id = f"{self.node_id}:{self.request_counter}"

        if context is None:
            base_clock = self.clocks.get(key, {}).copy()
        else:
            base_clock = merge_clocks(context)

        for _, sibling_clock in self.versions.get(key, []):
            base_clock[self.node_id] = max(
                base_clock.get(self.node_id, 0),
                sibling_clock.get(self.node_id, 0),
            )

        base_clock = base_clock.copy()
        base_clock[self.node_id] = max(
            base_clock.get(self.node_id, 0),
            self.issued_write_counters.get(key, 0),
        )
        new_clock = increment_clock(base_clock, self.node_id)
        self.issued_write_counters[key] = new_clock[self.node_id]
        new_clock = increment_clock(base_clock, self.node_id)
        self.receive_and_replicate(request_id, key, value, new_clock)
        return request_id

    def client_get(self, key: str) -> str:
        self.request_counter += 1
        request_id = f"{self.node_id}:{self.request_counter}"
        replicas = select_replicas(key, self.ring, self.replication_factor)

        responses = {}
        self.pending_reads[request_id] = responses

        if self.node_id in replicas:
            responses[self.node_id] = self.versions.get(key, []).copy()

        if len(responses) >= self.read_quorum:
            self.completed_reads[request_id] = self._merge_read_versions(responses)
            del self.pending_reads[request_id]
            return request_id

        self.pending_read_keys[request_id] = key
        self.scheduler.call_later(
            self.read_timeout_ms,
            lambda: self.on_read_timeout(request_id),
        )
        for peer in replicas:
            if peer != self.node_id:
                self.transport.send(peer, {
                    "type": "read",
                    "key": key,
                    "request_id": request_id,
                    "coordinator": self.node_id,
                })

        return request_id

    # Node internals
    def receive_and_replicate(self, request_id: str, key: str, value: Any, clock: dict[str, int]) -> None:
        used_fallbacks = set()
        # Write the Request then count it
        replicas = select_replicas(key, self.ring, self.replication_factor)
        self.pending_writes[request_id] = set()

        if self.node_id in replicas:
            self.receive(key, value, clock)
            self.pending_writes[request_id].add(self.node_id)
        self.scheduler.call_later(
                    self.write_timeout_ms,
                    lambda: self.on_write_timeout(request_id),
                )
                
        if len(self.pending_writes[request_id]) >= self.write_quorum:
            del self.pending_writes[request_id]
            self.successful_writes.add(request_id)
        for home in replicas:
            if home == self.node_id:
                continue

            recipient = home
            msg = {
                "type": "replicate",
                "key": key,
                "value": value,
                "request_id": request_id,
                "coordinator": self.node_id,
                "clock": clock,
            }

            if home in self.suspected_nodes:
                fallback = select_fallback(
                    key, self.ring, replicas, self.suspected_nodes | used_fallbacks
                )
                if fallback is None:
                    continue

                recipient = fallback
                msg["hint_for"] = home
                used_fallbacks.add(fallback)

            self.transport.send(recipient, msg)
    
    def on_sync_tick(self) -> None:
        peers = sorted({node_id for _, node_id in self.ring} - {self.node_id})

        if peers:
            peer = peers[self.sync_peer_index % len(peers)]
            self.sync_peer_index += 1

            summary = self._build_sync_summary(peer)
            if summary:
                self.transport.send(peer, {
                    "type": "sync_summary",
                    "summary": summary,
                })

        self.scheduler.call_later(self.sync_interval_ms, self.on_sync_tick)

    def _build_sync_summary(self, peer_id: str) -> dict[str, list[dict[str, int]]]:
        summary = {}

        for key, versions in self.versions.items():
            replicas = select_replicas(key, self.ring, self.replication_factor)
            if self.node_id in replicas and peer_id in replicas:
                summary[key] = [clock.copy() for _, clock in versions]

        return summary
    
    def sync_with(self, peer: str) -> None:
        self.transport.send(peer, {
            "type": "sync",
            "versions": self.versions,
        })

    def receive(self, key: str, value: Any, clock: dict[str, int]) -> None:
        siblings = self.versions.get(key, [])
        survivors: list[tuple[Any, dict[str, int]]] = []

        for sibling_value, sibling_clock in siblings:
            result = compare_clocks(clock, sibling_clock)

            if result in ("before", "equal"):
                return

            if result == "concurrent":
                survivors.append((sibling_value, sibling_clock))

            
        survivors.append((value, clock.copy()))
        self.versions[key] = survivors
        self.deliver(key, value, clock)
        
    def deliver(self, key: str, value: Any, clock: dict[str, int]) -> None:
        """Apply a message to this node: update the store, append to the log."""
        self.store[key] = value
        self.clocks[key] = clock.copy()
        self.log.append((key, value))
        self.save_store()

    def _find_read_repairs(self, responses, merged_versions):
        repairs = []

        for node_id, versions in responses.items():
            for value, clock in merged_versions:
                already_covered = any(
                    compare_clocks(replica_clock, clock) in ("equal", "after")
                    for _, replica_clock in versions
                )

                if not already_covered:
                    repairs.append((node_id, value, clock))

        return repairs
    def _merge_read_versions(self, responses: dict[str, list[tuple[Any, dict[str, int]]]]) -> list[tuple[Any, dict[str, int]]]:
        survivors: list[tuple[Any, dict[str, int]]] = []
        for versions in responses.values():
            for value, clock in versions:
                remaining: list[tuple[Any, dict[str, int]]] = []

                for stored_value, stored_clock in survivors:
                    result = compare_clocks(clock, stored_clock)

                    if result in ("before", "equal"):
                        break  # Skip this incoming version.

                    if result == "concurrent":
                        remaining.append((stored_value, stored_clock))

                    # If result is "after", leave the older version out.
                else:
                    remaining.append((value, clock.copy()))
                    survivors = remaining

        return survivors

    # Network handler
    def on_message(self, msg: Message) -> None:
        sender = msg.get("from")
        if sender is not None:
            self.mark_seen(sender)
        if msg["type"] == "replicate":
            if "hint_for" in msg:
                self.hints[msg["request_id"]] = {
                    "home": msg["hint_for"],
                    "key": msg["key"],
                    "value": msg["value"],
                    "clock": msg["clock"].copy(),
                }
                self.save_store()
            else:
                self.receive(msg["key"], msg["value"], msg["clock"])
            self.transport.send(msg["coordinator"], {"type": "ack", "request_id": msg["request_id"], "node_id": self.node_id})

        elif msg["type"] == "ack":
            if msg["request_id"] in self.pending_writes:
                self.pending_writes[msg["request_id"]].add(msg["node_id"])
                if len(self.pending_writes[msg["request_id"]]) >= self.write_quorum:
                    del self.pending_writes[msg["request_id"]]
                    self.successful_writes.add(msg["request_id"])
        elif msg["type"] == "read":
            # Just look up the value and send to the coordinator
            self.transport.send(msg["coordinator"], {"type": "read_response", "request_id": msg["request_id"], "node_id": self.node_id, "value": self.versions.get(msg["key"], []).copy()})
        elif msg["type"] == "read_response":
            request_id = msg["request_id"]

            if request_id in self.pending_reads:
                responses = self.pending_reads[request_id]
                responses[msg["node_id"]] = msg["value"]

                if len(responses) >= self.read_quorum:
                    merged = self._merge_read_versions(responses)
                    self.completed_reads[request_id] = merged
                    key = self.pending_read_keys.pop(request_id)
                    del self.pending_reads[request_id]

                    for node_id, value, clock in self._find_read_repairs(
                        responses, merged
                    ):
                        if node_id == self.node_id:
                            self.receive(key, value, clock)
                        else:
                            self.transport.send(node_id, {
                                "type": "read_repair",
                                "key": key,
                                "value": value,
                                "clock": clock,
                            })
        elif msg["type"] == "gossip":
            self.known_members.update(msg["members"])
        elif msg["type"] == "sync":
            for key, siblings in msg["versions"].items():
                for value, clock in siblings:
                    self.receive(key, value, clock)
        elif msg["type"] == "ping":
            self.transport.send(sender, {"type": "pong"})
        elif msg["type"] == "pong":
            pass   
        elif msg["type"] == "handoff":
            if sender is not None:
                self.receive(msg["key"], msg["value"], msg["clock"])
                self.transport.send(sender, {
                    "type": "handoff_ack",
                    "hint_id": msg["hint_id"],
                })

        elif msg["type"] == "handoff_ack":
            hint_id = msg["hint_id"]
            hint = self.hints.get(hint_id)
            if hint is not None and sender == hint["home"]:
                del self.hints[hint_id]
                self.save_store()
        elif msg["type"] == "read_repair":
            self.receive(msg["key"], msg["value"], msg["clock"])
        
        elif msg["type"] == "sync_summary":
            if sender is None:
                return
            missing = {}
            for key, advertised_clocks in msg["summary"].items():
                replicas = select_replicas(key, self.ring, self.replication_factor)
                if self.node_id not in replicas or sender not in replicas:
                    continue

                local_versions = self.versions.get(key, [])
                for remote_clock in advertised_clocks:
                    already_covered = any(
                        compare_clocks(local_clock, remote_clock) in ("equal", "after")
                        for _, local_clock in local_versions
                    )
                    if not already_covered:
                        missing.setdefault(key, []).append(remote_clock)

            if missing:
                self.transport.send(sender, {
                    "type": "sync_request",
                    "missing": missing,
                })
        elif msg["type"] == "sync_request":
            if sender is None:
                return

            updates = {}
            for key, requested_clocks in msg["missing"].items():
                replicas = select_replicas(key, self.ring, self.replication_factor)
                if self.node_id not in replicas or sender not in replicas:
                    continue

                for value, clock in self.versions.get(key, []):
                    if any(
                        compare_clocks(clock, requested) == "equal"
                        for requested in requested_clocks
                    ):
                        updates.setdefault(key, []).append((value, clock.copy()))

            if updates:
                self.transport.send(sender, {
                    "type": "sync_update",
                    "updates": updates,
                })

        elif msg["type"] == "sync_update":
            if sender is None:
                return

            for key, versions in msg["updates"].items():
                replicas = select_replicas(key, self.ring, self.replication_factor)
                if self.node_id not in replicas or sender not in replicas:
                    continue

                for value, clock in versions:
                    self.receive(key, value, clock)
        else:
            raise ValueError(f"Unknown message type in {msg!r}")
        
    
    def on_write_timeout(self, request_id: str) -> None:
        if request_id in self.pending_writes:
            del self.pending_writes[request_id]
            self.timed_out_writes.add(request_id)

    def on_read_timeout(self, request_id: str) -> None:
        if request_id in self.pending_reads:
            del self.pending_reads[request_id]
            self.pending_read_keys.pop(request_id, None)
            self.timed_out_reads.add(request_id)

    # What the trace and diagrams show as this node's state
    def brief_state(self) -> dict[str, Any]:
        return dict(self.store)
    def save_store(self) -> None:
        # Write to the store path to the file as well 
        if self.storage_path:
            with open(self.storage_path, "w", encoding="utf-8") as f:
                json.dump({ "store": self.store, "versions": self.versions, "hints": self.hints}, f)
        else: 
            return 
    def load_store(self) -> None:
        # Read from the file 
        if self.storage_path:
            try:
                with open(self.storage_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    self.hints = data.get("hints", {})
                    self.store = data["store"]
                    self.versions = {
                        key: [(value, clock) for value, clock in siblings]
                        for key, siblings in data["versions"].items()
                    }
                    self.clocks = {
                        key: siblings[-1][1].copy()
                        for key, siblings in self.versions.items()
                        if siblings
                    }
            except FileNotFoundError:
                pass
        else: 
            return
    def gossip_once(self) -> None:
        import random 
        members = sorted(list(self.known_members))
        recipients = [member for member in members if member != self.node_id]
        if recipients:
            # Pick a random member to gossip to
            recipient = random.choice(recipients)
            self.transport.send(recipient, {"type": "gossip", "members": members})
        else:
            return 
    def on_gossip_tick(self) -> None:
        self.gossip_once()
        self.scheduler.call_later(self.gossip_interval_ms, self.on_gossip_tick)
    
    def send_pending_hints(self) -> None:
        for hint_id, hint in list(self.hints.items()):
            home = hint["home"]
            if home in self.suspected_nodes:
                continue

            self.transport.send(home, {
                "type": "handoff",
                "hint_id": hint_id,
                "key": hint["key"],
                "value": hint["value"],
                "clock": hint["clock"],
            })

    def on_health_check_tick(self) -> None:
        time = self.scheduler.now_ms()
        for peer in sorted(self.known_members):
            if peer == self.node_id:
                continue
            last_seen = self.last_seen.setdefault(peer, time)
            if time - last_seen >= self.failure_timeout_ms:
                self.suspected_nodes.add(peer)
            self.transport.send(peer, {"type": "ping"})
        self.send_pending_hints()
        self.scheduler.call_later(
            self.health_check_interval_ms,
            self.on_health_check_tick,
        )

    def mark_seen(self, node_id: str) -> None:
        self.last_seen[node_id] = self.scheduler.now_ms()
        self.suspected_nodes.discard(node_id)

    def __post_init__(self) -> None:
        self.load_store()
        self.known_members.add(self.node_id)
        self.known_members.update(self.peers)
        self.scheduler.call_later(self.gossip_interval_ms, self.on_gossip_tick)
        self.scheduler.call_later(self.health_check_interval_ms, self.on_health_check_tick)
        
        node_ids = set(self.peers)
        node_ids.add(self.node_id)
        self.ring = build_ring(list(node_ids))
        self.scheduler.call_later(self.sync_interval_ms, self.on_sync_tick)

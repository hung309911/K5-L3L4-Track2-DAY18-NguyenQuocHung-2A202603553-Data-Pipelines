"""Lab 18 — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Seven functions cover the five core milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = seed_path if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    shipments = json.loads(path.read_text(encoding="utf-8"))
    slot = "logix_m1_slot"
    db = SourceDatabase()
    with closing(db.conn):
        db.create_replication_slot(slot, start_lsn=0)
        for shipment in shipments:
            db.insert_shipment(shipment)
        last_seed_timestamp = max(
            (int(shipment.get("updated_at_ms", 0)) for shipment in shipments), default=0
        )
        for step, status in enumerate(("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"), start=1):
            db.update_shipment_status(hop_shipment_id, status, last_seed_timestamp + step)
        db.hard_delete_shipment(delete_shipment_id, last_seed_timestamp + 4)

        batch_rows = db.extract_nightly_batch()
        cdc_events = db.read_cdc_events(slot, include_tombstones=True)

    batch_ids = [row["shipment_id"] for row in batch_rows]
    delete_events = []
    tombstones = []
    hop_statuses = []
    for event in cdc_events:
        value = event["value"]
        if event["key"] == delete_shipment_id:
            if value is None:
                tombstones.append(event)
            elif value["op"] == "d":
                delete_events.append(event)
        if event["key"] == hop_shipment_id and value is not None and value["after"] is not None:
            hop_statuses.append(value["after"]["status"])

    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": delete_shipment_id in batch_ids,
        "batch_saw_intermediate_failed": any(
            row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
            for row in batch_rows
        ),
        "cdc_delete_events": delete_events,
        "tombstone_events": tombstones,
        "cdc_hop_statuses": hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated failure between shipment and outbox writes")
        db.insert_outbox_event(
            {
                "id": event_id,
                "aggregatetype": "Shipment",
                "aggregateid": order["shipment_id"],
                "type": event_type,
                "payload": order,
            }
        )
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        topic=f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    next_offsets = {}
    write_shipment = sink.upsert_shipment if sink.mode == "merge" else sink.append_shipment
    for processed, message in enumerate(messages, start=1):
        value = message.value
        if value is not None:
            op = value["op"]
            if op in ("c", "u", "r"):
                row = value["after"]
                write_shipment(
                    shipment_id=row["shipment_id"],
                    depot_id=row["depot_id"],
                    cod_amount_vnd=row["cod_amount_vnd"],
                    status=row["status"],
                    lsn=int(value["lsn"]),
                )
            elif op == "d" and sink.mode == "merge":
                before = value.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", message.key), int(value["lsn"]))

        # LSN order can differ from broker offset order. A tombstone consumes an
        # offset even though it does not change the sink.
        partition = message.partition
        next_offsets[partition] = max(next_offsets.get(partition, 0), message.offset + 1)
        if processed == crash_after_n:
            raise SimulatedCrashError(f"Consumer stopped after {processed} messages before committing offsets")

    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return len(messages)


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    with path.open(encoding="utf-8") as source:
        events = [json.loads(line) for line in source if line.strip()]
    topic = "logix.public.cod_shipments"
    group_id = "logix-cod-settlement"

    def run_case(mode: str, crash_at: Optional[int] = None) -> tuple[int, int, str]:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        with closing(sink.conn):
            try:
                consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_at)
            except SimulatedCrashError:
                # The sink retains previous writes and the group still holds
                # its previous offsets, so the same records are delivered again.
                consume_batch_with_sink(broker, topic, group_id, sink)
            return sink.row_count(), sink.total_cod_vnd(), sink.sha256_checksum()

    golden = run_case("merge")
    merge = run_case("merge", crash_after_n)
    append_baseline = run_case("append")
    append = run_case("append", crash_after_n)
    golden_count, golden_total, golden_hash = golden
    merge_count, merge_total, merge_hash = merge
    baseline_count, baseline_total, baseline_hash = append_baseline
    append_count, append_total, append_hash = append

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_hash,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_hash,
        "merge_matches_golden": merge == golden,
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_hash,
        "append_corrupted": append != append_baseline,
        "append_baseline_count": baseline_count,
        "append_baseline_total_cod_vnd": baseline_total,
        "append_baseline_sha256": baseline_hash,
        "replay_extra_rows": append_count - baseline_count,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    slot = "logix_cod_slot"
    db = SourceDatabase()
    with closing(db.conn):
        db.create_replication_slot(slot, start_lsn=0)
        db.pause_connector(slot)
        db.write_noise_events(count=noise_writes)
        lag_while_paused = db.get_slot_lag_bytes(slot)

        db.resume_connector(slot)
        db.emit_heartbeat(slot)
        lag_after_heartbeat = db.get_slot_lag_bytes(slot)

        db.drop_replication_slot(slot)
        db.reclaim_wal()
        retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": lag_while_paused > wal_alert_threshold_bytes,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": retained_after_drop,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    previous = registry.get_latest_schema(subject)
    breaking_fields = []
    reasons = []
    if previous is not None:
        previous_fields = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            if name not in previous_fields:
                if field.get("required", False) and "default" not in field:
                    breaking_fields.append(name)
                    reasons.append(f"{name}: new required field has no default")
                continue
            previous_type = previous_fields[name]["type"]
            if field["type"] != previous_type:
                breaking_fields.append(name)
                reasons.append(f"{name}: type changed from {previous_type} to {field['type']}")

    compatible = not breaking_fields
    return {
        "compatible": compatible,
        "registered_version": registry.register_raw(subject, candidate_schema) if compatible else None,
        "breaking_fields": breaking_fields,
        "reasons": reasons,
    }


def main() -> None:
    """Run each milestone against the packaged sample data."""
    print("=== LAB 18 Smoke Run ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    with closing(db.conn):
        m2_ok = write_order_and_outbox_atomic(
            db,
            {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
            event_id="evt-smoke-1",
        )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']} | replay_extra_rows={m3['replay_extra_rows']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")


if __name__ == "__main__":
    main()

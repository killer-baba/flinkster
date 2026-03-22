# Production Patterns — Schema Evolution & Nested JSON

> These are real production problems you will face and be asked about in interviews.
> Concepts apply to any Flink pipeline regardless of source/sink.

---

## Pattern 1: Schema Evolution — Handling JSON Schema Changes

### The Problem

When producers change their JSON schema, Flink jobs can break or silently lose data.

```
Safe change (additive):
  Before: {"sensor_id": "A1", "temperature": 45.2}
  After:  {"sensor_id": "A1", "temperature": 45.2, "new_field": "xyz"}
  Impact: None — new field ignored if never accessed ✅

Breaking change (removal):
  Before: {"sensor_id": "A1", "temperature": 45.2}
  After:  {"sensor_id": "A1"}   ← temperature removed
  Impact: KeyError → exception → record dropped ⚠️

Breaking change (rename):
  Before: {"sensor_id": "A1", "temperature": 45.2}
  After:  {"id": "A1", "temp": 45.2}
  Impact: KeyError on both fields → record dropped ⚠️

Breaking change (type change):
  Before: {"sensor_id": "A1", "temperature": 45.2}
  After:  {"sensor_id": "A1", "temperature": "hot"}
  Impact: ValueError on float("hot") → record dropped ⚠️
```

---

### What Happens in Flink Per Scenario

```
With direct dict access (d["field"]):
  Field missing → KeyError → exception thrown
  With try/except → record dropped silently (dead letter)
  Without try/except → subtask crashes → job restarts → message reprocessed

With .get() access (d.get("field")):
  Field missing → returns None (no exception)
  Job continues processing
  Downstream logic must handle None values
```

---

### Strategy 1: Defensive Parsing (Minimum viable)

Always use `.get()` with sensible defaults. Never use direct `d["key"]` on untrusted input.

```python
def parse(json_str):
    try:
        d = json.loads(json_str)

        # ❌ WRONG — crashes on missing field
        sensor_id = d["sensor_id"]
        temp      = float(d["temperature"])

        # ✅ CORRECT — safe access with defaults
        sensor_id = d.get("sensor_id") or d.get("id")   # handle rename
        temp_raw  = d.get("temperature") or d.get("temp")

        # Validate required fields — route bad records explicitly
        if sensor_id is None:
            yield ("DEAD_LETTER", json_str, "missing sensor_id")
            return

        if temp_raw is None:
            yield ("DEAD_LETTER", json_str, "missing temperature")
            return

        # Safe type conversion
        try:
            temp = float(temp_raw)
        except (TypeError, ValueError):
            yield ("DEAD_LETTER", json_str, f"invalid temperature: {temp_raw}")
            return

        yield ("DATA", sensor_id, temp, d.get("location", "unknown"))

    except json.JSONDecodeError as e:
        yield ("DEAD_LETTER", json_str, f"malformed JSON: {e}")
```

---

### Strategy 2: Schema Version Field (Medium complexity)

Producer embeds a version number. Flink routes by version to different parsers.

```python
def parse_versioned(json_str):
    try:
        d       = json.loads(json_str)
        version = d.get("schema_version", 1)  # default to v1 if missing

        if version == 1:
            yield parse_v1(d)
        elif version == 2:
            yield parse_v2(d)
        else:
            yield ("DEAD_LETTER", json_str, f"unknown schema version: {version}")

    except json.JSONDecodeError:
        pass

def parse_v1(d):
    return ("DATA", d.get("sensor_id"), float(d.get("temperature", 0)))

def parse_v2(d):
    # v2 renamed fields
    return ("DATA", d.get("id"), float(d.get("temp", 0)))
```

---

### Strategy 3: Schema Registry (Production standard)

Use **Confluent Schema Registry** with **Avro** or **Protobuf**.

```
How it works:
  1. Producer registers schema with Schema Registry before producing
  2. Every Kafka message includes the schema ID in its header
  3. Flink reads schema ID → fetches schema → deserializes correctly

Compatibility modes:
  BACKWARD  → new schema can read old data
              Safe: ADD fields with defaults, REMOVE fields
              Unsafe: rename, change type

  FORWARD   → old schema can read new data
              Safe: ADD fields (consumers ignore unknown)
              Unsafe: remove required fields

  FULL      → both backward and forward compatible
              Most restrictive but safest

Benefits:
  Schema changes enforced at producer → Flink never sees incompatible messages
  Zero-downtime schema evolution with compatible changes
  Schema history tracked and auditable
```

```python
# With Confluent Schema Registry in Flink (concept):
from pyflink.datastream.connectors.kafka import KafkaSource

source = (
    KafkaSource.builder()
    .set_bootstrap_servers("kafka:29092")
    .set_topics("sensor-readings")
    # Custom deserializer that uses Schema Registry
    .set_value_only_deserializer(SchemaRegistryDeserializer(
        schema_registry_url="http://schema-registry:8081",
        subject="sensor-readings-value"
    ))
    .build()
)
```

---

### SCD (Slowly Changing Dimensions) in Flink

SCD applies when reference data changes over time and needs to be joined with streaming data.

```
Example: sensor metadata changes (location, owner, threshold)
  Old:  sensor-A1 | zone-1 | threshold=65
  New:  sensor-A1 | zone-2 | threshold=70   ← sensor moved, threshold updated

SCD Type 1 (overwrite):
  Keep only current value
  Use MapState<sensor_id, metadata> updated via broadcast stream
  Historical readings lose their original metadata context

SCD Type 2 (history):
  Keep all versions with validity periods
  Use MapState<sensor_id, List<metadata_with_timestamps>>
  Can look up "what was the metadata at this reading's timestamp"
  More complex but fully historical

Flink implementation for SCD Type 1:
  1. Metadata topic → BroadcastStream
  2. Sensor readings → regular KeyedStream  
  3. connect(broadcast) → BroadcastProcessFunction
     → process sensor reading using current metadata
     → update metadata state when broadcast record arrives
```

---

## Pattern 2: Variable Nested JSON and Variable Lists

### The Problem

```json
{
  "sensor_id": "sensor-A1",
  "location": "zone-1",
  "payload": {
    "temperature": 45.2,
    "humidity": 60.1,
    "extra_field": "may or may not exist"
  },
  "readings": [
    {"type": "temp",     "value": 45.2},
    {"type": "humidity", "value": 60.1},
    {"type": "pressure", "value": 1013.0}
  ]
}
```

Rules:
- Outer fields: always present
- `payload`: always present but internal fields vary
- `readings`: may be empty `[]`, may not exist, items may vary

---

### Handling Variable Inner JSON (payload)

```python
# Always default to empty dict — never assume payload exists
payload = d.get("payload", {})

# Guard against payload being null or wrong type
if not isinstance(payload, dict):
    payload = {}

# Extract known fields with defaults
temperature = payload.get("temperature")   # None if missing — handle downstream
humidity    = payload.get("humidity")      # None if missing
pressure    = payload.get("pressure")      # None if missing

# Extra fields (extra_field, etc.) silently ignored — never referenced
```

---

### Handling Variable Lists (readings)

**Option A: Expand list — one record per list item**

```
Input:  1 event with 3 readings
Output: 3 separate Flink records

Use when: each reading needs independent processing
          (filter, aggregate, route by type)
```

```python
def parse_nested(json_str):
    try:
        d        = json.loads(json_str)
        sensor   = d.get("sensor_id", "unknown")
        location = d.get("location",  "unknown")

        readings = d.get("readings", [])
        if not isinstance(readings, list):
            readings = []

        for reading in readings:
            if not isinstance(reading, dict):
                continue   # skip malformed items

            r_type  = reading.get("type",  "unknown")
            r_value = reading.get("value")

            if r_value is None:
                continue   # skip items with no value

            try:
                r_value = float(r_value)
            except (TypeError, ValueError):
                continue   # skip non-numeric values

            yield {
                "sensor_id": sensor,
                "location" : location,
                "type"     : r_type,
                "value"    : r_value,
            }

        # Handle empty list case
        if not readings:
            # Emit one record using payload instead
            payload = d.get("payload", {})
            yield {
                "sensor_id": sensor,
                "location" : location,
                "type"     : "payload_only",
                "value"    : float(payload.get("temperature", 0)),
            }

    except (json.JSONDecodeError, TypeError):
        pass
```

**Option B: Preserve list — one record with list as string**

```
Input:  1 event with 3 readings
Output: 1 Flink record with readings serialized as JSON string

Use when: forwarding whole event to another system
          storing in database (as JSON column)
          downstream system handles the list itself
```

```python
def parse_preserve_list(json_str):
    try:
        d        = json.loads(json_str)
        readings = d.get("readings", [])
        if not isinstance(readings, list):
            readings = []

        yield {
            "sensor_id"    : d.get("sensor_id", "unknown"),
            "location"     : d.get("location",  "unknown"),
            "reading_count": len(readings),
            "readings_json": json.dumps(readings),  # preserve as string
            "temperature"  : d.get("payload", {}).get("temperature"),
        }
    except (json.JSONDecodeError, TypeError):
        pass
```

---

### Complete Defensive Parser — Combined

```python
import json

def parse_complex_event(json_str):
    """
    Handles:
      - Fixed outer fields
      - Variable inner JSON (payload)
      - Variable list (readings) — empty, partial, or full
      - Type mismatches and missing fields
      - Completely malformed JSON
    """
    try:
        d = json.loads(json_str)

        # ── Fixed outer fields ─────────────────────────────────────
        sensor_id = d.get("sensor_id", "unknown")
        location  = d.get("location",  "unknown")
        timestamp = d.get("timestamp", "")

        # ── Variable inner JSON ────────────────────────────────────
        payload = d.get("payload", {})
        if not isinstance(payload, dict):
            payload = {}

        temperature = payload.get("temperature")
        humidity    = payload.get("humidity")
        # All other payload fields silently ignored

        # ── Variable list ──────────────────────────────────────────
        readings = d.get("readings", [])
        if not isinstance(readings, list):
            readings = []

        # Expand list — one yield per reading
        emitted = 0
        for item in readings:
            if not isinstance(item, dict):
                continue

            r_type  = item.get("type",  "unknown")
            r_value = item.get("value")
            if r_value is None:
                continue

            try:
                r_value = float(r_value)
            except (TypeError, ValueError):
                continue

            yield {
                "sensor_id"  : sensor_id,
                "location"   : location,
                "timestamp"  : timestamp,
                "reading_type": r_type,
                "value"      : r_value,
                "temperature": temperature,
                "humidity"   : humidity,
            }
            emitted += 1

        # Fallback: if list was empty, emit once using payload
        if emitted == 0:
            yield {
                "sensor_id"  : sensor_id,
                "location"   : location,
                "timestamp"  : timestamp,
                "reading_type": "payload_only",
                "value"      : float(temperature) if temperature is not None else 0.0,
                "temperature": temperature,
                "humidity"   : humidity,
            }

    except (json.JSONDecodeError, TypeError, AttributeError):
        # In production: route to dead letter topic instead of dropping
        pass
```

---

## When to Use Each Approach

| Scenario | Approach |
|---|---|
| Simple pipeline, low risk of schema change | Defensive `.get()` with defaults |
| Multiple schema versions coexisting | Schema version field + version-specific parsers |
| Production, compliance, audit required | Confluent Schema Registry + Avro/Protobuf |
| Reference data (sensor metadata) changes | Broadcast stream + BroadcastProcessFunction |
| Inner JSON fields vary | `.get()` with defaults, ignore extras |
| List may be empty | Default to `[]`, handle 0-item case explicitly |
| List items vary | `isinstance()` check per item, skip malformed |
| Need one record per list item | `yield` inside `for` loop (flatMap pattern) |
| Need to preserve list intact | `json.dumps(list)` in one record |

---

## Interview Q&A

**Q: What happens in Flink if the JSON schema changes and a field is removed?**
> If the parser uses direct dict access (`d["field"]`), a KeyError is thrown. With a try/except around the flatMap, the record is dropped silently — this is data loss. The correct approach is to use `.get()` with sensible defaults, validate required fields explicitly, and route invalid records to a dead letter queue rather than silently dropping them. For production systems, a Schema Registry with compatibility rules enforced at the producer prevents Flink from ever seeing incompatible messages.

**Q: What is a Schema Registry and why is it used with Flink?**
> A Schema Registry is a centralized service (typically Confluent's) that stores and versions message schemas. Producers register their schema before writing to Kafka, and every message includes the schema ID in its header. Flink reads the schema ID, fetches the schema from the registry, and deserializes accordingly. This enforces schema compatibility at the producer level — Flink never receives a message it can't parse. It also provides schema evolution rules (backward, forward, full compatibility) that prevent breaking changes.

**Q: How do you handle a Kafka message where a list field can be empty, missing, or have variable items?**
> Default the list to an empty list using `.get("readings", [])`, then guard against wrong types with `isinstance(readings, list)`. Iterate over the list regardless of size — zero iterations for an empty list, N iterations otherwise. For each item, check `isinstance(item, dict)` before accessing fields. Use `.get()` on item fields with defaults. If one record per list item is needed, use `yield` inside the loop (flatMap pattern). If the list might be empty and you still need output, add a fallback `yield` after the loop using payload data instead.

**Q: What is SCD in the context of stream processing?**
> SCD (Slowly Changing Dimension) refers to reference data that changes over time and needs to be joined with streaming data. In Flink, this is handled with a Broadcast Stream — the slowly changing reference data (sensor metadata, user profiles, product catalog) is published to a dedicated Kafka topic, read as a broadcast stream, and joined with the main data stream using a BroadcastProcessFunction. Each operator instance receives all broadcast records and maintains a local copy of the reference data in broadcast state, which is updated when new versions arrive and queried when processing main stream records.
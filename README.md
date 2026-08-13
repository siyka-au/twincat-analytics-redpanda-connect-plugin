twincat-analytics-redpanda-connect-plugin
==========================================

A [Redpanda Connect](https://github.com/redpanda-data/connect) plugin distribution
that decodes [Beckhoff TwinCAT Analytics](https://infosys.beckhoff.com/) binary
MQTT streams and republishes them as Avro to Kafka/Redpanda, with schemas
registered dynamically in Redpanda's Schema Registry.

Built following the pattern in
[redpanda-connect-plugin-example](https://github.com/redpanda-data/redpanda-connect-plugin-example):
this repo compiles into its own self-contained Redpanda Connect binary (all
stock components plus the custom `tcaly_decode` processor below) — there is
no runtime plugin-loading mechanism, the binary built here *is* the
distribution.

## What it does

TwinCAT Analytics publishes, per configured base topic:

- `<base_topic>/Bin/Tx/Symbols` — a binary schema description (field names,
  types, struct/enum definitions), tagged with a layout GUID.
- `<base_topic>/Bin/Tx/Data` — binary sample data, tagged with the same
  layout GUID so it can be correlated back to its schema.

The `tcaly_decode` processor sits after the stock `mqtt` input, decodes both
message kinds (using [`siyka-au/twincat-analytics-go`](https://github.com/siyka-au/twincat-analytics-go)'s
binary parser), and for each decoded sample emits a JSON-structured message
plus a [benthos common schema](https://github.com/redpanda-data/benthos/tree/main/public/schema)
attached as metadata. A downstream `schema_registry_encode` step (stock,
config-only) registers that schema and Avro-encodes the message using its
`schema_metadata` mode — the processor itself never talks to the Schema
Registry or an Avro library directly.

The processor is deliberately sink-agnostic: it has no concept of "Kafka
topic" or "Kafka key" anywhere in its config or emitted metadata, only
`tcaly_record_type` (`"data"`/`"symbols_event"`), `tcaly_base_topic` (the
source stream), `tcaly_subject`, `schema`, and `tcaly_guid`. Which physical
topic/key/headers an output uses is a routing decision made entirely in the
pipeline YAML (see `config/example.yaml`'s `kafka_franz` block) — swapping
to a different sink technology wouldn't require touching the processor.

Supports multiple independently-configured `base_topics` at once (e.g. one
per PLC/line), each with its own layout registry and out-of-order buffer (a
`Data` message that arrives before its `Symbols` is buffered and replayed
once the matching layout is registered).

## Building

This module depends on `github.com/siyka-au/twincat-analytics-go` via a
local `go.mod` `replace` directive, since that module is unpublished. It
must be checked out as a **sibling directory**:

```
siyka/
├── twincat-analytics-go/
└── twincat-analytics-redpanda-connect-plugin/   (this repo)
```

```sh
go build
```

Or as a Docker image — note the build context must be the parent `siyka/`
directory, not this repo alone, so the sibling module is visible:

```sh
docker build -f Dockerfile ../ -t twincat-analytics-redpanda-connect-plugin
```

## Running

```sh
./twincat-analytics-redpanda-connect-plugin -c ./config/example.yaml
```

See [`config/example.yaml`](config/example.yaml) for a minimal pipeline:
`mqtt` input → `tcaly_decode` → `switch`/`schema_registry_encode` →
`kafka_franz` output.

### `tcaly_decode` configuration

| Field | Default | Description |
|---|---|---|
| `base_topics` | *(required)* | List of `{base_topic: "..."}` entries, one per independently-addressed TwinCAT stream. |
| `topic_meta_key` | `mqtt_topic` | Metadata key holding the source MQTT topic (set by the stock `mqtt` input). |
| `pending_queue_size` | `256` | Per-GUID cap on buffered `Data` payloads awaiting their `Symbols` layout. |
| `schema_meta_key` | `schema` | Metadata key written with the benthos common schema. |
| `record_type_meta_key` | `tcaly_record_type` | `"data"` or `"symbols_event"`, for downstream routing. |
| `subject_meta_key` | `tcaly_subject` | Computed Schema Registry subject. |
| `base_topic_meta_key` | `tcaly_base_topic` | The stream's base topic — the natural per-stream routing/partition key for whichever sink is used. |
| `guid_meta_key` | `tcaly_guid` | Layout GUID, canonical RFC4122 form (lowercase, no braces). Deliberately not part of any partition key — see below. |
| `subject_prefix` | `processor.twincat_analytics.data` | Prefix used to build the per-stream "data" Schema Registry subject (independent of any output topic name — see below). |
| `static_subject_prefix` | `com.siyka.twincat_analytics` | Prefix used to build the shared subject for the fixed-shape kinds (symbols_event, stream_description, status, system_description). Must match the `avro.namespace` set for those kinds in the pipeline YAML — see below. |

Note there is no `kafka_*` field anywhere in this config: the processor emits only sink-agnostic metadata (`tcaly_record_type`, `tcaly_base_topic`, `tcaly_subject`, `tcaly_guid`, `schema`). Which physical topic/key/headers a Kafka (or other) output actually uses is decided entirely in the pipeline YAML — see `config/example.yaml`'s `kafka_franz` block, which routes `tcaly_record_type` to a topic name via a `match` expression.

### GUID as a header, not a key

Each layout GUID is a hash of the exact symbol table, so a PLC redeploy that
changes even one variable produces a new GUID — treated as an entirely new
schema generation, not something the plugin tries to evolve/diff against the
previous one (Avro compatibility rules can't bridge arbitrary type/structure
changes anyway, only additive ones with defaults).

The Kafka message **key** stays the stream's `base_topic` regardless of
GUID, so per-stream ordering is preserved across a schema transition and a
partition can briefly interleave old- and new-generation records during
cutover — this is safe because every record already self-describes its
exact schema via the Confluent wire-format header `schema_registry_encode`
adds. The GUID is instead exposed as the `tcaly_guid` metadata key, meant to
be surfaced as a genuine Kafka **header** (see the example configs'
`kafka_franz.metadata.include_prefixes`) so consumers can filter/observe
schema generations without it affecting partition assignment.

### Schema Registry subject naming

**Dynamic "data" subjects** — multiple configured base topics may end up
sharing one physical output topic, but each has a structurally independent,
independently-evolving Avro schema (a different PLC program). The subject
is therefore computed per stream as `<subject_prefix>.<sanitized
base_topic>-value`, not the single `<topic>-value` a strict Confluent
`TopicNameStrategy` would use — and `subject_prefix` is a plugin config
value, not read back from whatever topic name the output layer happens to
choose. Set these subjects' compatibility to `NONE` in the registry — a new
PLC boot legitimately produces a new schema generation, not a compatibility
violation.

**Static subjects** (symbols_event, stream_description, status,
system_description) use Confluent's `RecordNameStrategy` convention
instead: subject equals the schema's own fully-qualified name,
`<static_subject_prefix>.<kind>` — no `-value` suffix, since these aren't
tied to any topic at all (unlike the dynamic ones, several streams sharing
one output topic here is the norm, not the exception this convention needs
to route around). `static_subject_prefix` must equal the `avro.namespace`
set for these kinds in the pipeline YAML, and each needs its own explicit
`avro.record_name` (`symbols_event`/`stream_description`/`status`/
`system_description`) — `schema_registry_encode` auto-derives a record
name from the subject only when left unset, and since the subject now
contains the namespace's own dots, auto-deriving would sanitize the whole
thing into one flat name and double up with `avro.namespace`. This is also
why the pipeline YAML needs one `schema_registry_encode` branch per static
kind rather than one shared branch: `avro.record_name`/`avro.namespace`
aren't per-message interpolatable fields.

## Known limitations

Inherited from `twincat-analytics-go`'s decoder (see its `TODO.md`):
bit-packed `BOOL` fields decode as whole-byte-nonzero rather than true
bit-level extraction, and deeply nested `BigType` struct/enum expansion is
partially implemented — some fields may fall back to a raw `ByteArray`.

Distinct TwinCAT symbol/member names that sanitize to the same Avro field
name (e.g. `Main.var` and `Main_var`) collide; not resolved.

## Testing

```sh
go test ./...
```

Unit tests decode real fixture captures from
`../twincat-analytics-go/testdata/fixtures/` (sibling checkout, same
assumption as the build) covering simple types, structs, arrays, enums, and
out-of-order Data-before-Symbols buffering.

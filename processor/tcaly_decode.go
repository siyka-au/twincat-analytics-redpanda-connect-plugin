// Package processor implements the tcaly_decode Redpanda Connect processor,
// which decodes Beckhoff TwinCAT Analytics Bin/Tx/{Symbols,Data,Desc} MQTT
// payloads (as delivered by the stock mqtt input) into structured records
// with a benthos common schema attached, ready for schema_registry_encode's
// schema_metadata mode to register and Avro-encode.
package processor

import (
	"context"
	"fmt"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/siyka-au/twincat-analytics-go/layout"
	"github.com/siyka-au/twincat-analytics-go/parser"
)

const (
	fieldBaseTopics          = "base_topics"
	fieldBaseTopic           = "base_topic"
	fieldTopicMetaKey        = "topic_meta_key"
	fieldPendingQueueSize    = "pending_queue_size"
	fieldSchemaMetaKey       = "schema_meta_key"
	fieldRecordTypeMetaKey   = "record_type_meta_key"
	fieldSubjectMetaKey      = "subject_meta_key"
	fieldBaseTopicMetaKey    = "base_topic_meta_key"
	fieldGUIDMetaKey         = "guid_meta_key"
	fieldSubjectPrefix       = "subject_prefix"
	fieldStaticSubjectPrefix = "static_subject_prefix"
)

// configSpec deliberately never mentions "kafka": this processor decodes
// TwinCAT Analytics MQTT streams into structured records plus a benthos
// common schema attached as metadata — it has no opinion about the output
// technology. Which physical topic/key/headers a sink uses is a routing
// decision that belongs in the pipeline YAML (see the example configs),
// driven off the record_type/base_topic/guid metadata keys below.
func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Decodes Beckhoff TwinCAT Analytics Bin/Tx/{Symbols,Data,Desc} MQTT payloads into structured records with a benthos common schema attached, for use with schema_registry_encode's schema_metadata mode.").
		Field(service.NewObjectListField(fieldBaseTopics,
			service.NewStringField(fieldBaseTopic).
				Description(`The TwinCAT Analytics base topic, e.g. "Devices/Line1/CyclicStream_1". The subtopics <base_topic>/Bin/Tx/{Symbols,Data,Desc} are matched against this.`),
		).Description("One entry per independently-addressed TwinCAT Analytics stream (e.g. one per PLC/line). Matched against the MQTT topic metadata by longest-prefix match.")).
		Field(service.NewStringField(fieldTopicMetaKey).
			Description("Metadata key holding the source MQTT topic (set by the stock `mqtt` input).").
			Default("mqtt_topic")).
		Field(service.NewIntField(fieldPendingQueueSize).
			Description("Per-GUID cap on buffered Data payloads received before their Layout (Symbols message) is known.").
			Default(256)).
		Field(service.NewStringField(fieldSchemaMetaKey).
			Description("Metadata key the processor writes the benthos common schema to, for schema_registry_encode's schema_metadata field to read.").
			Default("schema")).
		Field(service.NewStringField(fieldRecordTypeMetaKey).
			Description(`Metadata key set to "data" or "symbols_event", so downstream pipeline/output routing (e.g. which topic to publish to) can key off it.`).
			Default("tcaly_record_type")).
		Field(service.NewStringField(fieldSubjectMetaKey).
			Description("Metadata key the processor writes the computed Schema Registry subject to.").
			Default("tcaly_subject")).
		Field(service.NewStringField(fieldBaseTopicMetaKey).
			Description("Metadata key the processor writes the stream's base topic to — the natural per-stream partition/routing key for whichever sink is used.").
			Default("tcaly_base_topic")).
		Field(service.NewStringField(fieldGUIDMetaKey).
			Description("Metadata key the processor writes the layout GUID to (string form). Meant to be surfaced as an output header/tag rather than folded into a partition key, so consumers can filter/observe schema generations without disturbing per-stream ordering.").
			Default("tcaly_guid")).
		Field(service.NewStringField(fieldSubjectPrefix).
			Description("Prefix used to build the per-stream, per-layout-generation Schema Registry subject for \"data\" records: `<subject_prefix>.<sanitized base_topic>-value`. Independent of any output topic name — see README for why the subject can't just be derived from the eventual Kafka topic.").
			Default("processor.twincat_analytics.data")).
		Field(service.NewStringField(fieldStaticSubjectPrefix).
			Description("Prefix used to build the Schema Registry subject for the fixed-shape record kinds (symbols_event, stream_description, status, system_description): `<static_subject_prefix>.<kind>`. Effectively RecordNameStrategy, not TopicNameStrategy — these subjects aren't tied to any topic, so no `-value` suffix. Matches the Avro namespace set for these kinds in the pipeline YAML, since the two must agree (see README). One shared subject per kind across all streams, not per base_topic — their structure is fixed by the TwinCAT/Logger software version, not by any individual PLC program.").
			Default("com.siyka.twincat_analytics"))
}

func init() {
	if err := service.RegisterProcessor("tcaly_decode", configSpec(), newTcalyDecodeProcessor); err != nil {
		panic(err)
	}
}

type tcalyDecodeProcessor struct {
	logger  *service.Logger
	metrics *service.Metrics

	topicMetaKey        string
	schemaMetaKey       string
	recordTypeMetaKey   string
	subjectMetaKey      string
	baseTopicMetaKey    string
	guidMetaKey         string
	subjectPrefix       string
	staticSubjectPrefix string

	streams []*streamState

	countSymbols   *service.MetricCounter
	countData      *service.MetricCounter
	countBuffered  *service.MetricCounter
	countUnmatched *service.MetricCounter
}

func newTcalyDecodeProcessor(conf *service.ParsedConfig, mgr *service.Resources) (service.Processor, error) {
	baseTopicConfs, err := conf.FieldObjectList(fieldBaseTopics)
	if err != nil {
		return nil, err
	}
	if len(baseTopicConfs) == 0 {
		return nil, fmt.Errorf("tcaly_decode: at least one entry in %q is required", fieldBaseTopics)
	}

	pendingQueueSize, err := conf.FieldInt(fieldPendingQueueSize)
	if err != nil {
		return nil, err
	}

	streams := make([]*streamState, 0, len(baseTopicConfs))
	seen := make(map[string]bool, len(baseTopicConfs))
	for _, btConf := range baseTopicConfs {
		baseTopic, err := btConf.FieldString(fieldBaseTopic)
		if err != nil {
			return nil, err
		}
		baseTopic = strings.TrimSuffix(baseTopic, "/")
		if baseTopic == "" {
			return nil, fmt.Errorf("tcaly_decode: %q must not be empty", fieldBaseTopic)
		}
		if seen[baseTopic] {
			return nil, fmt.Errorf("tcaly_decode: duplicate %s %q", fieldBaseTopic, baseTopic)
		}
		seen[baseTopic] = true
		streams = append(streams, newStreamState(baseTopic, pendingQueueSize))
	}
	sortStreamsByBaseTopicLenDesc(streams)

	p := &tcalyDecodeProcessor{
		logger:  mgr.Logger(),
		metrics: mgr.Metrics(),
		streams: streams,
	}

	for _, sf := range []struct {
		field string
		dst   *string
	}{
		{fieldTopicMetaKey, &p.topicMetaKey},
		{fieldSchemaMetaKey, &p.schemaMetaKey},
		{fieldRecordTypeMetaKey, &p.recordTypeMetaKey},
		{fieldSubjectMetaKey, &p.subjectMetaKey},
		{fieldBaseTopicMetaKey, &p.baseTopicMetaKey},
		{fieldGUIDMetaKey, &p.guidMetaKey},
		{fieldSubjectPrefix, &p.subjectPrefix},
		{fieldStaticSubjectPrefix, &p.staticSubjectPrefix},
	} {
		v, err := conf.FieldString(sf.field)
		if err != nil {
			return nil, err
		}
		*sf.dst = v
	}

	p.countSymbols = p.metrics.NewCounter("tcaly_symbols_registered")
	p.countData = p.metrics.NewCounter("tcaly_data_decoded")
	p.countBuffered = p.metrics.NewCounter("tcaly_data_buffered")
	p.countUnmatched = p.metrics.NewCounter("tcaly_unmatched")

	return p, nil
}

func (p *tcalyDecodeProcessor) Process(_ context.Context, msg *service.Message) (service.MessageBatch, error) {
	topic, ok := msg.MetaGet(p.topicMetaKey)
	if !ok {
		return nil, fmt.Errorf("tcaly_decode: no %q metadata on message (is this after an mqtt input?)", p.topicMetaKey)
	}

	stream, kind := matchTopic(topic, p.streams)
	if stream == nil {
		// Not one of ours - filtered, not an error, so a broader mqtt
		// subscription can safely coexist with unrelated traffic.
		p.countUnmatched.Incr(1)
		return nil, nil
	}

	payload, err := msg.AsBytes()
	if err != nil {
		return nil, err
	}

	switch kind {
	case topicSymbols:
		return p.handleSymbols(msg, stream, payload)
	case topicData:
		return p.handleData(msg, stream, payload)
	case topicDescStream:
		return p.handleDescStream(msg, stream, payload)
	case topicStatus:
		return p.handleStatus(msg, stream, payload)
	case topicDescSystem:
		return p.handleDescSystem(msg, stream, payload)
	default:
		return nil, nil
	}
}

func (p *tcalyDecodeProcessor) Close(_ context.Context) error {
	return nil
}

// canonicalGUID renders g in canonical RFC4122 UUID text form (lowercase,
// no braces) rather than layout.GUID.String()'s Windows/COM-style
// "{XXXXXXXX-...}" — the underlying value is already a genuine 128-bit UUID
// (GUID.String() does the correct mixed-endian-to-string conversion), this
// is purely a textual convention so the value is directly usable as-is
// anywhere an RFC4122 UUID string is expected (e.g. Avro's uuid logical
// type, should a future field ever need it).
func canonicalGUID(g layout.GUID) string {
	s := g.String()
	s = strings.TrimPrefix(s, "{")
	s = strings.TrimSuffix(s, "}")
	return strings.ToLower(s)
}

func (p *tcalyDecodeProcessor) handleSymbols(msg *service.Message, stream *streamState, payload []byte) (service.MessageBatch, error) {
	symStream, err := parser.ParseSymbolStream(payload)
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: parse symbols on %s: %w", stream.baseTopic, err)
	}
	l := layout.NewLayoutFromStream(symStream)

	commonSchema, err := layoutToCommonSchema(l)
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: build schema for %s: %w", stream.baseTopic, err)
	}
	schemaAny, ok := commonSchema.ToAny().(map[string]any)
	if !ok {
		return nil, fmt.Errorf("tcaly_decode: unexpected schema.Common.ToAny() type %T", commonSchema.ToAny())
	}

	stream.registry.Register(l)
	stream.cacheSchema(l.GUID, schemaAny)
	p.countSymbols.Incr(1)

	evt := msg.Copy()
	evt.SetStructuredMut(map[string]any{
		"base_topic":   stream.baseTopic,
		"guid":         canonicalGUID(l.GUID),
		"field_count":  int32(len(l.Fields)),
		"sample_bytes": int64(l.SampleDataSize),
	})
	evt.MetaSetImmut(p.schemaMetaKey, service.ImmutableAny{V: symbolsEventSchemaAny})
	evt.MetaSet(p.subjectMetaKey, p.subjectForStatic(recordTypeSymbolsEvent))
	evt.MetaSet(p.recordTypeMetaKey, recordTypeSymbolsEvent)
	evt.MetaSet(p.baseTopicMetaKey, stream.baseTopic)
	evt.MetaSet(p.guidMetaKey, canonicalGUID(l.GUID))

	batch := service.MessageBatch{evt}

	for _, buffered := range stream.pending.Drain(l.GUID) {
		dataMsgs, err := p.decodeDataPayload(msg, stream, l, schemaAny, buffered)
		if err != nil {
			p.logger.Errorf("tcaly_decode: decode buffered data for %s (guid=%s): %v", stream.baseTopic, canonicalGUID(l.GUID), err)
			continue
		}
		batch = append(batch, dataMsgs...)
	}

	return batch, nil
}

func (p *tcalyDecodeProcessor) handleData(msg *service.Message, stream *streamState, payload []byte) (service.MessageBatch, error) {
	dm, err := layout.ParseDataMessage(payload)
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: parse data on %s: %w", stream.baseTopic, err)
	}

	l, ok := stream.registry.Get(dm.Header.LayoutGUID)
	if !ok {
		// Safe to drop rather than error: Data is published at QoS 0, so
		// there's no delivery guarantee being broken by buffering instead
		// of forwarding immediately.
		stream.pending.Enqueue(dm.Header.LayoutGUID, payload)
		p.countBuffered.Incr(1)
		return nil, nil
	}

	schemaAny, ok := stream.cachedSchema(dm.Header.LayoutGUID)
	if !ok {
		return nil, fmt.Errorf("tcaly_decode: layout %s registered but schema cache missing for %s", canonicalGUID(dm.Header.LayoutGUID), stream.baseTopic)
	}

	return p.decodeDataPayload(msg, stream, l, schemaAny, payload)
}

// decodeDataPayload parses and decodes a Bin/Tx/Data payload (either the
// current message's own payload, or one previously buffered in a
// PendingQueue), returning one output message per sample.
func (p *tcalyDecodeProcessor) decodeDataPayload(msg *service.Message, stream *streamState, l *layout.Layout, schemaAny map[string]any, payload []byte) (service.MessageBatch, error) {
	dm, err := layout.ParseDataMessage(payload)
	if err != nil {
		return nil, fmt.Errorf("parse data message: %w", err)
	}

	subject := p.subjectFor(stream)
	guid := canonicalGUID(l.GUID)
	batch := make(service.MessageBatch, 0, len(dm.Samples))

	for _, sample := range dm.Samples {
		ts := sample.Timestamp
		if ts == nil {
			ts = dm.HeadTimestamp
		}
		var tsMillis int64
		if ts != nil {
			tsMillis = ts.UnixMilli()
		}

		body := sampleToMap(l, tsMillis, l.ParseSample(sample.Raw))

		out := msg.Copy()
		out.SetStructuredMut(body)
		out.MetaSetImmut(p.schemaMetaKey, service.ImmutableAny{V: schemaAny})
		out.MetaSet(p.subjectMetaKey, subject)
		out.MetaSet(p.recordTypeMetaKey, recordTypeData)
		out.MetaSet(p.baseTopicMetaKey, stream.baseTopic)
		out.MetaSet(p.guidMetaKey, guid)
		batch = append(batch, out)
	}

	p.countData.Incr(int64(len(batch)))
	return batch, nil
}

// subjectFor computes the per-stream Schema Registry subject from
// subjectPrefix (a plugin-level config value, not any output's actual
// topic name) plus the stream's own base topic. Deliberately not strict
// Confluent TopicNameStrategy (<topic>-value, one subject per physical
// topic): every base topic may end up sharing one physical output topic
// but has a structurally independent, independently-evolving schema (a
// different PLC program), so the subject must vary per stream too. Set
// this subject's compatibility to NONE in the registry — a new PLC boot
// legitimately means a new schema generation, not a compatibility
// violation.
func (p *tcalyDecodeProcessor) subjectFor(stream *streamState) string {
	return p.subjectPrefix + "." + stream.subjectBase + "-value"
}

// subjectForStatic computes the shared Schema Registry subject for one of
// the fixed-shape record kinds (see static_schemas.go) — one subject per
// kind, not per stream, since their structure is fixed by the TwinCAT/
// Logger software version rather than by any individual PLC program.
//
// Deliberately not Confluent's TopicNameStrategy (<topic>-value): these
// subjects aren't tied to any topic, so that suffix would be misleading.
// This is effectively RecordNameStrategy instead — subject equals the
// schema's own fully-qualified name (staticSubjectPrefix doubles as the
// Avro namespace set in the pipeline YAML) — which is why the YAML must
// set a matching explicit avro.record_name per kind rather than leaving it
// to auto-derive from the subject: auto-derivation sanitizes the whole
// (dotted) subject into one flat name, which would double up with the
// namespace already carrying those same dots.
func (p *tcalyDecodeProcessor) subjectForStatic(kind string) string {
	return p.staticSubjectPrefix + "." + kind
}

// handleDescStream decodes <base_topic>/Bin/Tx/Desc, a JSON descriptor of
// the binary wire format paired with this stream's Symbols/Data (cycle
// time, GUIDs, fmtVersion, etc.) — see static_schemas.go for the schema and
// a real sample payload.
func (p *tcalyDecodeProcessor) handleDescStream(msg *service.Message, stream *streamState, payload []byte) (service.MessageBatch, error) {
	var d descStreamPayload
	if _, err := unmarshalWarnUnknown(p.logger, "desc_stream", payload, &d,
		"source", "layout", "cycleTime", "dcTime", "isEvtBsdStream", "isMetaStream",
		"dataSize", "systemId", "samplesPerBuffer", "version", "fmtVersion",
		"cycleTimeNs", "utcTimeOffs", "timeZoneInfo",
	); err != nil {
		return nil, fmt.Errorf("tcaly_decode: parse desc_stream on %s: %w", stream.baseTopic, err)
	}

	out := msg.Copy()
	out.SetStructuredMut(d.toMap())
	out.MetaSetImmut(p.schemaMetaKey, service.ImmutableAny{V: descStreamSchemaAny})
	out.MetaSet(p.subjectMetaKey, p.subjectForStatic("stream_description"))
	out.MetaSet(p.recordTypeMetaKey, recordTypeDescStream)
	out.MetaSet(p.baseTopicMetaKey, stream.baseTopic)
	return service.MessageBatch{out}, nil
}

// handleStatus decodes <base_topic>/Bin/Tx/Status, a periodic JSON
// heartbeat — see static_schemas.go for the schema and a real sample
// payload.
func (p *tcalyDecodeProcessor) handleStatus(msg *service.Message, stream *streamState, payload []byte) (service.MessageBatch, error) {
	var s statusPayload
	if _, err := unmarshalWarnUnknown(p.logger, "status", payload, &s,
		"status", "currentTime", "statusChangeTime", "messageCount",
	); err != nil {
		return nil, fmt.Errorf("tcaly_decode: parse status on %s: %w", stream.baseTopic, err)
	}
	body, err := s.toMap()
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: normalize status on %s: %w", stream.baseTopic, err)
	}

	out := msg.Copy()
	out.SetStructuredMut(body)
	out.MetaSetImmut(p.schemaMetaKey, service.ImmutableAny{V: statusSchemaAny})
	out.MetaSet(p.subjectMetaKey, p.subjectForStatic("status"))
	out.MetaSet(p.recordTypeMetaKey, recordTypeStatus)
	out.MetaSet(p.baseTopicMetaKey, stream.baseTopic)
	return service.MessageBatch{out}, nil
}

// handleDescSystem decodes <base_topic>/Desc, a device/system descriptor —
// a sibling of Bin/Tx/* rather than nested under it. See static_schemas.go
// for the schema and a real sample payload.
func (p *tcalyDecodeProcessor) handleDescSystem(msg *service.Message, stream *streamState, payload []byte) (service.MessageBatch, error) {
	var d descSystemPayload
	present, err := unmarshalWarnUnknown(p.logger, "desc_system", payload, &d,
		"Timestamp", "Online", "SystemIdAlias", "DeviceInfo", "Location",
	)
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: parse desc_system on %s: %w", stream.baseTopic, err)
	}
	body, err := d.toMap(present)
	if err != nil {
		return nil, fmt.Errorf("tcaly_decode: normalize desc_system on %s: %w", stream.baseTopic, err)
	}

	out := msg.Copy()
	out.SetStructuredMut(body)
	out.MetaSetImmut(p.schemaMetaKey, service.ImmutableAny{V: descSystemSchemaAny})
	out.MetaSet(p.subjectMetaKey, p.subjectForStatic("system_description"))
	out.MetaSet(p.recordTypeMetaKey, recordTypeDescSystem)
	out.MetaSet(p.baseTopicMetaKey, stream.baseTopic)
	return service.MessageBatch{out}, nil
}

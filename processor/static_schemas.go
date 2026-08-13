package processor

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// Record-type metadata values. "data" is decoded dynamically per-layout
// (see common_schema.go); the rest describe fixed JSON shapes published by
// TwinCAT Analytics itself, whose structure changes only with the
// TwinCAT/Logger software version, not per PLC program — so their schemas
// are hand-authored once below rather than inferred at runtime, and shared
// across every configured stream rather than computed per base_topic.
const (
	recordTypeData         = "data"
	recordTypeSymbolsEvent = "symbols_event"
	recordTypeDescStream   = "desc_stream"
	recordTypeStatus       = "status"
	recordTypeDescSystem   = "desc_system"
)

// timeLayout matches TwinCAT's observed ISO-8601-with-numeric-offset
// timestamps, e.g. "2026-08-12T15:45:09.773+10:00".
const timeLayout = time.RFC3339Nano

// parseOptionalTime parses s as timeLayout, treating an empty string as
// "not yet set" (TwinCAT's convention for e.g. statusChangeTime before the
// first status transition) rather than an error.
func parseOptionalTime(s string) (*time.Time, error) {
	if s == "" {
		return nil, nil
	}
	t, err := time.Parse(timeLayout, s)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// timeMillisOrNil converts an optional *time.Time to epoch millis, or nil —
// matching the same "explicit JSON null over an absent key" convention
// enum decoding uses in common_schema.go, required for avro.raw_json mode
// to see a real null for a nullable field rather than a missing map key.
func timeMillisOrNil(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixMilli()
}

// lowerGUID normalizes a GUID string TwinCAT already emits without braces
// (unlike layout.GUID.String()'s Windows/COM textual form) to canonical
// lowercase RFC4122 form.
func lowerGUID(s string) string {
	return strings.ToLower(s)
}

func timestampMillisSchema(name string) schema.Common {
	return schema.Common{
		Name: name,
		Type: schema.Timestamp,
		Logical: &schema.LogicalParams{
			Timestamp: &schema.TimestampParams{Unit: schema.TimeUnitMillis, AdjustToUTC: true},
		},
	}
}

func mustSchema(c schema.Common) *schema.Common {
	if err := c.Validate(); err != nil {
		panic(fmt.Sprintf("tcaly_decode: invalid static schema %q: %v", c.Name, err))
	}
	return &c
}

func mustSchemaAny(c *schema.Common) map[string]any {
	m, ok := c.ToAny().(map[string]any)
	if !ok {
		panic(fmt.Sprintf("tcaly_decode: static schema %q ToAny() returned %T, want map[string]any", c.Name, c.ToAny()))
	}
	return m
}

// ---------------------------------------------------------------------------
// symbols_event: upgrades handleSymbols' previously ad hoc JSON body into a
// proper Avro-eligible record.
// ---------------------------------------------------------------------------

var symbolsEventSchema = mustSchema(schema.Common{
	Type: schema.Object,
	Children: []schema.Common{
		{Name: "base_topic", Type: schema.String},
		{Name: "guid", Type: schema.UUID},
		{Name: "field_count", Type: schema.Int32},
		{Name: "sample_bytes", Type: schema.Int64},
	},
})

var symbolsEventSchemaAny = mustSchemaAny(symbolsEventSchema)

// ---------------------------------------------------------------------------
// desc_stream: <base_topic>/Bin/Tx/Desc — describes the binary wire format
// of the paired Symbols/Data streams. Real payload (SimpleTypeTest fixture):
//
//	{"source":"TwinCAT Analytics Logger","layout":"484D8A1F-...","cycleTime":100000,
//	 "dcTime":false,"isEvtBsdStream":false,"isMetaStream":false,"dataSize":2346,
//	 "systemId":"CA0DA57A-...","samplesPerBuffer":32,"version":"3.3.339.0",
//	 "fmtVersion":"1.2","cycleTimeNs":10000000,"utcTimeOffs":11.0,
//	 "timeZoneInfo":{"bias":-600,"standardName":"...","standardDate":{...}, ...}}
// ---------------------------------------------------------------------------

type sysTimePayload struct {
	WYear         int32 `json:"wYear"`
	WMonth        int32 `json:"wMonth"`
	WDayOfWeek    int32 `json:"wDayOfWeek"`
	WDay          int32 `json:"wDay"`
	WHour         int32 `json:"wHour"`
	WMinute       int32 `json:"wMinute"`
	WSecond       int32 `json:"wSecond"`
	WMilliseconds int32 `json:"wMilliseconds"`
}

func (s sysTimePayload) toMap() map[string]any {
	return map[string]any{
		"wYear": s.WYear, "wMonth": s.WMonth, "wDayOfWeek": s.WDayOfWeek, "wDay": s.WDay,
		"wHour": s.WHour, "wMinute": s.WMinute, "wSecond": s.WSecond, "wMilliseconds": s.WMilliseconds,
	}
}

var sysTimeSchema = schema.Common{
	Type: schema.Object,
	Children: []schema.Common{
		{Name: "wYear", Type: schema.Int32}, {Name: "wMonth", Type: schema.Int32},
		{Name: "wDayOfWeek", Type: schema.Int32}, {Name: "wDay", Type: schema.Int32},
		{Name: "wHour", Type: schema.Int32}, {Name: "wMinute", Type: schema.Int32},
		{Name: "wSecond", Type: schema.Int32}, {Name: "wMilliseconds", Type: schema.Int32},
	},
}

type timeZoneInfoPayload struct {
	Bias         int32          `json:"bias"`
	StandardName string         `json:"standardName"`
	StandardDate sysTimePayload `json:"standardDate"`
	StandardBias int32          `json:"standardBias"`
	DaylightName string         `json:"daylightName"`
	DaylightDate sysTimePayload `json:"daylightDate"`
	DaylightBias int32          `json:"daylightBias"`
}

func (t timeZoneInfoPayload) toMap() map[string]any {
	return map[string]any{
		"bias": t.Bias, "standardName": t.StandardName, "standardDate": t.StandardDate.toMap(),
		"standardBias": t.StandardBias, "daylightName": t.DaylightName, "daylightDate": t.DaylightDate.toMap(),
		"daylightBias": t.DaylightBias,
	}
}

var timeZoneInfoSchemaFields = func(name string) schema.Common {
	sd, dd := sysTimeSchema, sysTimeSchema
	sd.Name, dd.Name = "standardDate", "daylightDate"
	return schema.Common{
		Name: name,
		Type: schema.Object,
		Children: []schema.Common{
			{Name: "bias", Type: schema.Int32},
			{Name: "standardName", Type: schema.String},
			sd,
			{Name: "standardBias", Type: schema.Int32},
			{Name: "daylightName", Type: schema.String},
			dd,
			{Name: "daylightBias", Type: schema.Int32},
		},
	}
}

type descStreamPayload struct {
	Source           string              `json:"source"`
	Layout           string              `json:"layout"`
	CycleTime        int64               `json:"cycleTime"`
	DCTime           bool                `json:"dcTime"`
	IsEvtBsdStream   bool                `json:"isEvtBsdStream"`
	IsMetaStream     bool                `json:"isMetaStream"`
	DataSize         int64               `json:"dataSize"`
	SystemID         string              `json:"systemId"`
	SamplesPerBuffer int32               `json:"samplesPerBuffer"`
	Version          string              `json:"version"`
	FmtVersion       string              `json:"fmtVersion"`
	CycleTimeNs      int64               `json:"cycleTimeNs"`
	UtcTimeOffs      float64             `json:"utcTimeOffs"`
	TimeZoneInfo     timeZoneInfoPayload `json:"timeZoneInfo"`
}

func (d descStreamPayload) toMap() map[string]any {
	return map[string]any{
		"source": d.Source, "layout": lowerGUID(d.Layout), "cycleTime": d.CycleTime,
		"dcTime": d.DCTime, "isEvtBsdStream": d.IsEvtBsdStream, "isMetaStream": d.IsMetaStream,
		"dataSize": d.DataSize, "systemId": lowerGUID(d.SystemID), "samplesPerBuffer": d.SamplesPerBuffer,
		"version": d.Version, "fmtVersion": d.FmtVersion, "cycleTimeNs": d.CycleTimeNs,
		"utcTimeOffs": d.UtcTimeOffs, "timeZoneInfo": d.TimeZoneInfo.toMap(),
	}
}

var descStreamSchema = mustSchema(schema.Common{
	Type: schema.Object,
	Children: []schema.Common{
		{Name: "source", Type: schema.String},
		{Name: "layout", Type: schema.UUID},
		{Name: "cycleTime", Type: schema.Int64},
		{Name: "dcTime", Type: schema.Boolean},
		{Name: "isEvtBsdStream", Type: schema.Boolean},
		{Name: "isMetaStream", Type: schema.Boolean},
		{Name: "dataSize", Type: schema.Int64},
		{Name: "systemId", Type: schema.UUID},
		{Name: "samplesPerBuffer", Type: schema.Int32},
		{Name: "version", Type: schema.String},
		{Name: "fmtVersion", Type: schema.String},
		{Name: "cycleTimeNs", Type: schema.Int64},
		{Name: "utcTimeOffs", Type: schema.Float64},
		timeZoneInfoSchemaFields("timeZoneInfo"),
	},
})

var descStreamSchemaAny = mustSchemaAny(descStreamSchema)

// ---------------------------------------------------------------------------
// status: <base_topic>/Bin/Tx/Status — periodic JSON heartbeat. Real payload:
//
//	{"status":"Run","currentTime":"2026-08-12T15:49:09.773+10:00",
//	 "statusChangeTime":"","messageCount":76}
//
// statusChangeTime is an empty string before the first transition, not a
// valid timestamp — modeled as an optional (nullable) field, not an error.
// ---------------------------------------------------------------------------

type statusPayload struct {
	Status           string `json:"status"`
	CurrentTime      string `json:"currentTime"`
	StatusChangeTime string `json:"statusChangeTime"`
	MessageCount     int64  `json:"messageCount"`
}

func (s statusPayload) toMap() (map[string]any, error) {
	current, err := parseOptionalTime(s.CurrentTime)
	if err != nil {
		return nil, fmt.Errorf("currentTime: %w", err)
	}
	changed, err := parseOptionalTime(s.StatusChangeTime)
	if err != nil {
		return nil, fmt.Errorf("statusChangeTime: %w", err)
	}
	return map[string]any{
		"status":           s.Status,
		"currentTime":      timeMillisOrNil(current),
		"statusChangeTime": timeMillisOrNil(changed),
		"messageCount":     s.MessageCount,
	}, nil
}

var statusSchema = mustSchema(func() schema.Common {
	changeTime := timestampMillisSchema("statusChangeTime")
	changeTime.Optional = true
	return schema.Common{
		Type: schema.Object,
		Children: []schema.Common{
			{Name: "status", Type: schema.String},
			timestampMillisSchema("currentTime"),
			changeTime,
			{Name: "messageCount", Type: schema.Int64},
		},
	}
}())

var statusSchemaAny = mustSchemaAny(statusSchema)

// ---------------------------------------------------------------------------
// desc_system: <base_topic>/Desc — device/system descriptor, a sibling of
// Bin/Tx/* rather than nested under it. Real payload:
//
//	{"Timestamp":"2026-08-12T15:45:09.773+10:00","Online":true,
//	 "DeviceInfo":{"TwinCATVersion":"3.1.4026"},
//	 "Location":{"Address":"","Latitude":"","Longitude":""}}
//
// Latitude/Longitude are strings on the wire (usually empty) — kept as
// String rather than coerced to a numeric type that couldn't hold "".
// ---------------------------------------------------------------------------

type deviceInfoPayload struct {
	TwinCATVersion string `json:"TwinCATVersion"`
}

// Latitude/Longitude are observed as an empty string "" in one deployment's
// fixture and as a JSON null in another's live capture — two different
// "no value" conventions for the same thing. nilIfEmpty collapses both to
// the same explicit-null representation: Go's encoding/json leaves a plain
// (non-pointer) string field at its zero value "" for both an absent key
// and an explicit null, so no pointer type is needed to tell them apart.
type locationPayload struct {
	Address   string `json:"Address"`
	Latitude  string `json:"Latitude"`
	Longitude string `json:"Longitude"`
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

type descSystemPayload struct {
	Timestamp     string            `json:"Timestamp"`
	Online        bool              `json:"Online"`
	SystemIdAlias string            `json:"SystemIdAlias"`
	DeviceInfo    deviceInfoPayload `json:"DeviceInfo"`
	Location      locationPayload   `json:"Location"`
}

// toMap builds the JSON body. DeviceInfo/Location are only populated when
// their keys were actually present in the source payload (see present,
// from unmarshalWarnUnknown) — a sparse {"Online":false} shape (very
// likely an MQTT LWT message for an offline/disconnected stream) must
// serialize as explicit nulls for those fields, not a struct of Go
// zero-value empty strings that could be mistaken for real (if blank)
// device/location data. SystemIdAlias is similarly optional — observed
// present on one real deployment's stream, absent from another's.
func (d descSystemPayload) toMap(present map[string]bool) (map[string]any, error) {
	ts, err := parseOptionalTime(d.Timestamp)
	if err != nil {
		return nil, fmt.Errorf("Timestamp: %w", err)
	}
	m := map[string]any{
		"Timestamp":     timeMillisOrNil(ts),
		"Online":        d.Online,
		"SystemIdAlias": nilIfEmpty(d.SystemIdAlias),
		"DeviceInfo":    nil,
		"Location":      nil,
	}
	if present["DeviceInfo"] {
		m["DeviceInfo"] = map[string]any{"TwinCATVersion": d.DeviceInfo.TwinCATVersion}
	}
	if present["Location"] {
		m["Location"] = map[string]any{
			"Address":   d.Location.Address,
			"Latitude":  nilIfEmpty(d.Location.Latitude),
			"Longitude": nilIfEmpty(d.Location.Longitude),
		}
	}
	return m, nil
}

var descSystemSchema = mustSchema(func() schema.Common {
	ts := timestampMillisSchema("Timestamp")
	ts.Optional = true
	systemIDAlias := schema.Common{Name: "SystemIdAlias", Type: schema.String, Optional: true}
	latitude := schema.Common{Name: "Latitude", Type: schema.String, Optional: true}
	longitude := schema.Common{Name: "Longitude", Type: schema.String, Optional: true}
	return schema.Common{
		Type: schema.Object,
		Children: []schema.Common{
			ts,
			{Name: "Online", Type: schema.Boolean},
			systemIDAlias,
			{
				Name: "DeviceInfo", Type: schema.Object, Optional: true,
				Children: []schema.Common{{Name: "TwinCATVersion", Type: schema.String}},
			},
			{
				Name: "Location", Type: schema.Object, Optional: true,
				Children: []schema.Common{
					{Name: "Address", Type: schema.String},
					latitude,
					longitude,
				},
			},
		},
	}
}())

var descSystemSchemaAny = mustSchemaAny(descSystemSchema)

// unmarshalWarnUnknown decodes payload into v using plain (lenient)
// json.Unmarshal — an unrecognized field must never break a live pipeline,
// since these hand-maintained schemas track the TwinCAT/Logger software
// version, which can drift independently of this plugin's release cycle
// (confirmed in practice: a live capture from a newer Logger version added
// a top-level "compWidth" field to Bin/Tx/Desc that an earlier fixture
// didn't have). It's still a real tripwire, just a soft one: any top-level
// key not in known is logged as a warning via logger, so drift is visible
// and actionable without dropping data over it.
//
// The returned set names exactly the top-level keys actually present in
// payload, letting callers distinguish "field present but zero-valued"
// from "field absent" — needed for e.g. desc_system's sparse
// {"Online":false} shape (very likely an MQTT Last Will and Testament
// message published by the broker when the real publisher disconnects
// uncleanly), where DeviceInfo/Location being absent should serialize as
// an explicit null, not a struct of empty strings that could be mistaken
// for real (if blank) data.
func unmarshalWarnUnknown(logger *service.Logger, kind string, payload []byte, v any, known ...string) (present map[string]bool, err error) {
	if err := json.Unmarshal(payload, v); err != nil {
		return nil, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(payload, &raw); err != nil {
		return nil, nil // v already decoded fine; nothing more to add
	}
	knownSet := make(map[string]bool, len(known))
	for _, k := range known {
		knownSet[k] = true
	}
	present = make(map[string]bool, len(raw))
	for k := range raw {
		present[k] = true
		if !knownSet[k] {
			logger.Warnf("tcaly_decode: %s payload has an unrecognized field %q — the TwinCAT/Logger software version may have changed; the hand-authored schema may need updating", kind, k)
		}
	}
	return present, nil
}

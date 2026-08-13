package processor

import (
	"context"
	"testing"
)

// Real payloads captured live from a running DynamicTypeTest stream
// (Desc, Status) and from the SimpleTypeTest fixture (Bin/Tx/Desc).
const (
	realDescStreamJSON = `{"source":"TwinCAT Analytics Logger","layout":"484D8A1F-D18B-D9BC-F993-4B2D1E838941","cycleTime":100000,"dcTime":false,"isEvtBsdStream":false,"isMetaStream":false,"dataSize":2346,"systemId":"CA0DA57A-C274-91BC-5ADC-CFFC14280809","samplesPerBuffer":32,"version":"3.3.339.0","fmtVersion":"1.2","cycleTimeNs":10000000,"utcTimeOffs":11.0,"timeZoneInfo":{"bias":-600,"standardName":"AUS Eastern Standard Time","standardDate":{"wYear":0,"wMonth":4,"wDayOfWeek":0,"wDay":1,"wHour":3,"wMinute":0,"wSecond":0,"wMilliseconds":0},"standardBias":0,"daylightName":"AUS Eastern Summer Time","daylightDate":{"wYear":0,"wMonth":10,"wDayOfWeek":0,"wDay":1,"wHour":2,"wMinute":0,"wSecond":0,"wMilliseconds":0},"daylightBias":-60}}`

	realStatusJSON = `{"status":"Run","currentTime":"2026-08-12T15:49:09.773+10:00","statusChangeTime":"","messageCount":76}`

	realDescSystemJSON = `{"Timestamp":"2026-08-12T15:45:09.773+10:00","Online":true,"DeviceInfo":{"TwinCATVersion":"3.1.4026"},"Location":{"Address":"","Latitude":"","Longitude":""}}`

	// From a live capture against a newer Logger version (3.4.47.0) than
	// the fixture above (3.3.339.0) — carries an extra top-level
	// "compWidth" field the hand-authored schema doesn't know about. This
	// broke the pipeline in production the first time it was seen (fixed by
	// switching from a strict/rejecting unmarshal to unmarshalWarnUnknown).
	realDescStreamWithUnknownFieldJSON = `{"source":"TwinCAT Analytics Logger","layout":"689F78D3-2536-15AA-8CD1-0782F0460A49","cycleTime":1000000,"dcTime":false,"isEvtBsdStream":false,"isMetaStream":false,"dataSize":628,"systemId":"D7F18B49-15D8-D520-43FA-8E0C871FC83F","samplesPerBuffer":32,"version":"3.4.47.0","fmtVersion":"1.2","compWidth":8,"cycleTimeNs":100000000,"utcTimeOffs":10.0,"timeZoneInfo":{"bias":-600,"standardName":"AUS Eastern Standard Time","standardDate":{"wYear":0,"wMonth":4,"wDayOfWeek":0,"wDay":1,"wHour":3,"wMinute":0,"wSecond":0,"wMilliseconds":0},"standardBias":0,"daylightName":"AUS Eastern Daylight Time","daylightDate":{"wYear":0,"wMonth":10,"wDayOfWeek":0,"wDay":1,"wHour":2,"wMinute":0,"wSecond":0,"wMilliseconds":0},"daylightBias":-60}}`
)

func TestHandleDescStream(t *testing.T) {
	const baseTopic = "Devices/DynamicTypeTest/CyclicStream_1"
	p := newTestProcessor(t, baseTopic)

	msg := newMQTTMessage(baseTopic+descStreamSuffix, []byte(realDescStreamJSON))
	batch, err := p.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("Process(desc_stream): %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("got %d messages, want 1", len(batch))
	}
	m := batch[0]
	if rt, _ := m.MetaGet("tcaly_record_type"); rt != recordTypeDescStream {
		t.Fatalf("tcaly_record_type = %q, want %q", rt, recordTypeDescStream)
	}
	if subj, _ := m.MetaGet("tcaly_subject"); subj != "com.siyka.twincat_analytics.stream_description" {
		t.Fatalf("tcaly_subject = %q, want the shared desc_stream subject", subj)
	}
	if _, ok := m.MetaGetImmut("schema"); !ok {
		t.Fatal("missing schema metadata")
	}

	structured, err := m.AsStructured()
	if err != nil {
		t.Fatalf("AsStructured: %v", err)
	}
	body, ok := structured.(map[string]any)
	if !ok {
		t.Fatalf("body is %T, want map[string]any", structured)
	}
	if body["layout"] != "484d8a1f-d18b-d9bc-f993-4b2d1e838941" {
		t.Errorf(`body["layout"] = %v, want lowercased canonical GUID`, body["layout"])
	}
	if _, isInt64 := body["cycleTime"].(int64); !isInt64 {
		t.Errorf(`body["cycleTime"] is %T, want int64 (must match the Avro long schema field)`, body["cycleTime"])
	}
	tz, ok := body["timeZoneInfo"].(map[string]any)
	if !ok {
		t.Fatalf(`body["timeZoneInfo"] is %T, want map[string]any`, body["timeZoneInfo"])
	}
	if tz["standardName"] != "AUS Eastern Standard Time" {
		t.Errorf(`timeZoneInfo["standardName"] = %v`, tz["standardName"])
	}

	if err := descStreamSchema.Validate(); err != nil {
		t.Fatalf("descStreamSchema.Validate: %v", err)
	}
}

// TestHandleDescStreamUnknownFieldDoesNotBreakPipeline is a regression test
// for a real production incident: a desc_stream payload from a newer
// Logger version carried an extra "compWidth" field the hand-authored
// schema didn't know about. Process() must still succeed (with a warning
// logged, not asserted here) rather than error the message — an errored
// message here has no schema/subject/record_type metadata set at all and
// falls through to the output un-encoded with a garbage topic/key.
func TestHandleDescStreamUnknownFieldDoesNotBreakPipeline(t *testing.T) {
	const baseTopic = "Devices/DynamicTypeTest/CyclicStream_1"
	p := newTestProcessor(t, baseTopic)

	msg := newMQTTMessage(baseTopic+descStreamSuffix, []byte(realDescStreamWithUnknownFieldJSON))
	batch, err := p.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("Process(desc_stream with unknown field) must not error, got: %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("got %d messages, want 1", len(batch))
	}
	if rt, _ := batch[0].MetaGet("tcaly_record_type"); rt != recordTypeDescStream {
		t.Fatalf("tcaly_record_type = %q, want %q (message must be fully processed, not passed through un-decoded)", rt, recordTypeDescStream)
	}
	if _, ok := batch[0].MetaGetImmut("schema"); !ok {
		t.Fatal("missing schema metadata — message must still be Avro-eligible despite the unknown field")
	}
	structured, err := batch[0].AsStructured()
	if err != nil {
		t.Fatalf("AsStructured: %v", err)
	}
	body := structured.(map[string]any)
	if body["version"] != "3.4.47.0" {
		t.Errorf(`body["version"] = %v, want "3.4.47.0" (known fields must still decode correctly)`, body["version"])
	}
	if _, present := body["compWidth"]; present {
		t.Error(`body should not carry "compWidth" — it isn't in the hand-authored schema`)
	}
}

func TestHandleStatusEmptyStatusChangeTimeIsNull(t *testing.T) {
	const baseTopic = "Devices/DynamicTypeTest/CyclicStream_1"
	p := newTestProcessor(t, baseTopic)

	msg := newMQTTMessage(baseTopic+statusSuffix, []byte(realStatusJSON))
	batch, err := p.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("Process(status): %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("got %d messages, want 1", len(batch))
	}
	structured, err := batch[0].AsStructured()
	if err != nil {
		t.Fatalf("AsStructured: %v", err)
	}
	body := structured.(map[string]any)

	if body["status"] != "Run" {
		t.Errorf(`body["status"] = %v, want "Run"`, body["status"])
	}
	if _, present := body["statusChangeTime"]; !present {
		t.Fatal(`body missing "statusChangeTime" key entirely — must be explicit null, not absent`)
	}
	if body["statusChangeTime"] != nil {
		t.Errorf(`body["statusChangeTime"] = %v, want nil (empty string on the wire means "not yet set")`, body["statusChangeTime"])
	}
	if _, isInt64 := body["currentTime"].(int64); !isInt64 {
		t.Errorf(`body["currentTime"] is %T, want int64 epoch millis`, body["currentTime"])
	}
}

func TestHandleDescSystem(t *testing.T) {
	const baseTopic = "Devices/DynamicTypeTest/CyclicStream_1"
	p := newTestProcessor(t, baseTopic)

	msg := newMQTTMessage(baseTopic+descSystemSuffix, []byte(realDescSystemJSON))
	batch, err := p.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("Process(desc_system): %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("got %d messages, want 1", len(batch))
	}
	if rt, _ := batch[0].MetaGet("tcaly_record_type"); rt != recordTypeDescSystem {
		t.Fatalf("tcaly_record_type = %q, want %q", rt, recordTypeDescSystem)
	}
	structured, err := batch[0].AsStructured()
	if err != nil {
		t.Fatalf("AsStructured: %v", err)
	}
	body := structured.(map[string]any)
	deviceInfo, ok := body["DeviceInfo"].(map[string]any)
	if !ok || deviceInfo["TwinCATVersion"] != "3.1.4026" {
		t.Errorf(`body["DeviceInfo"] = %v`, body["DeviceInfo"])
	}
	location, ok := body["Location"].(map[string]any)
	if !ok || location["Latitude"] != nil {
		t.Errorf(`body["Location"]["Latitude"] = %v, want nil (empty string on the wire means "no value")`, location["Latitude"])
	}
	if body["SystemIdAlias"] != nil {
		t.Errorf(`body["SystemIdAlias"] = %v, want nil (not present on this payload)`, body["SystemIdAlias"])
	}
}

// TestHandleDescSystemActiveAndLWT exercises a payload shape observed in
// the field: an active stream (full descriptor, SystemIdAlias present,
// Latitude/Longitude sent as JSON null rather than "") and an inactive one
// — {"Online":false}, an MQTT Last Will and Testament the broker publishes
// on a disconnected client's behalf (confirmed empirically against a real
// deployment: active streams show Online:true with full data, inactive
// ones show exactly this). Values below are synthetic.
func TestHandleDescSystemActiveAndLWT(t *testing.T) {
	const baseTopic = "Devices/ExampleLine/CyclicStream_1"
	p := newTestProcessor(t, baseTopic)

	t.Run("active_stream", func(t *testing.T) {
		const exampleJSON = `{"Timestamp":"2026-08-11T11:53:59.307+10:00","Online":true,"SystemIdAlias":"example-line-01","DeviceInfo":{"TwinCATVersion":"3.1"},"Location":{"Address":"1 Example Street, Example Town, VIC 3000, Australia","Latitude":null,"Longitude":null}}`

		batch, err := p.Process(context.Background(), newMQTTMessage(baseTopic+descSystemSuffix, []byte(exampleJSON)))
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if len(batch) != 1 {
			t.Fatalf("got %d messages, want 1", len(batch))
		}
		structured, err := batch[0].AsStructured()
		if err != nil {
			t.Fatalf("AsStructured: %v", err)
		}
		body := structured.(map[string]any)
		if body["SystemIdAlias"] != "example-line-01" {
			t.Errorf(`body["SystemIdAlias"] = %v, want "example-line-01"`, body["SystemIdAlias"])
		}
		location := body["Location"].(map[string]any)
		if location["Latitude"] != nil {
			t.Errorf(`location["Latitude"] = %v, want nil (was JSON null on the wire)`, location["Latitude"])
		}
		if location["Address"] != "1 Example Street, Example Town, VIC 3000, Australia" {
			t.Errorf(`location["Address"] = %v`, location["Address"])
		}
	})

	t.Run("inactive_stream_lwt", func(t *testing.T) {
		const lwtJSON = `{"Online":false}`

		batch, err := p.Process(context.Background(), newMQTTMessage(baseTopic+descSystemSuffix, []byte(lwtJSON)))
		if err != nil {
			t.Fatalf("Process(LWT payload) must not error, got: %v", err)
		}
		if len(batch) != 1 {
			t.Fatalf("got %d messages, want 1", len(batch))
		}
		structured, err := batch[0].AsStructured()
		if err != nil {
			t.Fatalf("AsStructured: %v", err)
		}
		body := structured.(map[string]any)
		if body["Online"] != false {
			t.Errorf(`body["Online"] = %v, want false`, body["Online"])
		}
		if body["DeviceInfo"] != nil {
			t.Errorf(`body["DeviceInfo"] = %v, want nil (absent from the LWT payload)`, body["DeviceInfo"])
		}
		if body["Location"] != nil {
			t.Errorf(`body["Location"] = %v, want nil (absent from the LWT payload)`, body["Location"])
		}
	})
}

func TestSymbolsEventHasSchemaAndSubject(t *testing.T) {
	const baseTopic = "Devices/SimpleTypeTest"
	p := newTestProcessor(t, baseTopic)
	symbols := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "symbols")

	batch, err := p.Process(context.Background(), newMQTTMessage(baseTopic+symbolsSuffix, symbols))
	if err != nil {
		t.Fatalf("Process(symbols): %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("got %d messages, want 1", len(batch))
	}
	if _, ok := batch[0].MetaGetImmut("schema"); !ok {
		t.Fatal("symbols_event missing schema metadata")
	}
	if subj, _ := batch[0].MetaGet("tcaly_subject"); subj != "com.siyka.twincat_analytics.symbols_event" {
		t.Fatalf("tcaly_subject = %q, want the shared symbols_event subject", subj)
	}
}

func TestStaticSchemasAreValid(t *testing.T) {
	for name, s := range map[string]interface{ Validate() error }{
		"symbolsEventSchema": symbolsEventSchema,
		"descStreamSchema":   descStreamSchema,
		"statusSchema":       statusSchema,
		"descSystemSchema":   descSystemSchema,
	} {
		if err := s.Validate(); err != nil {
			t.Errorf("%s.Validate(): %v", name, err)
		}
	}
}

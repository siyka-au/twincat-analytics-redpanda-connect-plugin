package processor

import (
	"context"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestMatchTopicLongestPrefix(t *testing.T) {
	streams := []*streamState{
		newStreamState("Devices/Line1", 16),
		newStreamState("Devices/Line1/Sub", 16),
	}
	sortStreamsByBaseTopicLenDesc(streams)

	s, kind := matchTopic("Devices/Line1/Sub/Bin/Tx/Symbols", streams)
	if s == nil || s.baseTopic != "Devices/Line1/Sub" {
		t.Fatalf("expected longest-prefix match on Devices/Line1/Sub, got %+v", s)
	}
	if kind != topicSymbols {
		t.Fatalf("kind = %v, want topicSymbols", kind)
	}

	s, kind = matchTopic("Devices/Line1/Bin/Tx/Data", streams)
	if s == nil || s.baseTopic != "Devices/Line1" {
		t.Fatalf("expected match on Devices/Line1, got %+v", s)
	}
	if kind != topicData {
		t.Fatalf("kind = %v, want topicData", kind)
	}

	s, kind = matchTopic("Unrelated/Bin/Tx/Data", streams)
	if s != nil || kind != topicNone {
		t.Fatalf("expected no match, got %+v/%v", s, kind)
	}
}

func newTestProcessor(t *testing.T, baseTopics ...string) *tcalyDecodeProcessor {
	t.Helper()

	yamlLines := "base_topics:\n"
	for _, bt := range baseTopics {
		yamlLines += "  - base_topic: \"" + bt + "\"\n"
	}

	conf, err := configSpec().ParseYAML(yamlLines, nil)
	if err != nil {
		t.Fatalf("ParseYAML: %v", err)
	}
	proc, err := newTcalyDecodeProcessor(conf, service.MockResources())
	if err != nil {
		t.Fatalf("newTcalyDecodeProcessor: %v", err)
	}
	p, ok := proc.(*tcalyDecodeProcessor)
	if !ok {
		t.Fatalf("constructor returned %T, want *tcalyDecodeProcessor", proc)
	}
	return p
}

func newMQTTMessage(topic string, payload []byte) *service.Message {
	msg := service.NewMessage(payload)
	msg.MetaSet("mqtt_topic", topic)
	return msg
}

func TestProcessSymbolsThenData(t *testing.T) {
	const baseTopic = "Devices/SimpleTypeTest"
	p := newTestProcessor(t, baseTopic)

	symbols := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "symbols")
	data := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "data")

	symMsg := newMQTTMessage(baseTopic+symbolsSuffix, symbols)
	batch, err := p.Process(context.Background(), symMsg)
	if err != nil {
		t.Fatalf("Process(symbols): %v", err)
	}
	if len(batch) != 1 {
		t.Fatalf("Process(symbols) returned %d messages, want 1 (the symbols_event)", len(batch))
	}
	if rt, _ := batch[0].MetaGet("tcaly_record_type"); rt != "symbols_event" {
		t.Fatalf("tcaly_record_type = %q, want symbols_event", rt)
	}
	symbolsGUID, _ := batch[0].MetaGet("tcaly_guid")
	if symbolsGUID == "" {
		t.Fatal("symbols_event: empty tcaly_guid")
	}
	if strings.ContainsAny(symbolsGUID, "{}") || symbolsGUID != strings.ToLower(symbolsGUID) {
		t.Fatalf("tcaly_guid = %q, want canonical RFC4122 form (lowercase, no braces)", symbolsGUID)
	}

	dataMsg := newMQTTMessage(baseTopic+dataSuffix, data)
	batch, err = p.Process(context.Background(), dataMsg)
	if err != nil {
		t.Fatalf("Process(data): %v", err)
	}
	if len(batch) == 0 {
		t.Fatal("Process(data) returned no messages after layout was registered")
	}
	for i, m := range batch {
		if rt, _ := m.MetaGet("tcaly_record_type"); rt != "data" {
			t.Fatalf("sample %d: tcaly_record_type = %q, want data", i, rt)
		}
		if _, ok := m.MetaGetImmut("schema"); !ok {
			t.Fatalf("sample %d: missing schema metadata", i)
		}
		if subj, _ := m.MetaGet("tcaly_subject"); subj == "" {
			t.Fatalf("sample %d: empty tcaly_subject", i)
		}
		if guid, _ := m.MetaGet("tcaly_guid"); guid != symbolsGUID {
			t.Fatalf("sample %d: tcaly_guid = %q, want %q (must match the symbols_event that registered this layout)", i, guid, symbolsGUID)
		}
		structured, err := m.AsStructured()
		if err != nil {
			t.Fatalf("sample %d: AsStructured: %v", i, err)
		}
		if _, ok := structured.(map[string]any)["ts"]; !ok {
			t.Fatalf("sample %d: body missing ts field", i)
		}
	}
}

func TestProcessDataBeforeSymbolsBuffers(t *testing.T) {
	const baseTopic = "Devices/SimpleTypeTest"
	p := newTestProcessor(t, baseTopic)

	symbols := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "symbols")
	data := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "data")

	// Data arrives first: should be silently buffered, no output, no error.
	dataMsg := newMQTTMessage(baseTopic+dataSuffix, data)
	batch, err := p.Process(context.Background(), dataMsg)
	if err != nil {
		t.Fatalf("Process(data before symbols): %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("Process(data before symbols) returned %d messages, want 0 (buffered)", len(batch))
	}

	// Symbols arrives: should flush exactly the buffered data as part of
	// this single Process() call's returned batch.
	symMsg := newMQTTMessage(baseTopic+symbolsSuffix, symbols)
	batch, err = p.Process(context.Background(), symMsg)
	if err != nil {
		t.Fatalf("Process(symbols): %v", err)
	}
	if len(batch) < 2 {
		t.Fatalf("Process(symbols) after buffered data returned %d messages, want >= 2 (symbols_event + >=1 flushed sample)", len(batch))
	}
	if rt, _ := batch[0].MetaGet("tcaly_record_type"); rt != "symbols_event" {
		t.Fatalf("batch[0] tcaly_record_type = %q, want symbols_event", rt)
	}
	for i, m := range batch[1:] {
		if rt, _ := m.MetaGet("tcaly_record_type"); rt != "data" {
			t.Fatalf("flushed sample %d: tcaly_record_type = %q, want data", i, rt)
		}
	}
}

func TestProcessUnmatchedTopicIsFiltered(t *testing.T) {
	p := newTestProcessor(t, "Devices/SimpleTypeTest")
	msg := newMQTTMessage("Unrelated/Bin/Tx/Data", []byte("irrelevant"))
	batch, err := p.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("Process(unmatched): %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("Process(unmatched) returned %d messages, want 0", len(batch))
	}
}

func TestProcessMissingTopicMetaErrors(t *testing.T) {
	p := newTestProcessor(t, "Devices/SimpleTypeTest")
	msg := service.NewMessage([]byte("no metadata set"))
	if _, err := p.Process(context.Background(), msg); err == nil {
		t.Fatal("Process() with no mqtt_topic metadata should error")
	}
}

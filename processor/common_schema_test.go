package processor

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/siyka-au/twincat-analytics-go/layout"
	"github.com/siyka-au/twincat-analytics-go/parser"
)

// fixturesRoot points at twincat-analytics-go's real captured binary
// streams, checked out as a sibling of this repo (see go.mod's replace
// directive for the same sibling-checkout assumption).
const fixturesRoot = "../../twincat-analytics-go/testdata/fixtures"

// readFirstFixtureFile reads the lexicographically-first *.bin file in
// <fixturesRoot>/<fixture>/captures/<capture>/<kind>/.
func readFirstFixtureFile(t *testing.T, fixture, capture, kind string) []byte {
	t.Helper()
	dir := filepath.Join(fixturesRoot, fixture, "captures", capture, kind)
	matches, err := filepath.Glob(filepath.Join(dir, "*.bin"))
	if err != nil || len(matches) == 0 {
		t.Fatalf("no *.bin files found in %s: %v", dir, err)
	}
	data, err := os.ReadFile(matches[0])
	if err != nil {
		t.Fatalf("read %s: %v", matches[0], err)
	}
	return data
}

func loadLayout(t *testing.T, fixture, capture string) *layout.Layout {
	t.Helper()
	raw := readFirstFixtureFile(t, fixture, capture, "symbols")
	stream, err := parser.ParseSymbolStream(raw)
	if err != nil {
		t.Fatalf("ParseSymbolStream(%s/%s): %v", fixture, capture, err)
	}
	return layout.NewLayoutFromStream(stream)
}

func TestLayoutToCommonSchema(t *testing.T) {
	cases := []struct {
		fixture, capture string
	}{
		{"SimpleTypeTest", "capture-202602270534"},
		{"StructTypeTest", "capture-20260623T0456"},
		{"ArrayAccessTest", "capture-202602270608"},
		{"DynamicTypeTest", "capture-202602270555"},
		{"EventTest", "capture-202602270619"},
	}

	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			l := loadLayout(t, tc.fixture, tc.capture)
			if len(l.Fields) == 0 {
				t.Fatalf("layout for %s has no fields", tc.fixture)
			}

			schema, err := layoutToCommonSchema(l)
			if err != nil {
				t.Fatalf("layoutToCommonSchema: %v", err)
			}
			if err := schema.Validate(); err != nil {
				t.Fatalf("schema.Validate: %v", err)
			}

			// One "ts" field plus one per top-level layout field.
			if got, want := len(schema.Children), len(l.Fields)+1; got != want {
				t.Fatalf("schema has %d children, want %d (ts + %d fields)", got, want, len(l.Fields))
			}
			if schema.Children[0].Name != "ts" {
				t.Fatalf("first schema child = %q, want \"ts\"", schema.Children[0].Name)
			}

			schemaAny, ok := schema.ToAny().(map[string]any)
			if !ok {
				t.Fatalf("ToAny() returned %T, want map[string]any", schema.ToAny())
			}
			if schemaAny["type"] != "OBJECT" {
				t.Fatalf(`ToAny()["type"] = %v, want "OBJECT"`, schemaAny["type"])
			}
		})
	}
}

func TestSanitizeAvroFieldName(t *testing.T) {
	cases := map[string]string{
		"Main.var_bool": "Main_var_bool",
		"GVL.speed":     "GVL_speed",
		"already_valid": "already_valid",
		"9leadingdigit": "_9leadingdigit",
		"":              "_",
		"Weird Name!!":  "Weird_Name__",
	}
	for in, want := range cases {
		if got := sanitizeAvroFieldName(in); got != want {
			t.Errorf("sanitizeAvroFieldName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSanitizeSubjectComponent(t *testing.T) {
	got := sanitizeSubjectComponent("Devices/Line1/CyclicStream_1")
	want := "devices.line1.cyclicstream_1"
	if got != want {
		t.Errorf("sanitizeSubjectComponent(...) = %q, want %q", got, want)
	}
}

func TestSampleToMapRoundTrip(t *testing.T) {
	l := loadLayout(t, "SimpleTypeTest", "capture-202602270534")
	raw := readFirstFixtureFile(t, "SimpleTypeTest", "capture-202602270534", "data")

	dm, err := layout.ParseDataMessage(raw)
	if err != nil {
		t.Fatalf("ParseDataMessage: %v", err)
	}
	if len(dm.Samples) == 0 {
		t.Fatal("data message has no samples")
	}

	values := l.ParseSample(dm.Samples[0].Raw)
	body := sampleToMap(l, 1234, values)

	if body["ts"] != int64(1234) {
		t.Fatalf(`body["ts"] = %v, want 1234`, body["ts"])
	}
	if len(body) != len(values)+1 {
		t.Fatalf("body has %d keys, want %d (ts + %d fields)", len(body), len(values)+1, len(values))
	}
}

package processor

import (
	"sort"
	"sync"

	"github.com/siyka-au/twincat-analytics-go/layout"
)

// streamState holds all per-base-topic decode state: the layout registry,
// the pending-data queue for out-of-order buffering, and a cache of the
// benthos common schema built for each registered layout. Scoped per base
// topic (rather than one global registry keyed by GUID) so unrelated
// TwinCAT streams stay independent, and the Avro subject name — which must
// vary per base topic even though every stream shares one physical Kafka
// topic — is always unambiguous to compute.
type streamState struct {
	baseTopic   string
	subjectBase string // sanitized baseTopic, used to build the Avro subject name

	mu       sync.Mutex
	registry *layout.Registry
	pending  *layout.PendingQueue
	schemas  map[layout.GUID]map[string]any // cached schema.Common.ToAny() per GUID
}

func newStreamState(baseTopic string, pendingQueueSize int) *streamState {
	return &streamState{
		baseTopic:   baseTopic,
		subjectBase: sanitizeSubjectComponent(baseTopic),
		registry:    layout.NewRegistry(),
		pending:     layout.NewPendingQueue(pendingQueueSize),
		schemas:     make(map[layout.GUID]map[string]any),
	}
}

func (s *streamState) cacheSchema(guid layout.GUID, schemaAny map[string]any) {
	s.mu.Lock()
	s.schemas[guid] = schemaAny
	s.mu.Unlock()
}

func (s *streamState) cachedSchema(guid layout.GUID) (map[string]any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.schemas[guid]
	return v, ok
}

// sortStreamsByBaseTopicLenDesc sorts streams longest-base-topic-first so
// matchTopic's prefix scan picks the most specific configured stream first,
// even if an operator configures overlapping base topics (e.g.
// "Devices/Line1" and "Devices/Line1/Sub").
func sortStreamsByBaseTopicLenDesc(streams []*streamState) {
	sort.Slice(streams, func(i, j int) bool {
		return len(streams[i].baseTopic) > len(streams[j].baseTopic)
	})
}

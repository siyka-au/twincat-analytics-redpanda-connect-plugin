package processor

import "strings"

type topicKind int

const (
	topicNone topicKind = iota
	topicSymbols
	topicData
	// topicDescStream is <base_topic>/Bin/Tx/Desc — a JSON descriptor of the
	// binary wire format itself (cycle time, GUIDs, fmtVersion, etc.).
	topicDescStream
	// topicStatus is <base_topic>/Bin/Tx/Status — a periodic JSON heartbeat.
	topicStatus
	// topicDescSystem is <base_topic>/Desc — a JSON device/system descriptor,
	// a sibling of Bin/Tx/* rather than nested under it.
	topicDescSystem
)

const (
	symbolsSuffix    = "/Bin/Tx/Symbols"
	dataSuffix       = "/Bin/Tx/Data"
	descStreamSuffix = "/Bin/Tx/Desc"
	statusSuffix     = "/Bin/Tx/Status"
	descSystemSuffix = "/Desc"
)

// matchTopic finds the streamState whose base topic is a prefix of topic,
// then classifies the remaining suffix. streams must be pre-sorted by
// descending base-topic length (see sortStreamsByBaseTopicLenDesc) so a more
// specific base topic always wins over a shorter one that also matches.
func matchTopic(topic string, streams []*streamState) (*streamState, topicKind) {
	for _, s := range streams {
		if !strings.HasPrefix(topic, s.baseTopic+"/") {
			continue
		}
		switch topic[len(s.baseTopic):] {
		case symbolsSuffix:
			return s, topicSymbols
		case dataSuffix:
			return s, topicData
		case descStreamSuffix:
			return s, topicDescStream
		case statusSuffix:
			return s, topicStatus
		case descSystemSuffix:
			return s, topicDescSystem
		}
	}
	return nil, topicNone
}

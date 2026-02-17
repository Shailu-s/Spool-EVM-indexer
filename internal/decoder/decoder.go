package decoder

import (
	"bytes"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// DecodedEvent is a single decoded log (event name + indexed + data as map).
type DecodedEvent struct {
	EventName string
	Log       types.Log
	Args      map[string]interface{} // decoded args by name
	RawData   []byte                 // optional raw data
}

// Decoder turns raw logs into decoded events using ABI.
type Decoder interface {
	// Decode returns decoded event or nil if this decoder doesn't handle the log.
	Decode(log types.Log) (*DecodedEvent, error)
}

// MatchFunc returns true if the log should be handled by a decoder.
type MatchFunc func(log types.Log) bool

// Router selects a Decoder by matching rules (e.g. ByAddress, ByTopic0, ByTopicCount).
type Router struct {
	rules []struct {
		match   MatchFunc
		decoder Decoder
	}
}

// NewRouter creates a new decoder router.
func NewRouter() *Router {
	return &Router{}
}

// Register adds a rule: when match(log) is true, use decoder.
func (r *Router) Register(match MatchFunc, decoder Decoder) {
	r.rules = append(r.rules, struct {
		match   MatchFunc
		decoder Decoder
	}{match: match, decoder: decoder})
}

// Decode finds the first matching decoder and decodes the log.
func (r *Router) Decode(log types.Log) (*DecodedEvent, error) {
	for _, rule := range r.rules {
		if rule.match(log) {
			return rule.decoder.Decode(log)
		}
	}
	return nil, nil // no decoder; skip or pass through as raw
}

// ByAddress returns a MatchFunc that matches logs from the given address.
func ByAddress(address string) MatchFunc {
	return func(log types.Log) bool {
		return len(log.Address.Bytes()) > 0 && addressEquals(log.Address.Hex(), address)
	}
}

// ByTopic0 returns a MatchFunc that matches logs with the given topic0.
func ByTopic0(topic0 string) MatchFunc {
	return func(log types.Log) bool {
		if len(log.Topics) == 0 {
			return false
		}
		return topicEquals(log.Topics[0].Hex(), topic0)
	}
}

// ByTopicCount returns a MatchFunc that matches by number of topics (e.g. 3 for ERC20 Transfer).
func ByTopicCount(count int) MatchFunc {
	return func(log types.Log) bool {
		return len(log.Topics) == count
	}
}

// And combines match funcs (all must be true).
func And(fns ...MatchFunc) MatchFunc {
	return func(log types.Log) bool {
		for _, fn := range fns {
			if !fn(log) {
				return false
			}
		}
		return true
	}
}

func addressEquals(a, b string) bool {
	return normalizeHex(a) == normalizeHex(b)
}

func topicEquals(a, b string) bool {
	return normalizeHex(a) == normalizeHex(b)
}

func normalizeHex(s string) string {
	if len(s) >= 2 && (s[0:2] == "0x" || s[0:2] == "0X") {
		s = s[2:]
	}
	// lowercase for comparison
	b := make([]byte, len(s))
	for i := range s {
		c := s[i]
		if c >= 'A' && c <= 'F' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// ABIDecoder decodes logs using a contract ABI.
type ABIDecoder struct {
	abi     abi.ABI
	eventID string // optional: which event name to decode (empty = try all)
}

// NewABIDecoder builds a decoder from a JSON ABI string.
func NewABIDecoder(abiJSON string) (*ABIDecoder, error) {
	a, err := abi.JSON(bytes.NewReader([]byte(abiJSON)))
	if err != nil {
		return nil, err
	}
	return &ABIDecoder{abi: a}, nil
}

// Decode implements Decoder.
func (d *ABIDecoder) Decode(log types.Log) (*DecodedEvent, error) {
	if len(log.Topics) == 0 {
		return nil, nil
	}
	event, err := d.abi.EventByID(log.Topics[0])
	if err != nil {
		return nil, nil // not our event
	}
	args := make(map[string]interface{})
	if err := d.abi.UnpackIntoMap(args, event.Name, log.Data); err != nil {
		return nil, err
	}
	// indexed args are in topics[1:] — store as hex; address is 20 bytes right-aligned in 32
	for i, indexed := range event.Inputs {
		if !indexed.Indexed {
			continue
		}
		idx := i + 1
		if idx >= len(log.Topics) {
			break
		}
		t := log.Topics[idx]
		switch indexed.Type.T {
		case abi.AddressTy:
			args[indexed.Name] = common.BytesToAddress(t.Bytes()).Hex()
		case abi.IntTy, abi.UintTy:
			args[indexed.Name] = t.Big().String()
		default:
			args[indexed.Name] = t.Hex()
		}
	}
	return &DecodedEvent{
		EventName: event.Name,
		Log:       log,
		Args:      args,
		RawData:   log.Data,
	}, nil
}

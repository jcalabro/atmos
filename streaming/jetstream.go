package streaming

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
)

// Jetstream event kind constants.
const (
	JetstreamKindCommit   = "commit"
	JetstreamKindAccount  = "account"
	JetstreamKindIdentity = "identity"
)

// Jetstream commit operation constants.
const (
	JetstreamOpCreate = "create"
	JetstreamOpUpdate = "update"
	JetstreamOpDelete = "delete"
)

// JetstreamEvent is the top-level JSON envelope from a Jetstream server.
type JetstreamEvent struct {
	DID    string `json:"did"`
	TimeUS int64  `json:"time_us"`
	// Cursor is the jetstream-v2 monotonic per-event sequence number.
	// JSON numbers up to 2^53 are exactly representable; v2 seq values
	// won't approach that ceiling for centuries. Omitted from the wire
	// when zero so legacy v1 frames (which never carried a seq) don't
	// gain a misleading "cursor":0.
	Cursor   uint64                                  `json:"cursor,omitempty"`
	Kind     string                                  `json:"kind"`
	Commit   *JetstreamCommit                        `json:"commit,omitempty"`
	Account  *comatproto.SyncSubscribeRepos_Account  `json:"account,omitempty"`
	Identity *comatproto.SyncSubscribeRepos_Identity `json:"identity,omitempty"`
}

// JetstreamCommit describes a single record mutation in a Jetstream event.
type JetstreamCommit struct {
	Rev        string          `json:"rev"`
	Operation  string          `json:"operation"`
	Collection string          `json:"collection"`
	RKey       string          `json:"rkey"`
	Record     json.RawMessage `json:"record,omitempty"`
	CID        string          `json:"cid,omitempty"`
}

// JetstreamError represents an error frame from a Jetstream server.
// Error frames have an "error" key at the top level instead of "kind".
type JetstreamError struct {
	ErrorType string `json:"error"`
	Message   string `json:"message"`
}

func (e *JetstreamError) Error() string {
	return fmt.Sprintf("jetstream: %s: %s", e.ErrorType, e.Message)
}

type jetstreamEventCommitAlloc struct {
	evt    JetstreamEvent
	commit JetstreamCommit
	strBuf [192]byte
}

// decodeJetstreamFrame decodes a Jetstream JSON text frame into an Event
// without reflection overhead. Error frames are returned as *JetstreamError errors.
func decodeJetstreamFrame(data []byte) (Event, error) {
	pos, err := cbor.ReadJSONObjectStart(data, 0)
	if err != nil {
		return Event{}, fmt.Errorf("decode jetstream frame: %w", err)
	}

	alloc := &jetstreamEventCommitAlloc{}
	strPos := 0
	var hasCommit bool
	var errorType, errMsg string

	first := true
	for {
		if end, ok := cbor.ReadJSONObjectEnd(data, pos); ok {
			pos = end
			break
		}
		if !first {
			pos = cbor.SkipJSONWS(data, pos)
			if pos >= len(data) || data[pos] != ',' {
				return Event{}, errors.New("decode jetstream frame: expected ',' or '}'")
			}
			pos = cbor.SkipJSONWS(data, pos+1)
			if pos < len(data) && data[pos] == '}' {
				return Event{}, errors.New("decode jetstream frame: trailing comma")
			}
		}
		first = false

		var keyBytes []byte
		keyBytes, pos, err = cbor.ReadJSONKeyBytes(data, pos)
		if err != nil {
			return Event{}, fmt.Errorf("decode jetstream frame: %w", err)
		}
		switch string(keyBytes) {
		case "did":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				alloc.evt.DID, pos, err = readJetstreamString(data, pos, alloc, &strPos)
			}
		case "time_us":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				alloc.evt.TimeUS, pos, err = cbor.ReadJSONInt(data, pos)
			}
		case "cursor":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				alloc.evt.Cursor, pos, err = readJetstreamUint64(data, pos)
			}
		case "kind":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				alloc.evt.Kind, pos, err = readJetstreamKind(data, pos)
			}
		case "commit":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				pos, err = decodeJetstreamCommitAt(data, pos, alloc, &strPos)
				hasCommit = true
			}
		case "account":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				var acc comatproto.SyncSubscribeRepos_Account
				pos, err = acc.UnmarshalJSONAt(data, pos)
				if err == nil {
					alloc.evt.Account = &acc
				}
			}
		case "identity":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				var ident comatproto.SyncSubscribeRepos_Identity
				pos, err = ident.UnmarshalJSONAt(data, pos)
				if err == nil {
					alloc.evt.Identity = &ident
				}
			}
		case "error":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				errorType, pos, err = cbor.ReadJSONString(data, pos)
			}
		case "message":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				errMsg, pos, err = cbor.ReadJSONString(data, pos)
			}
		default:
			pos, err = cbor.SkipJSONValue(data, pos)
		}
		if err != nil {
			return Event{}, fmt.Errorf("decode jetstream frame: %w", err)
		}
	}

	if rest := cbor.SkipJSONWS(data, pos); rest != len(data) {
		return Event{}, fmt.Errorf("decode jetstream frame: %d trailing bytes", len(data)-rest)
	}

	if errorType != "" {
		return Event{}, &JetstreamError{
			ErrorType: errorType,
			Message:   errMsg,
		}
	}

	if hasCommit {
		alloc.evt.Commit = &alloc.commit
	}

	switch alloc.evt.Kind {
	case JetstreamKindCommit:
		return Event{Jetstream: &alloc.evt}, nil
	case JetstreamKindAccount:
		evt := Event{
			Jetstream: &alloc.evt,
			Account:   alloc.evt.Account,
		}
		if alloc.evt.Account != nil {
			evt.Seq = alloc.evt.Account.Seq
		}
		return evt, nil
	case JetstreamKindIdentity:
		evt := Event{
			Jetstream: &alloc.evt,
			Identity:  alloc.evt.Identity,
		}
		if alloc.evt.Identity != nil {
			evt.Seq = alloc.evt.Identity.Seq
		}
		return evt, nil
	default:
		if alloc.evt.Kind == "" {
			return Event{}, errors.New("decode jetstream frame: missing kind field")
		}
		return Event{}, &UnknownFrameError{T: alloc.evt.Kind, Op: 1, Seq: alloc.evt.TimeUS, Frame: data}
	}
}

func decodeJetstreamCommitAt(data []byte, pos int, alloc *jetstreamEventCommitAlloc, strPos *int) (int, error) {
	jc := &alloc.commit
	pos, err := cbor.ReadJSONObjectStart(data, pos)
	if err != nil {
		return 0, err
	}
	first := true
	for {
		if end, ok := cbor.ReadJSONObjectEnd(data, pos); ok {
			return end, nil
		}
		if !first {
			pos = cbor.SkipJSONWS(data, pos)
			if pos >= len(data) || data[pos] != ',' {
				return 0, errors.New("expected ',' or '}' in commit object")
			}
			pos = cbor.SkipJSONWS(data, pos+1)
			if pos < len(data) && data[pos] == '}' {
				return 0, errors.New("trailing comma in commit object")
			}
		}
		first = false

		var keyBytes []byte
		keyBytes, pos, err = cbor.ReadJSONKeyBytes(data, pos)
		if err != nil {
			return 0, err
		}
		switch string(keyBytes) {
		case "rev":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				jc.Rev, pos, err = readJetstreamString(data, pos, alloc, strPos)
			}
		case "operation":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				jc.Operation, pos, err = readJetstreamOp(data, pos)
			}
		case "collection":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				jc.Collection, pos, err = readJetstreamString(data, pos, alloc, strPos)
			}
		case "rkey":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				jc.RKey, pos, err = readJetstreamString(data, pos, alloc, strPos)
			}
		case "record":
			start := cbor.SkipJSONWS(data, pos)
			pos, err = cbor.SkipJSONValue(data, start)
			if err == nil {
				jc.Record = json.RawMessage(data[start:pos:pos])
			}
		case "cid":
			if cbor.IsJSONNull(data, pos) {
				pos, err = cbor.SkipJSONNull(data, pos)
			} else {
				jc.CID, pos, err = readJetstreamString(data, pos, alloc, strPos)
			}
		default:
			pos, err = cbor.SkipJSONValue(data, pos)
		}
		if err != nil {
			return 0, err
		}
	}
}

func readJetstreamString(data []byte, pos int, alloc *jetstreamEventCommitAlloc, strPos *int) (string, int, error) {
	pos = cbor.SkipJSONWS(data, pos)
	if pos < len(data) && data[pos] == '"' {
		start := pos + 1
		end := start
		for end < len(data) {
			c := data[end]
			if c == '"' {
				n := end - start
				if n == 0 {
					return "", end + 1, nil
				}
				if *strPos+n <= len(alloc.strBuf) {
					off := *strPos
					copy(alloc.strBuf[off:off+n], data[start:end])
					*strPos = off + n
					return unsafe.String(&alloc.strBuf[off], n), end + 1, nil
				}
				return string(data[start:end]), end + 1, nil
			}
			if c == '\\' || c < 0x20 {
				break
			}
			end++
		}
	}
	return cbor.ReadJSONString(data, pos)
}

func readJetstreamKind(data []byte, pos int) (string, int, error) {
	pos = cbor.SkipJSONWS(data, pos)
	if pos+8 <= len(data) && string(data[pos:pos+8]) == `"commit"` {
		return JetstreamKindCommit, pos + 8, nil
	}
	if pos+9 <= len(data) && string(data[pos:pos+9]) == `"account"` {
		return JetstreamKindAccount, pos + 9, nil
	}
	if pos+10 <= len(data) && string(data[pos:pos+10]) == `"identity"` {
		return JetstreamKindIdentity, pos + 10, nil
	}
	return cbor.ReadJSONString(data, pos)
}

func readJetstreamOp(data []byte, pos int) (string, int, error) {
	pos = cbor.SkipJSONWS(data, pos)
	if pos+8 <= len(data) {
		switch string(data[pos : pos+8]) {
		case `"create"`:
			return JetstreamOpCreate, pos + 8, nil
		case `"update"`:
			return JetstreamOpUpdate, pos + 8, nil
		case `"delete"`:
			return JetstreamOpDelete, pos + 8, nil
		}
	}
	return cbor.ReadJSONString(data, pos)
}

func readJetstreamUint64(data []byte, pos int) (uint64, int, error) {
	pos = cbor.SkipJSONWS(data, pos)
	start := pos
	var acc uint64
	for pos < len(data) {
		d := data[pos] - '0'
		if d > 9 {
			break
		}
		if acc > (math.MaxUint64-uint64(d))/10 {
			return 0, 0, fmt.Errorf("json: uint64 overflow at pos %d", start)
		}
		acc = acc*10 + uint64(d)
		pos++
	}
	if pos == start {
		return 0, 0, fmt.Errorf("json: expected uint64 at pos %d", start)
	}
	return acc, pos, nil
}

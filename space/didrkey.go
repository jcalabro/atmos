package space

import (
	"fmt"
	"strings"

	"github.com/jcalabro/atmos"
)

// DIDToRecordKey encodes a DID as a valid ATProto RecordKey, escaping any
// percent-encoded port in did:web ("did:web:host%3A2583" -> "did:web:host:2583").
func DIDToRecordKey(did atmos.DID) (atmos.RecordKey, error) {
	if _, err := atmos.ParseDID(string(did)); err != nil {
		return "", fmt.Errorf("space: invalid DID: %w", err)
	}
	s := string(did)
	if strings.HasPrefix(s, "did:web:") {
		s = strings.ReplaceAll(s, "%3A", ":")
		s = strings.ReplaceAll(s, "%3a", ":")
	}
	rk, err := atmos.ParseRecordKey(s)
	if err != nil {
		return "", fmt.Errorf("space: DID cannot be encoded as record key: %w", err)
	}
	return rk, nil
}

// RecordKeyToDID decodes a RecordKey produced by DIDToRecordKey back into a DID,
// restoring percent-encoded did:web ports ("did:web:host:2583" -> "did:web:host%3A2583").
func RecordKeyToDID(rkey atmos.RecordKey) (atmos.DID, error) {
	s := string(rkey)
	if rest, ok := strings.CutPrefix(s, "did:web:"); ok {
		if colon := strings.IndexByte(rest, ':'); colon > 0 {
			port := rest[colon+1:]
			if isASCIIAllDigits(port) {
				s = "did:web:" + rest[:colon] + "%3A" + port
			}
		}
	}
	d, err := atmos.ParseDID(s)
	if err != nil {
		return "", fmt.Errorf("space: invalid DID record key: %w", err)
	}
	return d, nil
}

func isASCIIAllDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

package cbor

import "errors"

// ValidateATProtoRecord verifies that data conforms to the AT Protocol record
// CBOR encoding: a single canonically encoded DAG-CBOR map with no
// floating-point values and no trailing bytes. It checks wire encoding only and
// does not validate Lexicon fields such as "$type".
func ValidateATProtoRecord(data []byte) error {
	if len(data) == 0 {
		return errUnexpectedEnd
	}
	if data[0]>>5 != majorMap {
		return errors.New("cbor: ATProto record must be a CBOR map")
	}
	end, err := skipContainer(data, 0, false)
	if err != nil {
		return err
	}
	return CheckTrailingData(end, len(data))
}

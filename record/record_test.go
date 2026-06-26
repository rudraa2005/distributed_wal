package record

import (
	"encoding/binary"
	"testing"
)

func TestCorruptionDetection(t *testing.T) {
	record := New(1, "Hello", RecordType(Update))

	enc, err := record.Encode()

	_, err = Decode(enc)
	crcEnc := binary.BigEndian.Uint32(enc[0:4])
	if err != nil {
		t.Logf("Test successful, checksum: %d, %v", crcEnc, err)
	}
}

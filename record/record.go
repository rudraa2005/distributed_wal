package record

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

type Record struct {
	LSN     uint64
	Type    RecordType
	Payload []byte
	CRC32   uint32
}

type RecordType uint8

const (
	Insert RecordType = iota
	Update
	Delete
	Commit
	Abort
	Checkpoint
)

func New(lsn uint64, payload string, recordType RecordType) *Record {

	return &Record{
		LSN:     lsn,
		Type:    recordType,
		Payload: []byte(payload),
	}
}

func (record *Record) Encode() ([]byte, error) {
	buf := make([]byte, 17+len(record.Payload))

	binary.BigEndian.PutUint64(buf[4:12], record.LSN)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(record.Payload)))
	buf[16] = byte(record.Type)
	copy(buf[17:], record.Payload)
	fmt.Printf("buf len = %d\n", len(buf))
	fmt.Printf("buf bytes = %v\n", buf)

	checksum := crc32.ChecksumIEEE(buf[4:])
	fmt.Printf("Checksum: %d", checksum)
	binary.BigEndian.PutUint32(buf[0:4], checksum)

	return buf, nil
}

func Decode(data []byte) (*Record, error) {
	if len(data) < 17 {
		return nil, fmt.Errorf("data has fewer bytes than expected")
	}

	lsn := binary.BigEndian.Uint64(data[4:12])
	recordType := RecordType(data[16])
	crc := binary.BigEndian.Uint32(data[0:4])
	length := binary.BigEndian.Uint32(data[12:16])
	end := int(17 + length)
	if int(end) > len(data) {
		return nil, fmt.Errorf("file corrupted")
	}
	payload := data[17:end]
	checksum := crc32.ChecksumIEEE(data[4:end])
	if checksum != crc {
		return nil, fmt.Errorf("Checksum invalid, file corrupted")
	}

	return &Record{CRC32: crc, LSN: lsn, Type: RecordType(recordType), Payload: payload}, nil
}

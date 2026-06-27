package segment

import (
	"distributed_wal/record"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"time"
)

type Segment struct {
	MagicBytes  uint32
	SegmentID   uint64
	FirstLSN    uint64
	CreatedAt   int64
	File        *os.File
	CRC32       uint32
	maxSize     uint64
	WriteOffset int64
	LastLSN     uint64
}

const Magic uint32 = 0x4457414C

func New(first_lsn uint64, segment_id uint64, path string) (*Segment, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	const maxSize = 64 << 20
	err = file.Truncate(int64(maxSize))
	if err != nil {
		file.Close()
		return nil, err
	}
	createdAt := time.Now().Unix()

	tmpbuf := make([]byte, 32)
	binary.BigEndian.PutUint32(tmpbuf[0:4], Magic)
	binary.BigEndian.PutUint64(tmpbuf[4:12], segment_id)
	binary.BigEndian.PutUint64(tmpbuf[12:20], first_lsn)
	binary.BigEndian.PutUint64(tmpbuf[20:28], uint64(createdAt))

	checksum := crc32.ChecksumIEEE(tmpbuf[0:28])
	binary.BigEndian.PutUint32(tmpbuf[28:32], checksum)

	writeOffset := int64(32)
	_, err = file.Write(tmpbuf)
	if err != nil {
		file.Close()
		return nil, err
	}
	err = file.Sync()
	if err != nil {
		file.Close()
		return nil, err
	}

	return &Segment{
		MagicBytes:  Magic,
		SegmentID:   segment_id,
		FirstLSN:    first_lsn,
		CreatedAt:   createdAt,
		File:        file,
		CRC32:       checksum,
		maxSize:     uint64(maxSize),
		WriteOffset: writeOffset,
	}, nil

}

func OpenSegment(path string) (*Segment, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	header := make([]byte, 32)
	_, err = io.ReadFull(file, header)
	if err != nil {
		return nil, err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != Magic {
		return nil, fmt.Errorf("Magic is not same")
	}
	segment_id := binary.BigEndian.Uint64(header[4:12])
	first_lsn := binary.BigEndian.Uint64(header[12:20])
	created_at := binary.BigEndian.Uint64(header[20:28])
	checksum := binary.BigEndian.Uint32(header[28:32])

	crc := crc32.ChecksumIEEE(header[0:28])
	if crc != checksum {
		return nil, fmt.Errorf("Checksum error: %v", checksum)
	}

	offset := int64(32)
	lastLSN := first_lsn - 1
	header2 := make([]byte, 17)
	for {
		_, err := file.ReadAt(header2, offset)
		if err != nil {
			break
		}

		if binary.BigEndian.Uint32(header2[0:4]) == 0 {
			break
		}

		length := binary.BigEndian.Uint32(header2[12:16])

		payload := make([]byte, length)

		_, err = file.ReadAt(payload, offset+17)
		if err != nil {
			break
		}

		recordBytes := append(header2, payload...)

		rec, err := record.Decode(recordBytes)
		if err != nil {
			break
		}
		if rec.LSN != lastLSN+1 {
			break
		}
		lastLSN = rec.LSN
		offset += int64(len(recordBytes))
	}

	return &Segment{
		MagicBytes:  magic,
		SegmentID:   segment_id,
		FirstLSN:    first_lsn,
		CreatedAt:   int64(created_at),
		File:        file,
		CRC32:       checksum,
		WriteOffset: offset,
		maxSize:     64 << 20,
		LastLSN:     lastLSN,
	}, nil
}

func (s *Segment) WriteNoSync(encoded []byte) error {

	if s.WriteOffset+int64(len(encoded)) > int64(s.maxSize) {
		return fmt.Errorf("Size error")
	}

	_, err := s.File.WriteAt(encoded, s.WriteOffset)
	if err != nil {
		return err
	}

	err = s.File.Sync()
	if err != nil {
		return err
	}
	s.WriteOffset += int64(len(encoded))

	return nil
}

func (s *Segment) Write(encoded []byte) error {

	if s.WriteOffset+int64(len(encoded)) >
		int64(s.maxSize) {

		return fmt.Errorf("Size error")
	}

	_, err := s.File.WriteAt(
		encoded,
		s.WriteOffset,
	)

	if err != nil {
		return err
	}

	s.WriteOffset += int64(len(encoded))

	return nil
}

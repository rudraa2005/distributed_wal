package segment

import (
	"distributed_wal/record"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestNewSegment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000001.seg")

	seg, err := New(1, 1, path)
	if err != nil {
		t.Fatal(err)
	}

	_, err = os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	header := make([]byte, 32)

	_, err = io.ReadFull(file, header)
	if err != nil {
		t.Fatal(err)
	}

	magic := binary.BigEndian.Uint32(header[0:4])

	if magic != Magic {
		t.Fatalf("got %x want %x", magic, Magic)
	}

	stored := binary.BigEndian.Uint32(header[28:32])
	computed := crc32.ChecksumIEEE(header[:28])

	if stored != computed {
		t.Fatalf("crc mismatch %v %v", computed, stored)
	}

	if seg.WriteOffset != 32 {
		t.Fatalf("offset=%d want=32", seg.WriteOffset)
	}
}

func TestOpenSegment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000001.seg")

	seg, err := New(1, 1, path)
	if err != nil {
		t.Fatal(err)
	}

	var total int64

	for i := 1; i <= 3; i++ {

		r := record.New(
			uint64(i),
			"Hello",
			record.Update,
		)

		enc, err := r.Encode()
		if err != nil {
			t.Fatal(err)
		}

		err = seg.WriteNoSync(enc)
		if err != nil {
			t.Fatal(err)
		}

		total += int64(len(enc))
	}

	seg.File.Close()

	reopened, err := OpenSegment(path)
	if err != nil {
		t.Fatal(err)
	}

	expected := int64(32) + total

	if reopened.WriteOffset != expected {
		t.Fatalf(
			"got=%d want=%d",
			reopened.WriteOffset,
			expected,
		)
	}

	if reopened.FirstLSN != 1 {
		t.Fatal("bad first lsn")
	}
}

func TestWriteBoundary(t *testing.T) {

	dir := t.TempDir()

	path := filepath.Join(dir, "a.seg")

	seg, err := New(1, 1, path)
	if err != nil {
		t.Fatal(err)
	}

	seg.maxSize = 64

	r := record.New(
		1,
		"HelloHelloHelloHello",
		record.Update,
	)

	enc, _ := r.Encode()

	for {

		err = seg.WriteNoSync(enc)

		if err != nil {

			if err.Error() != "Size error" {
				t.Fatal(err)
			}

			return
		}
	}
}

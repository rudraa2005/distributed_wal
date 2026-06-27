package wal

import (
	"distributed_wal/record"
	"fmt"
	"testing"
)

func TestWALWriteAndRecover(t *testing.T) {
	dir := t.TempDir()

	applied := []uint64{}
	applyFn := func(r *record.Record) error {
		applied = append(applied, r.LSN)
		return nil
	}

	w, err := NewWAL(dir, applyFn)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 10; i++ {
		err := w.Write(fmt.Sprintf("payload-%d", i), record.Insert)
		if err != nil {
			t.Fatal(err)
		}
	}

	w.activeSegment.File.Close()

	w2, err := NewWAL(dir, applyFn)
	if err != nil {
		t.Fatal(err)
	}

	err = w2.Recover()
	if err != nil {
		t.Fatal(err)
	}

	if len(applied) != 10 {
		t.Fatalf("expected 10 records replayed, got %d", len(applied))
	}

	for i, lsn := range applied {
		if lsn != uint64(i+1) {
			t.Fatalf("expected LSN %d at position %d, got %d", i+1, i, lsn)
		}
	}
}

func BenchmarkWALWrite(b *testing.B) {
	dir := b.TempDir()

	w, err := NewWAL(dir, func(r *record.Record) error {
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}

	defer w.activeSegment.File.Close()

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := w.Write("hello world", record.Insert); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWALWriteParallel(b *testing.B) {
	dir := b.TempDir()
	w, err := NewWAL(dir, func(r *record.Record) error { return nil })
	if err != nil {
		b.Fatal(err)
	}
	defer w.activeSegment.File.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := w.Write("parallel-payload", record.Insert)
			if err != nil {
				b.Error(err)
			}
		}
	})
}

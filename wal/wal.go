package wal

import (
	"distributed_wal/record"
	"distributed_wal/segment"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

type ApplyFunc func(r *record.Record) error
type WAL struct {
	mu            sync.Mutex
	dir           string
	applyFunc     ApplyFunc
	activeSegment *segment.Segment
	segments      map[uint64]*segment.Segment
	meta          MetaData
	commitCh      chan *pendingWrite
}

type MetaData struct {
	CurrentSegment       uint64 `json:"current_segment"`
	CurrentOffset        int64  `json:"current_offset"`
	LastLSN              uint64 `json:"last_lsn"`
	LastCheckpointSeg    uint64 `json:"last_checkpoint_segment"`
	LastCheckPointLSN    uint64 `json:"last_checkpoint_lsn"`
	CRC32                uint32 `json:"crc32"`
	LastCheckpointOffset int64  `json:"last_checkpoint_offset"`
}

func NewWAL(dir string, applyfn ApplyFunc) (*WAL, error) {
	err := os.MkdirAll(dir, 0755)
	if err != nil {
		return nil, err
	}

	metaPath := filepath.Join(dir, "meta.json")

	var meta MetaData
	metaData, err := os.ReadFile(metaPath)
	if err == nil {
		err = json.Unmarshal(metaData, &meta)

		if err == nil {
			storedCRC := meta.CRC32
			meta.CRC32 = 0
			b, _ := json.Marshal(meta)
			computed := crc32.ChecksumIEEE(b)
			if computed == storedCRC {
				path := filepath.Join(dir, fmt.Sprintf("%08d.seg", meta.CurrentSegment))
				active, err := segment.OpenSegment(path)
				if err == nil {
					w := &WAL{
						activeSegment: active,
						dir:           dir,
						applyFunc:     applyfn,
						segments:      make(map[uint64]*segment.Segment),
						meta:          meta,
					}
					w.start()
					return w, nil
				}
			}
		}
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var newest string
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".seg" {
			continue
		}
		if e.Name() > newest {
			newest = e.Name()
		}
	}

	if newest == "" {
		path := filepath.Join(dir, "00000001.seg")
		seg, err := segment.New(1, 1, path)
		if err != nil {
			return nil, err
		}
		w := &WAL{
			dir:           dir,
			applyFunc:     applyfn,
			activeSegment: seg,
			segments:      make(map[uint64]*segment.Segment),

			meta: MetaData{
				CurrentSegment: 1,
				CurrentOffset:  32,
				LastLSN:        0,
			},
		}
		w.start()
		return w, nil
	}

	path := filepath.Join(dir, newest)
	seg, err := segment.OpenSegment(path)
	if err != nil {
		return nil, err
	}

	w := &WAL{
		dir:           dir,
		applyFunc:     applyfn,
		activeSegment: seg,
		segments:      make(map[uint64]*segment.Segment),
		meta: MetaData{
			CurrentSegment: seg.SegmentID,
			CurrentOffset:  seg.WriteOffset,
			LastLSN:        seg.LastLSN,
		},
	}

	w.start()

	return w, nil

}

func (w *WAL) Write(payload string, typ record.RecordType) error {

	w.mu.Lock()

	w.meta.LastLSN++

	rec := record.New(
		w.meta.LastLSN,
		payload,
		typ,
	)

	w.mu.Unlock()

	enc, err := rec.Encode()
	if err != nil {
		return err
	}

	pw := &pendingWrite{
		encoded: enc,
		result:  make(chan error, 1),
	}

	w.commitCh <- pw

	return <-pw.result
}

func (w *WAL) rotate() error {
	old := w.activeSegment
	w.segments[old.FirstLSN] = old
	old.File.Close()

	newID := old.SegmentID + 1
	path := filepath.Join(w.dir, fmt.Sprintf("%08d.seg", newID))
	seg, err := segment.New(w.meta.LastLSN, newID, path)

	if err != nil {
		return err
	}

	w.activeSegment = seg
	return nil
}

func (w *WAL) Checkpoint() error {
	// 1. Write checkpoint record
	err := w.Write("", record.Checkpoint)
	if err != nil {
		return err
	}

	w.mu.Lock()
	// 2. Capture the assigned LSN
	lsn := w.meta.LastLSN

	// 3. Update metadata
	w.meta.LastCheckPointLSN = lsn
	w.meta.LastCheckpointSeg = w.activeSegment.SegmentID
	w.meta.LastCheckpointOffset = w.activeSegment.WriteOffset

	// 4. Persist meta.json
	err = w.persistMeta()
	w.mu.Unlock()
	if err != nil {
		return err
	}

	// 5. Delete obsolete segments
	return w.deleteOldSegments()
}

func (w *WAL) deleteOldSegments() error {
	for firstLSN, seg := range w.segments {
		if firstLSN < w.meta.LastCheckPointLSN {
			path := filepath.Join(w.dir, fmt.Sprintf("%08d.seg", seg.SegmentID))
			os.Remove(path)
			delete(w.segments, firstLSN)
		}
	}
	return nil
}

func (w *WAL) persistMeta() error {
	w.meta.CRC32 = 0
	b, err := json.Marshal(w.meta)
	if err != nil {
		return err
	}
	w.meta.CRC32 = crc32.ChecksumIEEE(b)
	data, err := json.Marshal(w.meta)
	if err != nil {
		return err
	}
	metaPath := filepath.Join(w.dir, "meta.json")
	f, err := os.OpenFile(metaPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.Write(data); err != nil {
		return err
	}

	if err = f.Sync(); err != nil {
		return err
	}
	return nil
}

func (w *WAL) Recover() error {

	segID := w.meta.LastCheckpointSeg
	offset := int64(32)

	// Locate checkpoint
	if segID != 0 {

		path := filepath.Join(
			w.dir,
			fmt.Sprintf("%08d.seg", segID),
		)

		seg, err := segment.OpenSegment(path)
		if err != nil {
			return err
		}
		defer seg.File.Close()

		for {

			header := make([]byte, 17)

			_, err := seg.File.ReadAt(header, offset)
			if err != nil {
				return err
			}

			if binary.BigEndian.Uint32(header[0:4]) == 0 {
				return fmt.Errorf("checkpoint not found")
			}

			length := binary.BigEndian.Uint32(header[12:16])

			payload := make([]byte, length)

			_, err = seg.File.ReadAt(
				payload,
				offset+17,
			)
			if err != nil {
				return err
			}

			raw := append(header, payload...)

			rec, err := record.Decode(raw)
			if err != nil {
				return err
			}

			offset += int64(len(raw))

			if rec.Type == record.Checkpoint &&
				rec.LSN == w.meta.LastCheckPointLSN {

				break
			}

		}

	} else {

		segID = 1
		offset = 32

	}

	// Replay phase
	for {

		path := filepath.Join(
			w.dir,
			fmt.Sprintf("%08d.seg", segID),
		)

		seg, err := segment.OpenSegment(path)

		if err != nil {

			// No more segments
			return nil

		}

		for {

			header := make([]byte, 17)

			_, err := seg.File.ReadAt(
				header,
				offset,
			)

			if err != nil {

				break

			}

			if binary.BigEndian.Uint32(header[0:4]) == 0 {

				break

			}

			length := binary.BigEndian.Uint32(
				header[12:16],
			)

			payload := make(
				[]byte,
				length,
			)

			_, err = seg.File.ReadAt(
				payload,
				offset+17,
			)

			if err != nil {

				break

			}

			raw := append(
				header,
				payload...,
			)

			rec, err := record.Decode(raw)

			if err != nil {

				break

			}

			offset += int64(len(raw))

			if rec.Type == record.Checkpoint {

				continue

			}

			if rec.LSN <= w.meta.LastCheckPointLSN {

				continue

			}

			err = w.applyFunc(rec)

			if err != nil {

				seg.File.Close()
				return err

			}

		}

		seg.File.Close()

		segID++

		offset = 32

	}

}

type pendingWrite struct {
	encoded []byte
	result  chan error
}

func (w *WAL) startCommitLoop() {

	for {

		first := <-w.commitCh
		batch := []*pendingWrite{first}

	Collect:
		for len(batch) < 128 {
			select {
			case req := <-w.commitCh:
				batch = append(batch, req)
			default:
				break Collect
			}
		}

		var err error

		for _, req := range batch {
			err = w.activeSegment.WriteNoSync(req.encoded)
			if err != nil {
				break
			}
		}

		if err == nil {
			err = w.activeSegment.File.Sync()
		}
		fmt.Printf("sending result to %d waiters, err=%v\n", len(batch), err)

		for _, req := range batch {
			req.result <- err
			close(req.result)
		}
	}
}

func (w *WAL) start() {
	w.commitCh = make(chan *pendingWrite, 256)
	go w.startCommitLoop()
}

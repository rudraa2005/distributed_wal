┌─────────────────────────────────────────┐
│  CRC32     (4 bytes)                    │
│  LSN       (8 bytes)  ← sequence number │
│  Length    (4 bytes)                    │
│  Type      (1 byte)                     │
│  Payload   (variable)                   │
└─────────────────────────────────────────┘

 - WAL implementations use CRC32 — cyclic redundancy check. It's not cryptographically strong but it's extremely fast and catches accidental corruption reliably.

 - During recovery you track the last valid LSN you saw. Every record you read must have LSN = previous + 1. If you see a gap, or a number that goes backward, or a number lower than expected — that record is stale. Stop there.

- CRC catches corruption. LSN catches stale data and ordering violations. Together they define the valid tail of the log.

- Where does replication need to resume from? → send LSN to replica, it requests everything after that

- A checkpoint is not just a concept. It's a physical record written into the WAL that says:
```
Type: CHECKPOINT
LSN: 8000
Timestamp: ...
```
- When this record exists and is valid, recovery knows: start replay from LSN 8001. Everything before is already in the data file. Segments containing 
  only LSNs below 8000 are now safe to delete.

- So your WAL record types are now:
1. INSERT    → payload is the row data
2. UPDATE    → payload is before/after image
3. DELETE    → payload is the row key
4. COMMIT    → transaction boundary
5. ABORT     → transaction rolled back
6. CHECKPOINT → marks safe replay start point

- Write path:
  encode record → compute CRC32 → append to segment → fsync → return success

- Recovery path:
  find last checkpoint LSN → seek to that segment →  read forward → validate CRC32 → validate LSN sequence → replay until torn record or EOF → done

- Deletion path:
  checkpoint written at LSN N → all segments containing LSN < N → safe to delete

- Instead of one giant append-only file, you split the WAL into fixed-size segment files:
  wal/
  segment-00000001   (full, LSN 1-10000)
  segment-00000002   (full, LSN 10001-20000)
  segment-00000003   (active, LSN 20001-...)

  Each segment is a fixed size — say 64MB. You always append to the active segment. When it fills up, you close it and open a new one.
  When a checkpoint covers LSN 15000, segments 1 and 2 are fully below that LSN. You call unlink() on them. O(1). Done. No copying. No fragmentation. No shifting.
  This is exactly how PostgreSQL, etcd, and RocksDB structure their WAL on disk.

  - Segment header — metadata at the very start of each segment file describing that specific segment:
  ┌─────────────────────────────────────────┐
  │  Magic bytes   (4 bytes) "WAL1"         │
  │  Segment ID    (8 bytes)                │
  │  First LSN     (8 bytes)                │
  │  Created at    (8 bytes)                │
  │  CRC32         (4 bytes)                │
  └─────────────────────────────────────────┘

- Checkpoint record — a normal record written into the log stream periodically, just with Type = RecordCheckpoint. It flows with all other records    in   sequence.
  So the full segment looks like:
  ┌─────────────────────────────────────────┐
  │  Segment Header (fixed, 32 bytes)       │
  ├─────────────────────────────────────────┤
  │  Record: INSERT  LSN 1                  │
  │  Record: INSERT  LSN 2                  │
  │  Record: COMMIT  LSN 3                  │
  │  Record: CHECKPOINT LSN 4               │
  │  Record: UPDATE  LSN 5                  │
  │  ...                                    │
  │  padding zeros until 64MB               │
  └─────────────────────────────────────────┘

- The last applied LSN is NOT stored in meta.json. It's stored in the data file itself — whatever system the WAL is serving.
  Think about it this way. The data file and the WAL are two separate things:
  WAL segments     → append only log of intentions
  Data file        → the actual state of the database
  The data file maintains its own header:
┌─────────────────────────────────────────┐
│  Magic bytes                            │
│  last_applied_lsn   (8 bytes)  ← HERE  │
│  page_count                             │
│  ...                                    │
└─────────────────────────────────────────┘

Every time recovery replays a record and applies it to the data file, it updates last_applied_lsn in the data file header and fsyncs it.
So on startup:
1. meta.json corrupted → fallback to segment scan
2. find last checkpoint LSN from segment scan
3. open data file → read last_applied_lsn = 7800
4. replay all WAL records with LSN > 7800
5. skip everything <= 7800, already applied
meta.json being gone costs you the fast path. You lose nothing else. The data file and the WAL segments together contain everything needed for full recovery.


1. Durability    → fsync after every record write
2. Corruption    → CRC32 on every record
3. Stale data    → LSN sequence validation  
4. Torn writes   → CRC mismatch detection + stop recovery
5. Segment mgmt  → fixed size files + unlink for deletion
6. Fast startup  → meta.json as cache
7. meta corrupt  → fallback segment scan
8. Replay safety → idempotent apply via last_applied_lsn tracking

Recovery path — what happens on restart:
1. read meta.json
   → last_checkpoint_segment = 3
   → last_checkpoint_offset = 9800
   → last_checkpoint_lsn = 8000

2. open segment-00000003
   seek to offset 9800

3. read forward record by record:
   
   read record
       │
       ├── CRC32 mismatch?     → torn write, stop here
       ├── LSN != expected?    → stale data, stop here  
       ├── all zeros?          → padding, stop here
       └── valid record        → replay it, advance expected LSN

4. recovery complete
   system resumes from LSN 8001

Checkpoint path — what happens every N writes:

1. flush all dirty data pages to data file (this is the db's job)

2. write CHECKPOINT record into WAL
   ┌──────────────────────────────────────────┐
   │ CRC32 | LSN | Length | CHECKPOINT | LSN  │
   └──────────────────────────────────────────┘

3. fsync WAL segment

4. update meta.json:
   {
     "current_segment": 3,
     "current_offset": 10240,
     "last_checkpoint_segment": 3,
     "last_checkpoint_offset": 9800,
     "last_checkpoint_lsn": 8000
   }

5. fsync meta.json

6. now safe to delete segments with max_lsn < 8000
   unlink(segment-00000001)
   unlink(segment-00000002)
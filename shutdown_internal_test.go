package litestream

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/superfly/ltx"
)

func shutdownDB(t *testing.T, client ReplicaClient) (*DB, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	sqldb, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{`PRAGMA journal_mode = wal`, `CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`, `INSERT INTO t(data) VALUES (zeroblob(65536))`, `PRAGMA wal_checkpoint(TRUNCATE)`} {
		if _, err := sqldb.ExecContext(t.Context(), query); err != nil {
			t.Fatal(err)
		}
	}
	db := NewDB(path)
	db.MonitorInterval = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = sqldb.Close()
		if db.IsOpen() {
			_ = db.Close(context.Background())
		}
	})
	return db, sqldb
}

func TestDB_SnapshotReaderProtectsCheckpointUntilClose(t *testing.T) {
	db, _ := shutdownDB(t, &testReplicaClient{dir: t.TempDir()})
	_, reader, err := db.SnapshotReader(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if db.chkMu.TryLock() {
		db.chkMu.Unlock()
		t.Error("snapshot reader released checkpoint protection before encoding completed")
	}
	if err := reader.(io.Closer).Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDB_CloseAbortsSnapshotReader(t *testing.T) {
	db, sqldb := shutdownDB(t, &testReplicaClient{dir: t.TempDir()})
	_, reader, err := db.SnapshotReader(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.(io.Closer).Close()
	// Reading one byte leaves the encoder blocked while writing its header.
	if _, err := io.ReadFull(reader, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if err := sqldb.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A closed reader must reject reads before the encoder accesses closed files.
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("read after DB.Close error=%v, want io.ErrClosedPipe", err)
	}
	if _, _, err := db.SnapshotReader(t.Context()); err == nil {
		t.Error("snapshot after shutdown succeeded")
	}
}

type shutdownSnapshotClient struct {
	*testReplicaClient
	reader  io.Reader
	result  error
	blocked chan struct{}
	started chan struct{}
	flushed chan struct{}
	once    sync.Once
}

func (c *shutdownSnapshotClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == SnapshotLevel {
		c.reader = r
		if c.started != nil {
			close(c.started)
		}
		if c.blocked != nil {
			<-c.blocked
		}
		return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID}, c.result
	}
	info, err := c.testReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if c.flushed != nil {
		c.once.Do(func() { close(c.flushed) })
	}
	return info, err
}

func TestDB_SnapshotClosesEarlyBackendReturn(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"success", nil}, {"error", errors.New("upload failed")}} {
		t.Run(tc.name, func(t *testing.T) {
			client := &shutdownSnapshotClient{testReplicaClient: &testReplicaClient{dir: t.TempDir()}, result: tc.err}
			db, _ := shutdownDB(t, client)
			_, err := db.Snapshot(t.Context())
			if !errors.Is(err, tc.err) {
				t.Fatalf("Snapshot error=%v, want %v", err, tc.err)
			}
			defer client.reader.(io.Closer).Close()
			if _, err := client.reader.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatalf("read after Snapshot error=%v, want io.ErrClosedPipe", err)
			}
			select {
			case <-client.reader.(*snapshotReadCloser).done:
			default:
				t.Fatal("Snapshot returned before its encoder completed")
			}
		})
	}
}

func TestStore_CloseFlushesBeforeInterruptibleMonitorWait(t *testing.T) {
	for _, interruption := range []string{"context", "signal"} {
		t.Run(interruption, func(t *testing.T) {
			client := &shutdownSnapshotClient{testReplicaClient: &testReplicaClient{dir: t.TempDir()}, blocked: make(chan struct{}), started: make(chan struct{})}
			db, sqldb := shutdownDB(t, client)
			store := NewStore([]*DB{db}, CompactionLevels{{Level: 0}})
			store.SnapshotInterval = time.Hour
			store.L0Retention = 0
			signal := make(chan struct{})
			store.SetDone(signal)
			if err := store.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			// Real SQLite and filesystem operations use this deadline only as a failure bound.
			select {
			case <-client.started:
			case <-time.After(5 * time.Second):
				t.Fatal("snapshot did not start")
			}
			if _, err := sqldb.ExecContext(t.Context(), `INSERT INTO t DEFAULT VALUES`); err != nil {
				t.Fatal(err)
			}
			if err := sqldb.Close(); err != nil {
				t.Fatal(err)
			}
			client.flushed = make(chan struct{})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			closed := make(chan struct{})
			go func() { result <- store.Close(ctx); close(closed) }()
			t.Cleanup(func() {
				close(client.blocked)
				cancel()
				store.wg.Wait()
				<-closed
			})
			select {
			case <-client.flushed:
			case <-time.After(5 * time.Second):
				t.Fatal("final sync blocked behind snapshot upload")
			}
			if interruption == "context" {
				cancel()
			} else {
				close(signal)
			}
			select {
			case err := <-result:
				want := error(context.Canceled)
				if interruption == "signal" {
					want = ErrShutdownInterrupted
				}
				if !errors.Is(err, want) {
					t.Fatalf("Store.Close error=%v, want %v", err, want)
				}
				if db.IsOpen() {
					t.Error("Store.Close returned before database closed")
				}
				_, txid, err := db.MaxLTX()
				if err != nil {
					t.Fatal(err)
				}
				if got := db.Replica.Pos().TXID; got != txid {
					t.Fatalf("replica TXID=%s, want %s", got, txid)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Store.Close ignored interruption while upload remained blocked")
			}
		})
	}
}

func TestSnapshotReadCloser_CloseWaitsForEncoder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		reader := &snapshotReadCloser{PipeReader: pr, done: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- reader.Close() }()
		synctest.Wait()
		if _, err := pw.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("pipe write error=%v, want io.ErrClosedPipe", err)
		}
		select {
		case err := <-result:
			t.Fatalf("Close returned before encoder completed: %v", err)
		default:
		}
		close(reader.done)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})
}

func TestDB_CRC64RejectsActiveSnapshot(t *testing.T) {
	for _, completion := range []string{"close", "eof"} {
		t.Run(completion, func(t *testing.T) {
			db, sqldb := shutdownDB(t, &testReplicaClient{dir: t.TempDir()})
			before, _, err := db.CRC64(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sqldb.ExecContext(t.Context(), `UPDATE t SET data = zeroblob(131072)`); err != nil {
				t.Fatal(err)
			}
			if err := db.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			position, reader, err := db.SnapshotReader(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer reader.(io.Closer).Close()
			if _, _, err := db.CRC64(t.Context()); err == nil {
				t.Error("CRC64 succeeded while an active snapshot prevented checkpointing")
			}
			if completion == "eof" {
				if _, err := io.Copy(io.Discard, reader); err != nil {
					t.Fatal(err)
				}
			}
			if err := reader.(io.Closer).Close(); err != nil {
				t.Fatal(err)
			}
			after, checksumPosition, err := db.CRC64(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if after == before {
				t.Error("CRC64 returned the checksum from before the acknowledged write")
			}
			if checksumPosition.TXID < position.TXID {
				t.Fatalf("CRC64 TXID=%s, want at least %s", checksumPosition.TXID, position.TXID)
			}
		})
	}
}

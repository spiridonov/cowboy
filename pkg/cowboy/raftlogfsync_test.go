package cowboy

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evrblk/monstera/store"
	hraft "github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	"github.com/stretchr/testify/require"
)

// What a Raft commit of a node waits for when the volume of its log is also written by the Ingester replicas' segments. Monstera's log is a
// Badger store with synced writes (node.go), the local stores write their segments with plain writes and no fsync (localstore), and on a
// node both are on the one volume. This appends to a store like the log's at the rate of a StagingService shard's commits and says how long each append
// takes (it is the fsync), with nothing else writing and then with 8 writers that seal 73 MB every 5 s, which is the 117 MB/s that a node writes
// at 1.5 GB/s of pushes. The disk is the one of the machine that runs it: on Linux, in a container, the one of the Docker VM.
//
//	RAFTLOG_EXPERIMENT=1 [RAFTLOG_DIR=/var/tmp/x] [RAFTLOG_SEGMENTS_DIR=/other/disk] [RAFTLOG_SEAL_SECONDS=1] [RAFTLOG_PACE_MB=8] [RAFTLOG_STORE=wal] go test ./pkg/cowboy -run RaftLogFsync -v
//
// With RAFTLOG_SEGMENTS_DIR the segments go there and the log stays in RAFTLOG_DIR: the control, with the log on a disk of its own. With RAFTLOG_STORE=wal
// the log is what Monstera's RaftStoreRaftWal keeps: a hashicorp/raft-wal in a directory for each of RAFTLOG_REPLICAS (8) replicas, whose appends are the same
// commits spread over them, and not one Badger store of the node.
func TestRaftLogFsyncUnderSegmentWrites(t *testing.T) {
	if os.Getenv("RAFTLOG_EXPERIMENT") == "" {
		t.Skip("an experiment: RAFTLOG_EXPERIMENT=1")
	}
	logDir := os.Getenv("RAFTLOG_DIR")
	if logDir == "" {
		logDir = t.TempDir()
	}
	segDir := os.Getenv("RAFTLOG_SEGMENTS_DIR")
	if segDir == "" {
		segDir = logDir
	}
	require.NoError(t, os.MkdirAll(segDir, 0o755))
	var db *store.BadgerStore
	var wals []*wal.WAL
	walIndex := map[int]uint64{}
	if os.Getenv("RAFTLOG_STORE") == "wal" {
		replicas := 8
		if v := os.Getenv("RAFTLOG_REPLICAS"); v != "" {
			fmt.Sscan(v, &replicas)
		}
		for r := 0; r < replicas; r++ {
			dir := filepath.Join(logDir, "raft", fmt.Sprintf("replica-%d", r))
			require.NoError(t, os.MkdirAll(dir, 0o755))
			w, err := wal.Open(dir, wal.WithSegmentSize(4<<20))
			require.NoError(t, err)
			defer w.Close()
			wals = append(wals, w)
		}
	} else {
		var err error
		db, err = store.NewBadgerStore(store.DefaultOptions(filepath.Join(logDir, "raft")).WithSyncWrites(true))
		require.NoError(t, err)
		defer db.Close()
	}

	// the seal interval of the replicas, in seconds (5 is the local store's default): a shorter one is smaller bursts at the same rate
	sealSec := 5
	if v := os.Getenv("RAFTLOG_SEAL_SECONDS"); v != "" {
		fmt.Sscan(v, &sealSec)
	}
	// RAFTLOG_PACE_MB: a writer syncs its file after every this many MiB, so that the device is given the data as it comes and not in the bursts of the
	// kernel's writeback (the page cache holds what is written for up to 30 s, and the flusher writes it out all at once)
	paceMB := 0
	if v := os.Getenv("RAFTLOG_PACE_MB"); v != "" {
		fmt.Sscan(v, &paceMB)
	}
	var seq atomic.Uint64
	appendFor := func(d time.Duration) []time.Duration {
		var lat []time.Duration
		end := time.Now().Add(d)
		small, big := make([]byte, 400), make([]byte, 15<<10)
		rand.Read(small)
		rand.Read(big)
		for i := 0; time.Now().Before(end); i++ {
			v := small
			if i%8 == 0 { // a registration is 15 KB, the reports are small
				v = big
			}
			start := time.Now()
			if db != nil {
				txn := db.Update()
				require.NoError(t, txn.Set([]byte(fmt.Sprintf("log/%016x", seq.Add(1))), v))
				require.NoError(t, txn.Commit())
			} else {
				r := i % len(wals)
				walIndex[r]++
				require.NoError(t, wals[r].StoreLog(&hraft.Log{Index: walIndex[r], Term: 1, Data: v}))
			}
			lat = append(lat, time.Since(start))
			time.Sleep(30*time.Millisecond - time.Since(start)) // 33 commits a second
		}
		return lat
	}
	say := func(name string, lat []time.Duration) {
		slices.Sort(lat)
		p := func(q float64) time.Duration { return lat[int(float64(len(lat)-1)*q)] }
		t.Logf("%-34s %5d appends  p50 %8s  p90 %8s  p99 %8s  max %8s  mean %8s", name, len(lat), p(.5), p(.9), p(.99), lat[len(lat)-1], mean(lat))
	}

	say("log alone", appendFor(15*time.Second))

	// 8 replicas, each seals 73 MB every 5 s (or 73*s/5 MB every s seconds): one file, written in 1 MiB writes, no fsync, as the local store does; old files go
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var written atomic.Int64
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(r)))
			buf := make([]byte, 1<<20)
			rng.Read(buf)
			time.Sleep(time.Duration(rng.Intn(sealSec*1000)) * time.Millisecond)
			var files []string
			for n := 0; ; n++ {
				select {
				case <-stop:
					for _, f := range files {
						os.Remove(f)
					}
					return
				default:
				}
				began := time.Now()
				name := filepath.Join(segDir, fmt.Sprintf("seg-%d-%d", r, n))
				f, err := os.Create(name)
				if err != nil {
					t.Error(err)
					return
				}
				for i := 0; i < 73*sealSec/5; i++ {
					if _, err := f.Write(buf); err != nil {
						t.Error(err)
						return
					}
					if paceMB > 0 && (i+1)%paceMB == 0 {
						if err := f.Sync(); err != nil {
							t.Error(err)
							return
						}
					}
				}
				f.Close()
				written.Add(int64(73*sealSec/5) << 20)
				files = append(files, name)
				if len(files) > 60/sealSec { // a minute of segments
					os.Remove(files[0])
					files = files[1:]
				}
				if rest := time.Duration(sealSec)*time.Second - time.Since(began); rest > 0 {
					select {
					case <-stop:
					case <-time.After(rest):
					}
				}
			}
		}()
	}
	time.Sleep(10 * time.Second) // let the segments reach their rate
	w0, t0 := written.Load(), time.Now()
	lat := appendFor(40 * time.Second)
	rate := float64(written.Load()-w0) / time.Since(t0).Seconds() / 1e6
	say(fmt.Sprintf("log with segments (%.0f MB/s)", rate), lat)
	close(stop)
	wg.Wait()
	say("log alone again", appendFor(10*time.Second))
}

func mean(d []time.Duration) time.Duration {
	var s time.Duration
	for _, x := range d {
		s += x
	}
	return s / time.Duration(len(d))
}

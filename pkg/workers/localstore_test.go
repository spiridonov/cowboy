package workers

import (
	"context"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/staging"
)

var anyApp = []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}

func filesUnder(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	require.NoError(t, filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			out = append(out, p)
		}
		return err
	}))
	return out
}

// The lines are on the disk, in a segment that holds many streams, and a recent read is answered from there: once the segment is written
// nothing is held in memory but the index, so a read that works is a read of the file.
func TestLinesAreOnDiskAndRecentReadsComeFromThere(t *testing.T) {
	r := newRig(t, 1, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	st, err := r.workers[0].localStore()
	require.NoError(t, err)

	require.Equal(t, 5, st.Stats().Streams)
	require.NotZero(t, st.Stats().Bytes)
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 5, "from memory, until the records are sealed")
	n, err := st.Seal()
	require.NoError(t, err)
	require.Positive(t, n)
	require.Zero(t, st.Stats().Waiting, "nothing waits in memory")
	require.Len(t, filesUnder(t, st.Dir()), 1, "one file for all the streams")
	require.Equal(t, 1, st.Stats().Segments)
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 5, "and the read is of that file")
}

// The data of slices that the core no longer lists stops being served after the retain period, and the disk is given back by
// a compaction that walks the stream files a few at a time, and only when something has died. The retain period runs on the clock of
// the core.
func TestTheDiskIsGivenBackWhenSlicesAreGone(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.LocalRetain = time.Minute
		c.CompactFiles = 2
	})
	w := r.workers[0]
	r.push(fiveStreams()...)
	r.syncAll()
	require.Positive(t, r.settle())
	st, _ := w.localStore()
	bytes := st.Stats().Bytes

	for i := 0; i < 4; i++ {
		r.syncAll() // notices that the core stopped listing the slices; nothing is old enough yet
	}
	require.Equal(t, 5, st.Stats().Streams, "still on disk")
	require.Equal(t, bytes, st.Stats().Bytes)
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 5, "and still served")
	require.False(t, due(t, w), "nothing is old enough, so the disk is left alone")

	r.tick(2 * time.Minute)
	r.syncAll()
	require.Empty(t, r.recent("t", anyApp, 0, 1<<62), "not served any more")
	require.Equal(t, 3, st.Stats().Streams, "two files were visited by this sync")
	require.True(t, due(t, w))
	r.syncAll()
	require.Equal(t, 1, st.Stats().Streams)
	r.syncAll()
	require.Zero(t, st.Stats().Streams)
	require.Zero(t, st.Stats().Bytes)
	require.Empty(t, filesUnder(t, st.Dir()), "the files are gone")
	require.False(t, due(t, w), "and the round is over: an idle worker does not walk its disk")
}

// due says whether the store has records that the clock of the core says can go.
func due(t *testing.T, w *IngesterWorker) bool {
	t.Helper()
	st, err := w.localStore()
	require.NoError(t, err)
	w.mu.RLock()
	clock := w.clock
	w.mu.RUnlock()
	_, more, err := st.Compact(clock, int64(w.cfg.LocalRetain), 0)
	require.NoError(t, err)
	return more
}

// The lines a stream has flushed stay on disk for the retain period, because a reader of the Indexer may be a little behind, and
// are then dropped by a compaction, even though their slice is not finalized yet: another stream holds it.
func TestFlushedLinesLeaveTheDiskAfterTheRetainPeriod(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.LocalRetain = time.Minute
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	w := r.workers[0]
	ctx := context.Background()
	big := noise(600, "b")
	r.push(item{"t", map[string]string{"app": "thick"}, []staging.Entry{se(0, big)}}, item{"t", map[string]string{"app": "thin"}, []staging.Entry{se(0, "small")}})
	r.syncAll()
	st, _ := w.localStore()
	both := st.Stats().Bytes
	require.Equal(t, 1, r.flushOnce(), "the thick stream")
	for i := 0; i < 3; i++ {
		r.syncAll() // a compaction that finds nothing old enough
	}
	require.Equal(t, both, st.Stats().Bytes, "still on disk: readers of the Indexer may need it")
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 2)

	r.tick(3 * time.Minute) // far from the end of the thin run, 1000 s
	for i := 0; i < 4; i++ {
		r.syncAll()
	}
	require.Less(t, st.Stats().Bytes, both/2, "the flushed lines are gone from the disk")
	sl, _ := r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Len(t, sl.Slices, 1, "though the slice is not finalized: the thin stream holds it")
	got := r.recent("t", anyApp, 0, 1<<62)
	require.Len(t, got, 1, "the unflushed thin stream is still served from the disk")
	require.Contains(t, got, `{app="thin"}`)
	require.Len(t, r.stored("t", eqm("app", "thick"), 0, 1<<62), 1, "and the flushed one from its chunk")
}

// A flush makes chunks one stream at a time from the disk, so a tenant with many streams flushes correctly and the recent read
// and the flushed chunks agree.
func TestAFlushOfManyStreamsReadsThemFromDisk(t *testing.T) {
	r := newRig(t, 1, nil)
	var its []item
	for i := 0; i < 300; i++ {
		its = append(its, item{"t", map[string]string{"app": "many", "n": string(rune('a'+i%26)) + string(rune('a'+i/26))},
			[]staging.Entry{se(int64(i), "line"), se(int64(i)+1000, "late line")}})
	}
	r.push(its...)
	r.syncAll()
	want := lineSet(r.recent("t", eqm("app", "many"), 0, 1<<62))
	require.Len(t, want, 300)

	require.Equal(t, 300, r.settle(), "every stream is flushed on its own")
	chunks, err := r.bucket.List(context.Background(), "chunks/")
	require.NoError(t, err)
	require.Len(t, chunks, 300, "one chunk per stream")
	require.Equal(t, want, lineSet(r.stored("t", eqm("app", "many"), 0, 1<<62)))
}

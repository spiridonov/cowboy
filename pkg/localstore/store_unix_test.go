//go:build linux || darwin

package localstore

import (
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
)

// An append that fails half way must not leave the beginning of its record in the file: whatever is appended after it would be
// read as the rest of it. The failure here is the file size limit of the process.
func TestAnAppendThatFailsHalfWayLeavesNoTornRecord(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 3)
	before := append([]byte(nil), fileBytes(t, s, k)...)
	beforeSnap, beforeStats := snap(s), s.Stats()

	var old syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old))
	signal.Ignore(syscall.SIGXFSZ)
	defer signal.Reset(syscall.SIGXFSZ)
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: uint64(len(before)) + 20, Max: old.Max}))
	err := s.Append(k, 2, 10, lines(k, 2, 50)) // much more than 20 bytes
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old))

	require.Error(t, err)
	require.Equal(t, before, fileBytes(t, s, k), "the file is as it was")
	require.Equal(t, beforeSnap, snap(s))
	require.Equal(t, beforeStats, s.Stats())

	// the same slice is appended once the disk is back, and the file reads as two records
	put(t, s, k, 2, 10, 3)
	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 1, 3), lines(k, 2, 3)...), got)
	require.Equal(t, []Run{r(k, 1, 2)}, snap(s).open)
}

// A record whose block cannot be measured (the file cannot be read back) is not appended: the file and the index are as they were,
// and the same record is appended once the disk is back, and gives the run it would have given. A run that took the record in
// without its size would end somewhere else than the runs of the other replicas.
func TestARecordThatCannotBeMeasuredIsNotAppended(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any file")
	}
	p := sizedParams(1<<40, 2<<10)
	k := Key{"t", 1}
	rng := rand.New(rand.NewSource(1))
	recs := make([][]chunk.Entry, 8)
	for i := range recs {
		recs[i] = sized(uint64(i+1), 3, 200, true, rng) // 600 bytes a record: the block of 2 KiB is complete with the fourth
	}
	s := openP(t, p)
	for i := 0; i < 3; i++ {
		require.NoError(t, s.Append(k, uint64(i+1), 10, recs[i]))
	}
	before := append([]byte(nil), fileBytes(t, s, k)...)
	beforeSnap, beforeStats := snap(s), s.Stats()

	require.NoError(t, os.Chmod(s.path(k), 0o200)) // it can be written, not read
	err := s.Append(k, 4, 10, recs[3])
	require.NoError(t, os.Chmod(s.path(k), 0o600))
	require.Error(t, err)
	require.Equal(t, before, fileBytes(t, s, k), "the file is as it was")
	require.Equal(t, beforeSnap, snap(s))
	require.Equal(t, beforeStats, s.Stats())

	// the same slice again, and the rest, give the runs of a store that never failed
	ref := openP(t, p)
	for i := 0; i < 3; i++ {
		require.NoError(t, ref.Append(k, uint64(i+1), 10, recs[i]))
	}
	for i := 3; i < len(recs); i++ {
		require.NoError(t, s.Append(k, uint64(i+1), 10, recs[i]))
		require.NoError(t, ref.Append(k, uint64(i+1), 10, recs[i]))
		require.Equal(t, snap(ref), snap(s), "after record %d", i+1)
	}
	require.Equal(t, fileBytes(t, ref, k), fileBytes(t, s, k))
}

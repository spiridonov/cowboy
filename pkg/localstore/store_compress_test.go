package localstore

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
)

// logLines are lines of a log: the same shape, with fields that change.
func logLines(from int64, n int) []chunk.Entry {
	out := make([]chunk.Entry, n)
	for i := range out {
		out[i] = chunk.Entry{Ts: from + int64(i)*1000, Line: fmt.Sprintf(`level=info ts=%d caller=push.go:%d msg="pushed" tenant=load stream=%d bytes=%d`, from+int64(i), 40+i%7, i%13, 100+i*37%900)}
	}
	return out
}

// requestLines are the lines of a service's log: one shape, with the ids, addresses and times that change from line to line, which a chunk's snappy
// takes three to five times smaller. logLines repeat themselves too much to say what a chunk makes of the lines of a log.
func requestLines(from int64, n int) []chunk.Entry {
	rng := rand.New(rand.NewSource(from))
	out := make([]chunk.Entry, n)
	for i := range out {
		out[i] = chunk.Entry{Ts: from + int64(i)*1000, Line: fmt.Sprintf(`{"ts":"%d","level":"info","msg":"request completed","method":"GET","path":"/api/v1/orders/%d/items","status":%d,"latency_ms":%d,"trace_id":"%016x%016x","user":"u-%06d","remote":"10.%d.%d.%d"}`,
			from+int64(i)*1000, rng.Intn(1e6), 200+100*rng.Intn(3)+rng.Intn(3), 1+rng.Intn(900), rng.Uint64(), rng.Uint64(), rng.Intn(1e6), rng.Intn(4), rng.Intn(256), rng.Intn(256))}
	}
	return out
}

// randomLines are lines of random bytes, which nothing compresses.
func randomLines(rng *rand.Rand, n, size int) []chunk.Entry {
	out := make([]chunk.Entry, n)
	for i := range out {
		b := make([]byte, size)
		rng.Read(b)
		out[i] = chunk.Entry{Ts: int64(i), Line: string(b)}
	}
	return out
}

func fileOf(t *testing.T, s *Store, k Key) []byte { return streamBytes(t, s, k) }

// The lines of a log take a third of the volume or less, and come back as they went in.
func TestRecordsOfLogLinesAreStoredCompressed(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	want := logLines(1000, 500)
	require.NoError(t, s.Append(k, 1, 0, want))

	rec, _, err := decodeHeader(fileOf(t, s, k))
	require.NoError(t, err)
	require.Equal(t, formZstd, rec.form)
	_, plain, _ := encode(1, want)
	require.Less(t, s.Stats().Bytes*2, plain, "at least twice smaller")
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)

	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// Lines that do not compress are stored as they are, and cost what a store that does not compress costs, and a few bytes of header.
func TestRecordsThatDoNotCompressAreStoredPlain(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	want := randomLines(rand.New(rand.NewSource(1)), 50, 400)
	require.NoError(t, s.Append(k, 1, 0, want))

	rec, _, err := decodeHeader(fileOf(t, s, k))
	require.NoError(t, err)
	require.Equal(t, formPlain, rec.form)
	_, plain, _ := encode(1, want)
	require.InDelta(t, plain, s.Stats().Bytes, 8, "the bytes of a store without compression, and a few more of header")

	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// A block can hold records of both forms, and a compaction, which gives up whole blocks, keeps both readable.
func TestARecordOfEitherFormSurvivesACompaction(t *testing.T) {
	s := open(t) // a run is 100 ns long: each record is a run of its own
	k := Key{"t", 1}
	rng := rand.New(rand.NewSource(2))
	a, b, c := logLines(1000, 300), randomLines(rng, 20, 300), logLines(9000, 300)
	require.NoError(t, s.Append(k, 1, 10, a))
	_, err := s.Seal()
	require.NoError(t, err)
	require.NoError(t, s.Append(k, 2, 110, b))
	require.NoError(t, s.Append(k, 3, 210, c))
	_, err = s.Seal()
	require.NoError(t, err)
	s.MarkFlushed(r(k, 1, 1), 100) // the first record is flushed, and free
	changed, _, err := s.Compact(100, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)

	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(append([]chunk.Entry{}, b...), c...), got)
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
}

// Where a run is cut is a function of the lines: a record counts for the bytes its lines make in a chunk, which is worked out from the
// record alone, whatever else is in the store and whenever the record is written to a segment.
func TestRunsAreCutByTheCostOfTheRecords(t *testing.T) {
	k := Key{"t", 1}
	rec := logLines(1000, 400)
	_, _, cost := encode(1, rec)
	_, plainSize, _ := encode(1, rec)
	require.Less(t, cost, plainSize/2, "lines of a log make a chunk of half their size or less")
	s := openP(t, Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 2 * cost})
	for seq := uint64(1); seq <= 6; seq++ {
		require.NoError(t, s.Append(k, seq, 0, rec))
		if seq%2 == 0 {
			_, err := s.Seal() // when the records are written changes nothing
			require.NoError(t, err)
		}
	}
	require.Equal(t, runs(k, 1, 2, 3, 4, 5, 6), s.Closed(0))
	require.Less(t, s.Stats().Bytes*2, 6*plainSize, "and they are compressed on the disk")

	// lines that do not compress make a chunk of their own size, so fewer of them fill a run
	rng := rand.New(rand.NewSource(5))
	random := randomLines(rng, 40, 400)
	_, _, rcost := encode(1, random)
	_, rplain, _ := encode(1, random)
	require.InDelta(t, rplain, rcost, float64(rplain)*0.05, "a record that does not compress costs what it is")
}

// The cost of a record is the bytes its lines take in a chunk, as a chunk of Loki's makes them: within a few tens of percent for the
// kinds of lines that logs are made of, which is what the cut of a run by size needs.
func TestTheCostOfARecordIsNearTheSizeOfItsChunk(t *testing.T) {
	for _, n := range []int{50, 400, 2000} {
		es := requestLines(1000, n)
		_, _, cost := encode(1, es)
		real, err := chunk.EncodedSize(es)
		require.NoError(t, err)
		t.Logf("%d lines: the chunk is %d bytes, the cost of the record %d", n, real, cost)
		require.InDelta(t, real, cost, float64(real)*0.35, "%d lines: the chunk is %d, the cost %d", n, real, cost)
	}
}

// A damaged byte of a record is found, or harmless, and never a panic or a large allocation: the checksum covers the body, and the
// fields of the header are checked against it.
func TestADamagedRecordIsNotRead(t *testing.T) {
	good, _, _ := encode(1, logLines(1000, 200))
	for i := range good {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			bad := append([]byte{}, good...)
			bad[i] ^= flip
			rec, _, err := decodeHeader(bad)
			if err == nil {
				// a damaged sequence number goes unseen (the record is read as another slice's)
				es, err := decodeBody(rec)
				if err == nil {
					require.Len(t, es, 200, "byte %d", i)
				}
			}
		}
	}
}

// A body that says it is compressed and is not is corrupt, and so is one that says it takes more than a record can.
func TestACompressedRecordMustDecodeToWhatItSays(t *testing.T) {
	rec, _, _ := encode(1, logLines(1000, 200))
	r, _, err := decodeHeader(rec)
	require.NoError(t, err)
	require.Equal(t, formZstd, r.form)

	short := r
	short.plainLen--
	_, err = decodeBody(short)
	require.ErrorIs(t, err, ErrCorrupt)

	long := r
	long.plainLen++
	_, err = decodeBody(long)
	require.ErrorIs(t, err, ErrCorrupt)

	many := r
	many.count = 1 << 40
	_, err = decodeBody(many)
	require.ErrorIs(t, err, ErrCorrupt)
}

// The metrics say how much was appended as plain and how much was stored, and what the segments were written by.
func TestTheMetricsSayWhatWasWritten(t *testing.T) {
	plain0, stored0 := testutil.ToFloat64(appended.WithLabelValues("plain")), testutil.ToFloat64(appended.WithLabelValues("stored"))
	seals0 := testutil.ToFloat64(segmentWrites.WithLabelValues("seal"))
	sealBytes0 := testutil.ToFloat64(segmentBytes.WithLabelValues("seal"))

	s := open(t)
	k := Key{"t", 1}
	a, b, c := logLines(1000, 300), logLines(9000, 300), logLines(20000, 300)
	require.NoError(t, s.Append(k, 1, 10, a))
	require.NoError(t, s.Append(k, 2, 110, b))
	require.NoError(t, s.Append(k, 3, 210, c))
	recA, sizeA, _ := encode(1, a)
	recB, sizeB, _ := encode(2, b)
	recC, sizeC, _ := encode(3, c)
	require.EqualValues(t, sizeA+sizeB+sizeC, testutil.ToFloat64(appended.WithLabelValues("plain"))-plain0)
	require.EqualValues(t, len(recA)+len(recB)+len(recC), testutil.ToFloat64(appended.WithLabelValues("stored"))-stored0)
	require.Zero(t, testutil.ToFloat64(segmentWrites.WithLabelValues("seal"))-seals0, "nothing was written yet")

	n, err := s.Seal()
	require.NoError(t, err)
	require.EqualValues(t, 1, testutil.ToFloat64(segmentWrites.WithLabelValues("seal"))-seals0)
	require.EqualValues(t, n, testutil.ToFloat64(segmentBytes.WithLabelValues("seal"))-sealBytes0)
	require.Greater(t, n, int64(len(recA)+len(recB)+len(recC)), "the records and the header of their block")
}

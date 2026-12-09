package localstore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

func line(n int) []chunk.Entry { return []chunk.Entry{{Ts: 1, Line: string(make([]byte, n))}} }

// A stream's rate is the bytes of lines that the slices adopted in each bucket of time brought, and the store remembers the buckets that are fast: a
// stream that is slow costs two numbers, and the buckets of one that is fast are what the worker that leads the shard decides its shards from.
func TestTheStoreRemembersTheBucketsOfTheStreamsThatAreFast(t *testing.T) {
	p := small
	p.RateBucket, p.RateFloor, p.RateKeep = time.Minute, 1000, 3
	s := openP(t, p)
	fast, slow := Key{"t", ids.StreamID(1)}, Key{"t", ids.StreamID(2)}
	min := int64(time.Minute)

	seq := uint64(0)
	put := func(k Key, at int64, bytes int) {
		seq++
		require.NoError(t, s.Append(k, seq, at, line(bytes)))
	}
	put(fast, 0*min+5, 600)
	put(fast, 0*min+9, 600) // 1200 in bucket 0
	put(slow, 0*min+9, 100)
	put(fast, 1*min, 5000)  // bucket 1
	put(fast, 2*min+1, 700) // bucket 2 is under the floor, it is not remembered
	put(fast, 3*min, 3000)  // bucket 3
	put(slow, 3*min, 100)   // bucket 3, the slow stream is under the floor again
	put(fast, 4*min, 2000)  // bucket 4: the bucket 3 is over
	put(fast, 5*min, 4000)  // bucket 5: the bucket 4 is over
	var got []Sample
	var filling Sample
	n := 0
	s.HotStreams(0, func(k Key, samples []Sample, f Sample) {
		n++
		require.Equal(t, fast, k, "the slow stream is not remembered")
		got, filling = samples, f
	})
	require.Equal(t, 1, n)
	// a record counts its lines and a few bytes for each (the length and the time)
	near := func(want int64, sm Sample) bool { return sm.Bytes >= want && sm.Bytes < want+16 }
	last := got[len(got)-2:]
	require.EqualValues(t, 3, last[0].Bucket, "the last buckets, in order; bucket 2 was under the floor")
	require.EqualValues(t, 4, last[1].Bucket)
	require.True(t, near(3000, last[0]) && near(2000, last[1]), "%v", last)
	require.LessOrEqual(t, len(got), 3, "RateKeep of them")
	require.EqualValues(t, 5, filling.Bucket, "and the bucket being filled, which is not over")
	require.True(t, near(4000, filling), "%v", filling)

	n = 0
	s.HotStreams(100, func(Key, []Sample, Sample) { n++ })
	require.Equal(t, 0, n, "a stream that has not been fast since a bucket is forgotten")
	s.HotStreams(0, func(Key, []Sample, Sample) { n++ })
	require.Equal(t, 0, n, "and it stays forgotten")
}

func TestAStoreThatDoesNotMeasureRemembersNothing(t *testing.T) {
	s := openP(t, small)
	require.NoError(t, s.Append(Key{"t", 1}, 1, 5, line(1<<20)))
	s.HotStreams(0, func(Key, []Sample, Sample) { t.Fatal("a stream is hot in a store that does not measure") })
}

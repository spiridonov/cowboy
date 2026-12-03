package topology

import (
	"testing"

	"github.com/evrblk/monstera/cluster"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
)

// A Capture sees exactly the shards the generated nonclustered stub creates, with the
// names and ranges the stub itself chose.
func TestCaptureSeesWhatTheStubCreates(t *testing.T) {
	for _, n := range []int{1, 2, 4, 64} {
		var capture Capture
		stub := coreapis.NewIngesterNonclusteredStub(n, &coreapis.IngesterNonclusteredApplicationCoresFactory{
			CowboyIngesterCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIngesterCoreApi {
				capture.Add(id, lo, hi)
				return nil
			},
		}, nil)
		shards, err := capture.Shards()
		require.NoError(t, err)
		require.Len(t, shards, n)

		ids, err := stub.ListShards("CowboyIngester")
		require.NoError(t, err)
		var got []string
		for i, s := range shards {
			got = append(got, s.ID)
			if i > 0 {
				require.EqualValues(t, uint64(shards[i-1].Upper)+1, uint64(s.Lower), "ranges are contiguous")
			}
		}
		require.ElementsMatch(t, ids, got)
		require.EqualValues(t, 0, shards[0].Lower)
		require.EqualValues(t, 0xffffffff, shards[n-1].Upper)
	}
}

func TestFindAndStatic(t *testing.T) {
	shards := Static{{ID: "a", Lower: 0, Upper: 9}, {ID: "b", Lower: 10, Upper: 19}}
	got, err := shards.Shards()
	require.NoError(t, err)
	s, ok := Find(got, 10)
	require.True(t, ok)
	require.Equal(t, "b", s.ID)
	_, ok = Find(got, 20)
	require.False(t, ok)
	require.True(t, got[0].Contains(9))
	require.False(t, got[0].Contains(10))
}

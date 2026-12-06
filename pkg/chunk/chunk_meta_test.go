package chunk

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/structmeta"
)

func TestStructuredMetadataSurvivesAChunk(t *testing.T) {
	m1 := structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "abc"}, {Name: "pod", Value: "p-1"}})
	m2 := structmeta.Pack([]structmeta.Pair{{Name: "level", Value: "error"}})
	in := []Entry{
		{Ts: 10, Line: "one", Meta: m1},
		{Ts: 20, Line: "two"},
		{Ts: 30, Line: "three", Meta: m2},
		{Ts: 40, Line: "four", Meta: m1},
	}
	cs, err := Build(in, TargetBytes)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	out, err := Read(context.Background(), cs[0].Data, 0, 1000)
	require.NoError(t, err)
	require.Equal(t, in, out)
}

func TestTheSizeOfAChunkCountsItsMetadata(t *testing.T) {
	plain := []Entry{{Ts: 1, Line: "a line of text that is long enough"}, {Ts: 2, Line: "another line of text of a good length"}}
	withMeta := []Entry{
		{Ts: 1, Line: plain[0].Line, Meta: structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "0123456789abcdef0123456789abcdef"}})},
		{Ts: 2, Line: plain[1].Line, Meta: structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "fedcba9876543210fedcba9876543210"}})},
	}
	a, err := EncodedSize(plain)
	require.NoError(t, err)
	b, err := EncodedSize(withMeta)
	require.NoError(t, err)
	require.Greater(t, b, a)
}

func TestTwoLinesThatDifferOnlyInMetadataAreOne(t *testing.T) {
	m := structmeta.Pack([]structmeta.Pair{{Name: "a", Value: "1"}})
	out := SortDedup([]Entry{{Ts: 5, Line: "x"}, {Ts: 5, Line: "x", Meta: m}})
	require.Len(t, out, 1)
}

func TestAMalformedMetaIsRefusedByBuild(t *testing.T) {
	_, err := Build([]Entry{{Ts: 1, Line: "x", Meta: "\x05garbage"}}, TargetBytes)
	require.Error(t, err)
}

// The entry that is handed to Loki's chunk is the same one, filled again for each line: what the chunk keeps of a line's metadata must be a
// copy, or the metadata of the lines would be that of the last.
func TestMetadataOfManyLinesOfAChunkIsEachLinesOwn(t *testing.T) {
	var in []Entry
	for i := 0; i < 3000; i++ {
		ps := []structmeta.Pair{{Name: "n", Value: fmt.Sprint(i)}, {Name: "z", Value: fmt.Sprint(i * 7)}}
		if i%3 == 0 {
			ps = append(ps, structmeta.Pair{Name: "extra", Value: strings.Repeat("x", i%11)})
		}
		in = append(in, Entry{Ts: int64(i) + 1, Line: fmt.Sprintf("line %d", i), Meta: structmeta.Pack(ps)})
	}
	cs, err := Build(in, TargetBytes)
	require.NoError(t, err)
	var out []Entry
	for _, c := range cs {
		es, err := Read(context.Background(), c.Data, 0, 1<<62)
		require.NoError(t, err)
		out = append(out, es...)
	}
	require.Equal(t, in, out)
}

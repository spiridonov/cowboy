package staging

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

func TestFramesCarryStructuredMetadataOfTheStreamsThatHaveIt(t *testing.T) {
	m := structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "abc"}, {Name: "pod", Value: "p"}})
	b := NewBuilder(6)
	b.Add("t1", ids.StreamID(1<<60), 1<<28, []Entry{{Ts: 100, Line: "a", Meta: m}, {Ts: 200, Line: "b"}})
	b.Add("t1", ids.StreamID(2<<60), 2<<28, []Entry{{Ts: 100, Line: "no metadata here"}})
	o, err := b.Finish()
	require.NoError(t, err)
	ss, err := Decode(o.Data[headerFixed+headerPerGrp*len(o.Groups):])
	require.NoError(t, err)
	require.Len(t, ss, 2)
	byID := map[ids.StreamID]StreamData{}
	for _, s := range ss {
		byID[s.ID] = s
	}
	require.Equal(t, []Entry{{Ts: 100, Line: "a", Meta: m}, {Ts: 200, Line: "b"}}, byID[ids.StreamID(1<<60)].Entries)
	require.Equal(t, []Entry{{Ts: 100, Line: "no metadata here"}}, byID[ids.StreamID(2<<60)].Entries)
}

func TestAStreamWithoutMetadataCostsNothingForIt(t *testing.T) {
	es := []Entry{{Ts: 1, Line: "aaaa"}, {Ts: 2, Line: "bbbb"}}
	plain, err := encodeFrame(0, []StreamData{{Tenant: "t", ID: 1, Entries: es}})
	require.NoError(t, err)
	// the same stream with one entry that has metadata is bigger by that metadata, and the others' empty length
	with := []Entry{{Ts: 1, Line: "aaaa", Meta: structmeta.Pack([]structmeta.Pair{{Name: "k", Value: "v"}})}, {Ts: 2, Line: "bbbb"}}
	bigger, err := encodeFrame(0, []StreamData{{Tenant: "t", ID: 1, Entries: with}})
	require.NoError(t, err)
	require.Greater(t, len(bigger), len(plain))
}

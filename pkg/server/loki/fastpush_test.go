package loki

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/structmeta"
)

func randomPush(rng *rand.Rand, streams int) logproto.PushRequest {
	var req logproto.PushRequest
	for i := 0; i < streams; i++ {
		st := logproto.Stream{Labels: fmt.Sprintf(`{app="svc-%d", env="prod", pod="p-%d"}`, rng.Intn(50), rng.Intn(1000))}
		for j := rng.Intn(6); j >= 0; j-- {
			e := logproto.Entry{Timestamp: time.Unix(int64(1_700_000_000+rng.Intn(100000)), int64(rng.Intn(1_000_000_000))), Line: fmt.Sprintf("line %d of stream %d %s", j, i, string(make([]byte, rng.Intn(40))))}
			for k := rng.Intn(4); k > 0; k-- {
				e.StructuredMetadata = append(e.StructuredMetadata, logproto.LabelAdapter{Name: fmt.Sprintf("k%d", rng.Intn(9)), Value: fmt.Sprintf("v%d", rng.Intn(1000))})
			}
			st.Entries = append(st.Entries, e)
		}
		req.Streams = append(req.Streams, st)
	}
	return req
}

// What the parser makes of a push is what the generated decoder of Loki makes of it: the same streams in the same order, the labels as they were
// written, and every entry with its time, its line and its metadata, packed.
func TestParsePushReadsWhatTheGeneratedDecoderReads(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 200; round++ {
		req := randomPush(rng, 1+rng.Intn(20))
		raw, err := req.Marshal()
		require.NoError(t, err)
		got, err := parsePush(raw)
		require.NoError(t, err)
		require.Len(t, got, len(req.Streams))
		for i, st := range req.Streams {
			require.Equal(t, st.Labels, got[i].Raw)
			require.Len(t, got[i].Entries, len(st.Entries))
			for j, e := range st.Entries {
				g := got[i].Entries[j]
				require.Equal(t, e.Timestamp.UnixNano(), g.Ts)
				require.Equal(t, e.Line, g.Line)
				var ps []structmeta.Pair
				for _, l := range e.StructuredMetadata {
					ps = append(ps, structmeta.Pair{Name: l.Name, Value: l.Value})
				}
				require.Equal(t, structmeta.Pack(ps), g.Meta)
			}
		}
	}
}

// Fields that the parser does not know are skipped, whatever their wire type, in a request, a stream, an entry and a pair.
func TestParsePushSkipsFieldsItDoesNotKnow(t *testing.T) {
	// request: field 9 (varint 7), a stream with an unknown fixed64 (field 8) and an entry with an unknown fixed32 (field 7) and a "parsed" pair (4)
	entry := []byte{0x12, 0x01, 'x'}                         // line "x"
	entry = append(entry, 0x3d, 1, 2, 3, 4)                  // field 7, fixed32
	entry = append(entry, 0x22, 0x04, 0x0a, 0x01, 'a', 0x12) // field 4: a pair, cut short on purpose below
	entry = entry[:len(entry)-1]                             // drop the dangling tag: the pair is 0x0a 0x01 'a' only: length 3
	entry[len(entry)-4] = 0x03
	stream := []byte{0x0a, 0x07, '{', 'a', '=', '"', 'b', '"', '}'}
	stream = append(stream, 0x12, byte(len(entry)))
	stream = append(stream, entry...)
	stream = append(stream, 0x41, 1, 2, 3, 4, 5, 6, 7, 8) // field 8, fixed64
	raw := []byte{0x48, 0x07}                             // field 9, varint
	raw = append(raw, 0x0a, byte(len(stream)))
	raw = append(raw, stream...)
	got, err := parsePush(raw)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, `{a="b"}`, got[0].Raw)
	require.Len(t, got[0].Entries, 1)
	require.Equal(t, "x", got[0].Entries[0].Line)
}

func TestParsePushRefusesWhatIsNotAPush(t *testing.T) {
	for name, raw := range map[string][]byte{
		"a length past the end":    {0x0a, 0x7f, 'a'},
		"a varint that never ends": {0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		"a group":                  {0x0b},
		"a stream with no labels":  {0x0a, 0x04, 0x12, 0x02, 0x12, 0x00},
	} {
		_, err := parsePush(raw)
		require.Error(t, err, name)
	}
	for cut := 0; cut < 60; cut++ {
		req := randomPush(rand.New(rand.NewSource(2)), 3)
		raw, err := req.Marshal()
		require.NoError(t, err)
		if cut < len(raw) {
			_, _ = parsePush(raw[:cut]) // never a panic
		}
	}
}

func TestTimestampsAreNanosecondsAndBefore1970IsRefusedLater(t *testing.T) {
	for _, tc := range []struct {
		t    time.Time
		want int64
	}{
		{time.Unix(0, 0), 0},
		{time.Unix(1_700_000_000, 123), 1_700_000_000_000_000_123},
		{time.Unix(-5, 0), -1},
		{time.Unix(9_000_000_000, 0), 9_000_000_000_000_000_000},
	} {
		req := logproto.PushRequest{Streams: []logproto.Stream{{Labels: `{a="b"}`, Entries: []logproto.Entry{{Timestamp: tc.t, Line: "x"}}}}}
		raw, err := req.Marshal()
		require.NoError(t, err)
		got, err := parsePush(raw)
		require.NoError(t, err)
		require.Equal(t, tc.want, got[0].Entries[0].Ts)
	}
	req := logproto.PushRequest{Streams: []logproto.Stream{{Labels: `{a="b"}`, Entries: []logproto.Entry{{Timestamp: time.Unix(10_000_000_000, 0), Line: "x"}}}}}
	raw, _ := req.Marshal()
	_, err := parsePush(raw)
	require.Error(t, err)
}

func BenchmarkParsePush(b *testing.B) {
	req := randomPush(rand.New(rand.NewSource(3)), 60)
	raw, err := req.Marshal()
	require.NoError(b, err)
	b.Run("parsePush", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		for i := 0; i < b.N; i++ {
			if _, err := parsePush(raw); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("generated", func(b *testing.B) {
		b.SetBytes(int64(len(raw)))
		for i := 0; i < b.N; i++ {
			var r logproto.PushRequest
			if err := r.Unmarshal(raw); err != nil {
				b.Fatal(err)
			}
		}
	})
	_ = snappy.Encode
}

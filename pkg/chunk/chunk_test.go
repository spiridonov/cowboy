package chunk

import (
	"context"
	"fmt"
	"hash/crc32"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
)

const base = int64(1_700_000_000_000_000_000)

func lines(n int, size int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{Ts: base + int64(i)*1_000_000, Line: fmt.Sprintf("%06d %s", i, strings.Repeat("x", size))}
	}
	return out
}

func readAll(t *testing.T, cs []Chunk) []Entry {
	t.Helper()
	var out []Entry
	for _, c := range cs {
		es, err := Read(context.Background(), c.Data, c.From, c.Through+1)
		require.NoError(t, err)
		out = append(out, es...)
	}
	return out
}

func TestBuildAndReadRoundTrip(t *testing.T) {
	in := lines(500, 100)
	cs, err := Build(in, TargetBytes)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	c := cs[0]
	require.EqualValues(t, 500, c.Entries)
	require.Equal(t, in[0].Ts, c.From)
	require.Equal(t, in[499].Ts, c.Through)
	require.Equal(t, crc32.Checksum(c.Data, castagnoli), c.Checksum)
	require.Equal(t, in, readAll(t, cs))
	ref := c.Ref()
	require.EqualValues(t, len(c.Data), ref.Size)
	require.Equal(t, c.Checksum, ref.Checksum)
}

func TestBuildSortsAndDeduplicates(t *testing.T) {
	in := lines(300, 50)
	shuffled := append([]Entry(nil), in...)
	rand.New(rand.NewSource(1)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	shuffled = append(shuffled, in[10], in[20], in[299]) // repeated lines
	cs, err := Build(shuffled, TargetBytes)
	require.NoError(t, err)
	require.Equal(t, in, readAll(t, cs))

	// two different lines at one timestamp are both kept
	cs, err = Build([]Entry{{Ts: base, Line: "a"}, {Ts: base, Line: "b"}, {Ts: base, Line: "a"}}, TargetBytes)
	require.NoError(t, err)
	got := readAll(t, cs)
	require.Len(t, got, 2)
	require.ElementsMatch(t, []string{"a", "b"}, []string{got[0].Line, got[1].Line})
}

func TestBuildIsDeterministic(t *testing.T) {
	in := lines(2000, 200)
	a, err := Build(in, TargetBytes)
	require.NoError(t, err)
	b, err := Build(append([]Entry(nil), in...), TargetBytes)
	require.NoError(t, err)
	require.Equal(t, a, b, "the same lines give the same bytes, so the same key: a repeated flush writes the same objects")
	tenant, id := "t/1", ids.StreamID(0xdeadbeef)
	require.Equal(t, Key(tenant, id, a[0].Ref()), Key(tenant, id, b[0].Ref()))
}

func TestBuildCutsChunksAtTheTargetSize(t *testing.T) {
	in := lines(30000, 400) // about 12 MB of text that does not compress to nothing
	for i := range in {
		in[i].Line = fmt.Sprintf("%08x %s", rand.New(rand.NewSource(int64(i))).Uint64(), in[i].Line)
	}
	const limit = 1 << 20 // a limit of its own: the test must not depend on the default target
	cs, err := Build(in, limit)
	require.NoError(t, err)
	require.Greater(t, len(cs), 1, "a stream that does not fit in one chunk is cut")
	total := int64(0)
	for i, c := range cs {
		total += c.Entries
		require.LessOrEqual(t, len(c.Data), 2*limit, "chunk %d", i)
		if i > 0 {
			require.Less(t, cs[i-1].Through, c.From, "chunks of a stream do not overlap and come in time order")
		}
	}
	require.EqualValues(t, len(in), total)
	require.Equal(t, in, readAll(t, cs))
}

func TestReadFiltersByTimeRange(t *testing.T) {
	in := lines(100, 10)
	cs, err := Build(in, TargetBytes)
	require.NoError(t, err)
	d := cs[0].Data
	for name, tc := range map[string]struct {
		start, end int64
		want       []Entry
	}{
		"all":              {base - 1, base + 1<<40, in},
		"half open at end": {in[10].Ts, in[20].Ts, in[10:20]},
		"start included":   {in[5].Ts, in[6].Ts, in[5:6]},
		"nothing before":   {base - 100, base, nil},
		"nothing after":    {in[99].Ts + 1, in[99].Ts + 1000, nil},
		"empty range":      {in[7].Ts, in[7].Ts, nil},
	} {
		got, err := Read(context.Background(), d, tc.start, tc.end)
		require.NoError(t, err, name)
		require.Equal(t, tc.want, got, name)
	}
}

func TestBuildNothingAndReadGarbage(t *testing.T) {
	cs, err := Build(nil, TargetBytes)
	require.NoError(t, err)
	require.Empty(t, cs)
	_, err = Read(context.Background(), []byte("not a chunk"), 0, 1<<62)
	require.Error(t, err)
	cs, err = Build(lines(10, 10), TargetBytes)
	require.NoError(t, err)
	ref := cs[0].Ref()
	require.NoError(t, Verify(cs[0].Data, ref))
	d := append([]byte(nil), cs[0].Data...)
	d[len(d)/2] ^= 0xff
	require.Error(t, Verify(d, ref), "a flipped byte is caught by the checksum the index holds")
	require.Error(t, Verify(d[:len(d)-1], ref), "and a short object by its size")
}

func TestKeyShape(t *testing.T) {
	ref := (&Chunk{From: 255e6, Through: 4096e6, Checksum: 0xabc}).Ref()
	require.Equal(t, "chunks/acme/000000000000002a/ff:1000:abc", Key("acme", 42, ref))
	require.Equal(t, "chunks/a%2Fb/000000000000002a/ff:1000:abc", Key("a/b", 42, ref), "a tenant name cannot add path segments")
}

// The key is made of milliseconds, the start rounded down and the end up, as Loki's chunk references are, so that Loki's fetcher, which has
// only the reference, names the object the flush wrote.
func TestKeyIsMadeOfTheMillisecondsOfLokisReference(t *testing.T) {
	ref := (&Chunk{From: 1_700_000_000_123_456_789, Through: 1_700_000_000_999_000_001, Checksum: 7}).Ref()
	fromMs, throughMs := Millis(ref.From, ref.Through)
	require.EqualValues(t, 1_700_000_000_123, fromMs, "down")
	require.EqualValues(t, 1_700_000_001_000, throughMs, "up")
	require.Equal(t, KeyOfMillis("t", 9, fromMs, throughMs, 7), Key("t", 9, ref))
	exact := (&Chunk{From: 5e6, Through: 6e6, Checksum: 7}).Ref()
	_, throughMs = Millis(exact.From, exact.Through)
	require.EqualValues(t, 6, throughMs, "a time on a millisecond is not moved")
}

// noisy is n lines of about size bytes that compress to roughly a third.
func noisy(n, size int, seed int64) []Entry {
	rng := rand.New(rand.NewSource(seed))
	out := make([]Entry, n)
	for i := range out {
		var sb strings.Builder
		for sb.Len() < size {
			fmt.Fprintf(&sb, "k%d=%x ", rng.Intn(50), rng.Uint32()&0xffff)
		}
		out[i] = Entry{Ts: base + int64(i)*1_000_000, Line: sb.String()}
	}
	return out
}

func TestEncodedSizeIsTheSizeOfTheChunkBuildMakes(t *testing.T) {
	for name, in := range map[string][]Entry{
		"one line":       lines(1, 10),
		"small":          lines(500, 100),
		"several blocks": noisy(8000, 200, 1),
		"repeated lines": append(lines(300, 50), lines(300, 50)...),
	} {
		cs, err := Build(in, 1<<30)
		require.NoError(t, err, name)
		require.Len(t, cs, 1, name)
		n, err := EncodedSize(in)
		require.NoError(t, err, name)
		require.Equal(t, len(cs[0].Data), n, name+": the measure is the size of the chunk")
	}
	n, err := EncodedSize(nil)
	require.NoError(t, err)
	require.Zero(t, n, "no lines, no chunk")
}

func TestEncodedSizeIgnoresTheOrderOfTheLines(t *testing.T) {
	in := noisy(2000, 100, 2)
	shuffled := append([]Entry(nil), in...)
	rand.New(rand.NewSource(3)).Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	a, err := EncodedSize(in)
	require.NoError(t, err)
	b, err := EncodedSize(shuffled)
	require.NoError(t, err)
	require.Equal(t, a, b)
}

func TestEncodedSizeFollowsTheCompressibility(t *testing.T) {
	n := 4000
	same := make([]Entry, n)
	for i := range same {
		same[i] = Entry{Ts: base + int64(i), Line: strings.Repeat("a", 200)}
	}
	rng := rand.New(rand.NewSource(4))
	random := make([]Entry, n)
	for i := range random {
		b := make([]byte, 100)
		rng.Read(b)
		random[i] = Entry{Ts: base + int64(i), Line: fmt.Sprintf("%x", b)}
	}
	a, err := EncodedSize(same)
	require.NoError(t, err)
	b, err := EncodedSize(random)
	require.NoError(t, err)
	// the same raw size (200 bytes a line), a very different chunk
	require.Greater(t, b, 5*a)
}

func TestBuildLimitSetsWhereAChunkIsCut(t *testing.T) {
	in := noisy(6000, 200, 5)
	one, err := Build(in, 1<<30)
	require.NoError(t, err)
	require.Len(t, one, 1)
	size := len(one[0].Data)
	cs, err := Build(in, size/4)
	require.NoError(t, err)
	require.Greater(t, len(cs), 3, "a smaller limit cuts more chunks")
	for i, c := range cs {
		require.LessOrEqual(t, len(c.Data), size/4+blockSize, "chunk %d is not much over the limit", i)
	}
	require.Equal(t, in, readAll(t, cs))
}

// BenchmarkEncodedSize is what measuring a run costs per byte of lines (the local store does it once for every line it appends, on
// every replica): b.SetBytes is the raw size of the lines.
func BenchmarkEncodedSize(b *testing.B) {
	for name, in := range map[string][]Entry{
		"lines that compress a lot": lines(2000, 120),
		"lines that do not":         noisy(2000, 120, 1),
	} {
		var raw int64
		for _, e := range in {
			raw += int64(len(e.Line))
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(raw)
			for i := 0; i < b.N; i++ {
				if _, err := EncodedSize(in); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

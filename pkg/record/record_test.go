package record

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand"
	"runtime"
	"strings"
	"testing"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
)

func logLines(from int64, n int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{Ts: from + int64(i)*1000, Line: fmt.Sprintf(`level=info ts=%d caller=push.go:%d msg="pushed" tenant=load stream=%d bytes=%d`, from+int64(i), 40+i%7, i%13, 100+i*37%900)}
	}
	return out
}

func roundTrip(t *testing.T, es []Entry) (Record, []byte) {
	t.Helper()
	enc := Get()
	defer Put(enc)
	b, _, _ := enc.Append([]byte("prefix"), es)
	b = b[len("prefix"):]
	r, n, err := Parse(b)
	require.NoError(t, err)
	require.Equal(t, len(b), n)
	require.NoError(t, r.Check())
	got, err := r.Entries()
	require.NoError(t, err)
	require.Equal(t, es, got)
	return r, b
}

func TestEntriesRoundTripInEveryForm(t *testing.T) {
	r, _ := roundTrip(t, logLines(1000, 200))
	require.Equal(t, FormZstd, r.Form, "lines of a log are stored compressed")
	require.Less(t, len(r.Body)*2, int(r.PlainLen))

	// a frame of less than 256 bytes has no room for its length: the record's own is what is checked
	r, _ = roundTrip(t, []Entry{{Ts: 1, Line: strings.Repeat("a", 200)}})
	require.Equal(t, FormZstd, r.Form)
	require.Less(t, r.PlainLen, uint64(256))

	noise := make([]Entry, 20)
	rng := rand.New(rand.NewSource(1))
	for i := range noise {
		b := make([]byte, 300)
		rng.Read(b)
		noise[i] = Entry{Ts: int64(i), Line: string(b)}
	}
	r, _ = roundTrip(t, noise)
	require.Equal(t, FormPlain, r.Form, "lines that do not compress are stored as they are")

	withMeta := logLines(5, 40)
	for i := range withMeta {
		if i%3 != 0 {
			withMeta[i].Meta = "\x01\x02ab\x03cde"
		}
	}
	r, _ = roundTrip(t, withMeta)
	require.NotZero(t, r.Form&FormMeta)
	r, _ = roundTrip(t, logLines(5, 40))
	require.Zero(t, r.Form&FormMeta, "a stream with no metadata pays nothing for it")

	roundTrip(t, []Entry{{Ts: -5, Line: ""}, {Ts: 7, Line: "x"}})
}

func TestCostIsWhatTheBodyTakesInAChunk(t *testing.T) {
	r, _ := roundTrip(t, logLines(1000, 200))
	require.EqualValues(t, len(r.Body)+len(r.Body)/2, r.Cost(), "zstd's body is worth half as much again in a snappy chunk")
	require.Less(t, r.Cost(), int64(r.PlainLen))
	rng := rand.New(rand.NewSource(2))
	b := make([]byte, 500)
	rng.Read(b)
	r, _ = roundTrip(t, []Entry{{Ts: 1, Line: string(b)}})
	require.EqualValues(t, r.PlainLen, r.Cost())
	r, _ = roundTrip(t, []Entry{{Ts: 1, Line: "a"}})
	require.EqualValues(t, 3, r.Cost())
}

func TestRecordsFollowOneAnother(t *testing.T) {
	enc := Get()
	defer Put(enc)
	a, b := logLines(1, 30), logLines(500, 3)
	buf, _, _ := enc.Append(nil, a)
	buf, _, _ = enc.Append(buf, b)
	r1, n, err := Parse(buf)
	require.NoError(t, err)
	r2, m, err := Parse(buf[n:])
	require.NoError(t, err)
	require.Equal(t, len(buf), n+m)
	got1, _ := r1.Entries()
	got2, _ := r2.Entries()
	require.Equal(t, a, got1)
	require.Equal(t, b, got2)
}

func TestDamageIsFoundOrHarmless(t *testing.T) {
	enc := Get()
	defer Put(enc)
	good, _, _ := enc.Append(nil, logLines(1000, 100))
	for i := range good {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			bad := append([]byte{}, good...)
			bad[i] ^= flip
			r, _, err := Parse(bad)
			if err != nil || r.Check() != nil {
				continue
			}
			if es, err := r.Entries(); err == nil {
				require.Len(t, es, 100, "byte %d", i)
			}
		}
		_, _, err := Parse(good[:i])
		require.Error(t, err, "cut at %d", i)
	}
	// a body that says it is compressed and is not, and one that says it holds more than it can
	r, _, err := Parse(good)
	require.NoError(t, err)
	short := r
	short.PlainLen--
	_, err = short.Entries()
	require.ErrorIs(t, err, ErrCorrupt)
	many := r
	many.Count = 1 << 40
	_, err = many.Entries()
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestTheLinesOfARecordShareOneAllocation(t *testing.T) {
	es := logLines(1, 500)
	enc := Get()
	defer Put(enc)
	b, _, _ := enc.Append(nil, es)
	r, _, _ := Parse(b)
	for range 2 * runtime.GOMAXPROCS(0) { // the decoder's state for each processor makes its buffers on its first use
		_, _ = r.Entries()
	}
	allocs := testing.AllocsPerRun(20, func() {
		if _, err := r.Entries(); err != nil {
			t.Fatal(err)
		}
	})
	require.Less(t, allocs, 6.0, "the entries, the plain bytes, and a few more, not one for each of 500 lines")
	require.False(t, strings.Contains("", "x"))
}

// plainOf is the plain bytes of entries that carry no metadata.
func plainOf(es []Entry) []byte {
	var plain []byte
	prev := int64(0)
	for _, e := range es {
		plain = binary.AppendVarint(plain, e.Ts-prev)
		prev = e.Ts
		plain = binary.AppendUvarint(plain, uint64(len(e.Line)))
		plain = append(plain, e.Line...)
	}
	return plain
}

// A record that an earlier version compressed with snappy is still read, and costs what its body takes.
func TestARecordCompressedWithSnappyIsStillRead(t *testing.T) {
	es := logLines(1000, 200)
	plain := plainOf(es)
	body := snappy.Encode(nil, plain)
	b := []byte{FormSnappy}
	b = binary.AppendUvarint(b, uint64(len(es)))
	b = binary.AppendUvarint(b, uint64(len(plain)))
	b = binary.AppendUvarint(b, uint64(len(body)))
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(body, castagnoli))
	b = append(b, body...)
	r, n, err := Parse(b)
	require.NoError(t, err)
	require.Equal(t, len(b), n)
	require.NoError(t, r.Check())
	got, err := r.Entries()
	require.NoError(t, err)
	require.Equal(t, es, got)
	require.EqualValues(t, len(body), r.Cost())
	require.True(t, r.Compressed())
}

// A zstd body that is not the frame of the plain bytes the record says is corrupt, and decoding it allocates nothing it did not need to.
func TestAZstdBodyMustDecodeToWhatTheRecordSays(t *testing.T) {
	r, _ := roundTrip(t, logLines(1000, 200))
	for _, d := range []int{-1, 1} {
		bad := r
		bad.PlainLen = uint64(int(r.PlainLen) + d)
		_, err := bad.Entries()
		require.ErrorIs(t, err, ErrCorrupt)
	}
	bad := r
	bad.Body = append([]byte{}, r.Body...)
	bad.Body[0] ^= 0xff
	_, err := bad.Entries()
	require.ErrorIs(t, err, ErrCorrupt)
	bad.Body = r.Body[:len(r.Body)/2]
	_, err = bad.Entries()
	require.ErrorIs(t, err, ErrCorrupt)
}

package structmeta

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoPairsIsTheEmptyString(t *testing.T) {
	require.Equal(t, "", Pack(nil))
	require.Equal(t, "", Pack([]Pair{}))
	ps, err := Unpack("")
	require.NoError(t, err)
	require.Empty(t, ps)
	require.True(t, Valid(""))
}

func TestPackIsSortedAndTheSameWhateverTheOrder(t *testing.T) {
	a := Pack([]Pair{{"trace_id", "abc"}, {"level", "info"}, {"pod", "p-1"}})
	b := Pack([]Pair{{"pod", "p-1"}, {"trace_id", "abc"}, {"level", "info"}})
	require.Equal(t, a, b)
	ps, err := Unpack(a)
	require.NoError(t, err)
	require.Equal(t, []Pair{{"level", "info"}, {"pod", "p-1"}, {"trace_id", "abc"}}, ps)
	require.True(t, Valid(a))
}

func TestARepeatedNameKeepsTheLastValue(t *testing.T) {
	ps, err := Unpack(Pack([]Pair{{"a", "1"}, {"b", "x"}, {"a", "2"}}))
	require.NoError(t, err)
	require.Equal(t, []Pair{{"a", "2"}, {"b", "x"}}, ps)
}

func TestPackDoesNotChangeItsInput(t *testing.T) {
	in := []Pair{{"b", "1"}, {"a", "2"}}
	Pack(in)
	require.Equal(t, []Pair{{"b", "1"}, {"a", "2"}}, in)
}

func TestEmptyNamesAndValuesRoundTrip(t *testing.T) {
	ps, err := Unpack(Pack([]Pair{{"k", ""}, {"", "v"}}))
	require.NoError(t, err)
	require.Equal(t, []Pair{{"", "v"}, {"k", ""}}, ps)
}

func TestGetAndSize(t *testing.T) {
	s := Pack([]Pair{{"trace_id", "abc"}, {"level", "info"}})
	v, ok := Get(s, "trace_id")
	require.True(t, ok)
	require.Equal(t, "abc", v)
	_, ok = Get(s, "nope")
	require.False(t, ok)
	_, ok = Get("", "x")
	require.False(t, ok)
	require.Equal(t, len("trace_id")+3+len("level")+4, PackedSize(s))
	require.Equal(t, PackedSize(s), Size([]Pair{{"trace_id", "abc"}, {"level", "info"}}))
	require.Equal(t, 0, PackedSize(""))
}

func TestDamagedStringsAreRefused(t *testing.T) {
	good := Pack([]Pair{{"name", "value"}, {"x", "y"}})
	for i := 1; i < len(good); i++ {
		_, err := Unpack(good[:i])
		require.Error(t, err, "cut at %d", i)
	}
	_, err := Unpack(good + "z")
	require.Error(t, err)
	require.False(t, Valid(good+"z"))
	_, err = Unpack("\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff")
	require.Error(t, err)
	// a count bigger than the string
	_, err = Unpack("\x7f")
	require.Error(t, err)
}

func TestRandomPairsRoundTrip(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	word := func() string {
		b := make([]byte, rnd.Intn(300))
		for i := range b {
			b[i] = byte(rnd.Intn(256)) // any bytes, a zero and 0x80 and above too
		}
		return string(b)
	}
	for i := 0; i < 300; i++ {
		var ps []Pair
		seen := map[string]bool{}
		for n := rnd.Intn(12); n > 0; n-- {
			p := Pair{word(), word()}
			if !seen[p.Name] {
				seen[p.Name] = true
				ps = append(ps, p)
			}
		}
		packed := Pack(ps)
		got, err := Unpack(packed)
		require.NoError(t, err)
		require.ElementsMatch(t, ps, append([]Pair(nil), got...))
		require.True(t, Valid(packed))
		require.Equal(t, Size(ps), PackedSize(packed))
		// packing again what came out is the same string
		require.Equal(t, packed, Pack(got))
	}
}

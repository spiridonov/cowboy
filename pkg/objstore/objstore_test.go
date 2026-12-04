package objstore

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func buckets(t *testing.T) map[string]Bucket {
	fsb, err := NewFS(t.TempDir())
	require.NoError(t, err)
	all := map[string]Bucket{"memory": NewMemory(), "fs": fsb}
	if b := testS3(t, ""); b != nil { // only where a store is named, see testS3
		all["s3"] = b
	}
	return all
}

func TestBucketContract(t *testing.T) {
	ctx := context.Background()
	for name, b := range buckets(t) {
		t.Run(name, func(t *testing.T) {
			_, err := b.Get(ctx, "nope")
			require.ErrorIs(t, err, ErrNotFound)
			_, err = b.Size(ctx, "nope")
			require.ErrorIs(t, err, ErrNotFound)
			_, err = b.GetRange(ctx, "nope", 0, 1)
			require.ErrorIs(t, err, ErrNotFound)
			require.NoError(t, b.Delete(ctx, "nope"), "deleting a missing key is not an error")

			require.NoError(t, b.Put(ctx, "a/b/one", []byte("0123456789")))
			require.NoError(t, b.Put(ctx, "a/two", []byte("xy")))
			require.NoError(t, b.Put(ctx, "c", []byte("z")))

			got, err := b.Get(ctx, "a/b/one")
			require.NoError(t, err)
			require.Equal(t, "0123456789", string(got))
			sz, err := b.Size(ctx, "a/b/one")
			require.NoError(t, err)
			require.EqualValues(t, 10, sz)

			r, err := b.GetRange(ctx, "a/b/one", 2, 3)
			require.NoError(t, err)
			require.Equal(t, "234", string(r))
			r, err = b.GetRange(ctx, "a/b/one", 8, 100) // truncated at the end, like S3
			require.NoError(t, err)
			require.Equal(t, "89", string(r))
			r, err = b.GetRange(ctx, "a/b/one", 50, 5) // past the end
			require.NoError(t, err)
			require.Empty(t, r)

			// overwrite replaces
			require.NoError(t, b.Put(ctx, "a/two", []byte("replaced")))
			got, _ = b.Get(ctx, "a/two")
			require.Equal(t, "replaced", string(got))

			keys, err := b.List(ctx, "a/")
			require.NoError(t, err)
			require.Equal(t, []string{"a/b/one", "a/two"}, keys)
			keys, _ = b.List(ctx, "")
			require.Equal(t, []string{"a/b/one", "a/two", "c"}, keys)

			require.NoError(t, b.Delete(ctx, "a/two"))
			keys, _ = b.List(ctx, "a/")
			require.Equal(t, []string{"a/b/one"}, keys)

			for _, bad := range []string{"", "/abs", "a/../b", "x\x00y"} {
				require.Error(t, b.Put(ctx, bad, nil), "key %q", bad)
			}
		})
	}
}

func TestMemoryDoesNotAlias(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	in := []byte("abc")
	require.NoError(t, m.Put(ctx, "k", in))
	in[0] = 'X'
	got, _ := m.Get(ctx, "k")
	require.Equal(t, "abc", string(got))
	got[1] = 'Y'
	got2, _ := m.Get(ctx, "k")
	require.Equal(t, "abc", string(got2))
}

func TestDeleteMany(t *testing.T) {
	ctx := context.Background()
	for name, b := range buckets(t) {
		t.Run(name, func(t *testing.T) {
			bd, ok := b.(BatchDeleter)
			require.True(t, ok, "the filesystem and memory buckets delete in batches")
			for _, k := range []string{"a/1", "a/2", "a/3", "b/1"} {
				require.NoError(t, b.Put(ctx, k, []byte(k)))
			}

			require.Empty(t, bd.DeleteMany(ctx, nil))

			errs := bd.DeleteMany(ctx, []string{"a/1", "gone", "a/3"})
			require.Equal(t, []error{nil, nil, nil}, errs, "one entry for each key, and a missing key is not an error")
			keys, err := b.List(ctx, "")
			require.NoError(t, err)
			require.Equal(t, []string{"a/2", "b/1"}, keys)

			// the same key twice in a request is not an error either
			require.Equal(t, []error{nil, nil}, bd.DeleteMany(ctx, []string{"a/2", "a/2"}))

			// more than a request may carry: every key is refused, and nothing is deleted
			big := make([]string, MaxDeleteBatch+1)
			for i := range big {
				big[i] = "b/1"
			}
			errs = bd.DeleteMany(ctx, big)
			require.Len(t, errs, len(big))
			for _, err := range errs {
				require.ErrorContains(t, err, "at most 1000")
			}
			keys, _ = b.List(ctx, "")
			require.Equal(t, []string{"b/1"}, keys)

			// the largest request is fine
			require.NoError(t, errors.Join(bd.DeleteMany(ctx, big[:MaxDeleteBatch])...))
			keys, _ = b.List(ctx, "")
			require.Empty(t, keys)
		})
	}
}

// A key that cannot be deleted fails alone: the others in the request are deleted.
func TestDeleteManyFailsPerKey(t *testing.T) {
	ctx := context.Background()
	fsb, err := NewFS(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, fsb.Put(ctx, "x", []byte("1")))
	require.NoError(t, fsb.Put(ctx, "y", []byte("2")))

	errs := fsb.DeleteMany(ctx, []string{"x", "a/../b", "y"})
	require.NoError(t, errs[0])
	require.Error(t, errs[1], "an invalid key")
	require.NoError(t, errs[2])
	keys, err := fsb.List(ctx, "")
	require.NoError(t, err)
	require.Empty(t, keys)
}

package objstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
)

// An S3 bucket is tested where there is a store to test it against: COWBOY_S3_TEST_ENDPOINT names a host:port of an S3-compatible store
// that speaks plain HTTP, and COWBOY_S3_TEST_ACCESS_KEY and COWBOY_S3_TEST_SECRET_KEY its credentials. SeaweedFS is the one tools/dev/k8s
// runs, and these tests pass on it:
//
//	docker run -d --rm -p 9000:8333 -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=testtest1 chrislusf/seaweedfs:4.56 server -dir=/data -s3 -s3.port=8333
//	COWBOY_S3_TEST_ENDPOINT=localhost:9000 COWBOY_S3_TEST_ACCESS_KEY=test COWBOY_S3_TEST_SECRET_KEY=testtest1 go test ./pkg/objstore
//
// Without it the contract tests leave the S3 bucket out. Each call makes a bucket of its own, with prefix as its prefix, and removes it
// when the test ends.
func testS3(t *testing.T, prefix string) *S3 {
	t.Helper()
	endpoint := os.Getenv("COWBOY_S3_TEST_ENDPOINT")
	if endpoint == "" {
		return nil
	}
	id := make([]byte, 6)
	_, err := rand.Read(id)
	require.NoError(t, err)
	ctx := context.Background()
	b, err := NewS3(ctx, S3Config{
		Endpoint:  endpoint,
		Bucket:    "cowboy-test-" + hex.EncodeToString(id),
		Prefix:    prefix,
		Insecure:  true,
		Create:    true,
		AccessKey: os.Getenv("COWBOY_S3_TEST_ACCESS_KEY"),
		SecretKey: os.Getenv("COWBOY_S3_TEST_SECRET_KEY"),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		keys, err := b.List(ctx, "")
		require.NoError(t, err)
		for len(keys) > 0 {
			n := min(len(keys), MaxDeleteBatch)
			require.NoError(t, errorsOf(b.DeleteMany(ctx, keys[:n])))
			keys = keys[n:]
		}
		require.NoError(t, b.c.RemoveBucket(ctx, b.bucket))
	})
	return b
}

func errorsOf(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func TestS3PrefixesKeepTheKeysOfOneBucketApart(t *testing.T) {
	a := testS3(t, "one/")
	if a == nil {
		t.Skip("COWBOY_S3_TEST_ENDPOINT is not set: no S3 store to test against")
	}
	ctx := context.Background()
	b, err := NewS3(ctx, S3Config{Endpoint: os.Getenv("COWBOY_S3_TEST_ENDPOINT"), Bucket: a.bucket, Prefix: "two/", Insecure: true,
		AccessKey: os.Getenv("COWBOY_S3_TEST_ACCESS_KEY"), SecretKey: os.Getenv("COWBOY_S3_TEST_SECRET_KEY")})
	require.NoError(t, err)

	require.NoError(t, a.Put(ctx, "x", []byte("from one")))
	require.NoError(t, b.Put(ctx, "x", []byte("from two")))
	require.NoError(t, b.Put(ctx, "y", []byte("only two")))

	got, err := a.Get(ctx, "x")
	require.NoError(t, err)
	require.Equal(t, "from one", string(got))
	keys, err := a.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []string{"x"}, keys, "the keys come back without the prefix, and the other cluster's are not there")
	keys, err = b.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []string{"x", "y"}, keys)
	_, err = a.Get(ctx, "y")
	require.ErrorIs(t, err, ErrNotFound)

	require.NoError(t, b.Delete(ctx, "x"))
	require.NoError(t, b.Delete(ctx, "y"))
}

// A large object goes in parts and comes back whole and in ranges.
func TestS3LargeObjects(t *testing.T) {
	b := testS3(t, "")
	if b == nil {
		t.Skip("COWBOY_S3_TEST_ENDPOINT is not set: no S3 store to test against")
	}
	ctx := context.Background()
	data := make([]byte, 40<<20) // more than the 16 MiB a part is
	_, err := rand.Read(data)
	require.NoError(t, err)
	require.NoError(t, b.Put(ctx, "big", data))

	sz, err := b.Size(ctx, "big")
	require.NoError(t, err)
	require.EqualValues(t, len(data), sz)
	got, err := b.Get(ctx, "big")
	require.NoError(t, err)
	require.True(t, string(data) == string(got), "the object is not what was put")
	r, err := b.GetRange(ctx, "big", 17<<20, 1<<20)
	require.NoError(t, err)
	require.True(t, string(data[17<<20:18<<20]) == string(r))

	require.NoError(t, b.Put(ctx, "empty", nil))
	got, err = b.Get(ctx, "empty")
	require.NoError(t, err)
	require.Empty(t, got)
	r, err = b.GetRange(ctx, "empty", 0, 5)
	require.NoError(t, err)
	require.Empty(t, r)
	r, err = b.GetRange(ctx, "big", 5, 0)
	require.NoError(t, err)
	require.Empty(t, r)
	_, err = b.GetRange(ctx, "nope", 5, 0)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestNewS3RefusesWhatCannotWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := NewS3(ctx, S3Config{Endpoint: "localhost:9000"})
	require.ErrorContains(t, err, "needs a name")

	_, err = NewS3(ctx, S3Config{Endpoint: "http://localhost:9000", Bucket: "b"})
	require.ErrorContains(t, err, "without a scheme")

	// a store that is not there stops the start with the bucket and the endpoint named, not the first push
	_, err = NewS3(ctx, S3Config{Endpoint: "127.0.0.1:1", Bucket: "logs", Insecure: true, AccessKey: "a", SecretKey: "b"})
	require.ErrorContains(t, err, `"logs"`)
	require.ErrorContains(t, err, "127.0.0.1:1")
}

// Amazon S3's buckets are shared with other things more often than not (the data bucket of a Loki cell is one), so a bucket there is
// refused without a prefix, and is never made. Nothing is connected to: these are refused before the client is made.
func TestNewS3OnAmazonNeedsAPrefixAndDoesNotMakeBuckets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, endpoint := range []string{"", "s3.amazonaws.com", "s3.dualstack.us-east-2.amazonaws.com", "S3.US-EAST-2.AMAZONAWS.COM:443"} {
		_, err := NewS3(ctx, S3Config{Endpoint: endpoint, Bucket: "shared", Region: "us-east-2"})
		require.ErrorContains(t, err, "name a prefix", endpoint)
		_, err = NewS3(ctx, S3Config{Endpoint: endpoint, Bucket: "shared", Region: "us-east-2", Prefix: "cowboy/", Create: true})
		require.ErrorContains(t, err, "does not make buckets", endpoint)
	}
	for _, endpoint := range []string{"minio:9000", "cowboy-s3:8333", "localhost:9000", "amazonaws.com.example.org"} {
		require.False(t, amazonS3(endpoint), endpoint)
	}
}

func TestCleanPrefix(t *testing.T) {
	for in, want := range map[string]string{"": "", "cowboy": "cowboy/", "cowboy/": "cowboy/", "cowboy/run-1": "cowboy/run-1/", "a/b/": "a/b/"} {
		got, err := cleanPrefix(in)
		require.NoError(t, err, in)
		require.Equal(t, want, got, in)
	}
	for _, bad := range []string{"/", "/cowboy", "cowboy//x", "../x", "a/../b", "a\\b", "a\x00b"} {
		_, err := cleanPrefix(bad)
		require.ErrorContains(t, err, "invalid key prefix", bad)
	}
}

// Purge takes the objects of its prefix out of a bucket and leaves everything else in it, and refuses a bucket with no prefix.
func TestS3PurgeStaysUnderItsPrefix(t *testing.T) {
	mine := testS3(t, "cowboy/run-1/")
	if mine == nil {
		t.Skip("COWBOY_S3_TEST_ENDPOINT is not set: no S3 store to test against")
	}
	ctx := context.Background()
	open := func(prefix string) *S3 {
		b, err := NewS3(ctx, S3Config{Endpoint: os.Getenv("COWBOY_S3_TEST_ENDPOINT"), Bucket: mine.bucket, Prefix: prefix, Insecure: true,
			AccessKey: os.Getenv("COWBOY_S3_TEST_ACCESS_KEY"), SecretKey: os.Getenv("COWBOY_S3_TEST_SECRET_KEY")})
		require.NoError(t, err)
		return b
	}
	other := open("cowboy/run-10/") // "cowboy/run-1" is not a prefix of its keys: the slash ends it
	loki := open("")                // what is in the bucket that is not Cowboy's
	for i := range 2500 {           // more than two requests of MaxDeleteBatch
		require.NoError(t, mine.Put(ctx, fmt.Sprintf("staging/%d.cpb", i), []byte("x")))
	}
	t.Cleanup(func() { // the bucket goes when the test ends, and only what is under mine's prefix is taken out by then
		_ = other.Delete(ctx, "staging/0.cpb")
		_ = loki.Delete(ctx, "fake/chunk")
	})
	require.NoError(t, other.Put(ctx, "staging/0.cpb", []byte("not mine")))
	require.NoError(t, loki.Put(ctx, "fake/chunk", []byte("loki's")))

	// a large put that was stopped in the middle leaves an upload that no listing of objects shows: one under the prefix, one beside it
	core := minio.Core{Client: mine.c}
	_, err := core.NewMultipartUpload(ctx, mine.bucket, mine.prefix+"staging/big.cpb", minio.PutObjectOptions{})
	require.NoError(t, err)
	_, err = core.NewMultipartUpload(ctx, mine.bucket, other.prefix+"staging/big.cpb", minio.PutObjectOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.c.RemoveIncompleteUpload(ctx, other.bucket, other.prefix+"staging/big.cpb") })

	empty, err := mine.Empty(ctx)
	require.NoError(t, err)
	require.False(t, empty)

	st, err := mine.Purge(ctx, true, 0)
	require.NoError(t, err)
	require.EqualValues(t, 2500, st.Objects)
	require.EqualValues(t, 2500, st.Bytes)
	require.EqualValues(t, 1, st.Uploads)
	require.True(t, strings.HasPrefix(st.First, "staging/"), st.First)
	keys, err := mine.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, keys, 2500, "a dry run deletes nothing")

	st, err = mine.Purge(ctx, false, 0)
	require.NoError(t, err)
	require.EqualValues(t, 2500, st.Objects)
	require.EqualValues(t, 1, st.Uploads)
	st, err = mine.Purge(ctx, true, 0)
	require.NoError(t, err)
	require.EqualValues(t, 0, st.Objects+st.Uploads, "the objects and the upload are gone")
	st, err = other.Purge(ctx, true, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, st.Uploads, "the upload of the other prefix is still there")
	empty, err = mine.Empty(ctx)
	require.NoError(t, err)
	require.True(t, empty)

	got, err := other.Get(ctx, "staging/0.cpb")
	require.NoError(t, err)
	require.Equal(t, "not mine", string(got))
	got, err = loki.Get(ctx, "fake/chunk")
	require.NoError(t, err)
	require.Equal(t, "loki's", string(got))

	_, err = loki.Purge(ctx, true, 0)
	require.ErrorContains(t, err, "no prefix")
	_, err = loki.Purge(ctx, false, 0)
	require.ErrorContains(t, err, "no prefix")
	got, err = loki.Get(ctx, "fake/chunk")
	require.NoError(t, err, "a refused purge deletes nothing")
	require.Equal(t, "loki's", string(got))
}

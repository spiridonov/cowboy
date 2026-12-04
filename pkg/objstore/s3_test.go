package objstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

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

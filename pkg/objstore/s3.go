package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config says where an S3 bucket is and how to reach it.
type S3Config struct {
	// Endpoint is the host, or host:port, of the S3 API, without a scheme. Empty is Amazon S3 (s3.amazonaws.com); MinIO and the
	// other S3-compatible stores name theirs.
	Endpoint string
	// Bucket is the bucket the objects live in.
	Bucket string
	// Prefix is put in front of every key, so that one bucket can hold more than one cluster. Empty is none.
	Prefix string
	// Region is the region of the bucket. Empty finds it (for Amazon S3) or takes us-east-1 (for the other stores).
	Region string
	// Insecure uses plain HTTP; the default is TLS.
	Insecure bool
	// Create makes the bucket if it is not there, which a dev cluster with a MinIO of its own wants. Processes that start together
	// may all ask for it: a bucket that another one made first is fine.
	Create bool
	// AccessKey and SecretKey are static credentials, which tests use. Empty takes them from the environment (AWS_ACCESS_KEY_ID and
	// AWS_SECRET_ACCESS_KEY, or MINIO_ACCESS_KEY and MINIO_SECRET_KEY), then from the role of the instance or the pod. A secret is
	// never a flag: it would show in the process list.
	AccessKey, SecretKey string
}

// S3 is a Bucket in an S3 bucket, or one of an S3-compatible store. It is safe for concurrent use.
type S3 struct {
	c      *minio.Client
	bucket string
	prefix string
}

var (
	_ Bucket       = (*S3)(nil)
	_ BatchDeleter = (*S3)(nil)
)

// NewS3 connects to the bucket of cfg: it checks that the bucket is there (making it when cfg.Create says so), so that a wrong
// endpoint, bucket or credential stops a process at its start, not at its first push.
func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("objstore: an S3 bucket needs a name")
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = "s3.amazonaws.com"
	}
	if strings.Contains(endpoint, "://") {
		return nil, fmt.Errorf("objstore: the S3 endpoint %q is a host or host:port, without a scheme (plain HTTP is a setting of its own)", endpoint)
	}
	var creds *credentials.Credentials
	if cfg.AccessKey != "" || cfg.SecretKey != "" {
		creds = credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, "")
	} else {
		creds = credentials.NewChainCredentials([]credentials.Provider{
			&credentials.EnvAWS{},
			&credentials.EnvMinio{},
			&credentials.IAM{Client: &http.Client{Transport: http.DefaultTransport}},
		})
	}
	c, err := minio.New(endpoint, &minio.Options{Creds: creds, Secure: !cfg.Insecure, Region: cfg.Region})
	if err != nil {
		return nil, fmt.Errorf("objstore: S3 client for %s: %w", endpoint, err)
	}
	exists, err := c.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("objstore: S3 bucket %q at %s: %w", cfg.Bucket, endpoint, err)
	}
	if !exists {
		if !cfg.Create {
			return nil, fmt.Errorf("objstore: S3 bucket %q at %s does not exist", cfg.Bucket, endpoint)
		}
		err := c.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: cfg.Region})
		if code := minio.ToErrorResponse(err).Code; err != nil && code != "BucketAlreadyOwnedByYou" && code != "BucketAlreadyExists" {
			return nil, fmt.Errorf("objstore: making S3 bucket %q at %s: %w", cfg.Bucket, endpoint, err)
		}
	}
	return &S3{c: c, bucket: cfg.Bucket, prefix: cfg.Prefix}, nil
}

// key is the name an object has in the S3 bucket.
func (s *S3) key(key string) (string, error) {
	if err := validKey(key); err != nil {
		return "", err
	}
	return s.prefix + key, nil
}

// missing says whether err is S3's answer for a key that is not there.
func missing(err error) bool { return minio.ToErrorResponse(err).Code == "NoSuchKey" }

func (s *S3) Put(ctx context.Context, key string, data []byte) error {
	k, err := s.key(key)
	if err != nil {
		return err
	}
	// The payload is not hashed: over TLS S3 does not ask for it, and a MinIO on a plain connection inside a cluster does not need
	// it, which would cost a core for each GB/s.
	_, err = s.c.PutObject(ctx, s.bucket, k, bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: "application/octet-stream", DisableContentSha256: true})
	return err
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, error) {
	k, err := s.key(key)
	if err != nil {
		return nil, err
	}
	obj, err := s.c.GetObject(ctx, s.bucket, k, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	info, err := obj.Stat() // the request goes out here, and a missing key is found
	if missing(err) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	buf := make([]byte, info.Size)
	if _, err := io.ReadFull(obj, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (s *S3) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("objstore: bad range %d+%d", off, length)
	}
	if length == 0 { // S3 has no empty range: only whether the key is there
		if _, err := s.Size(ctx, key); err != nil {
			return nil, err
		}
		return []byte{}, nil
	}
	k, err := s.key(key)
	if err != nil {
		return nil, err
	}
	var opts minio.GetObjectOptions
	if err := opts.SetRange(off, off+length-1); err != nil {
		return nil, err
	}
	obj, err := s.c.GetObject(ctx, s.bucket, k, opts)
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(obj, length)); err != nil {
		switch {
		case missing(err):
			return nil, ErrNotFound
		case minio.ToErrorResponse(err).Code == "InvalidRange": // the range starts at or past the end
			return []byte{}, nil
		}
		return nil, err
	}
	if buf.Len() == 0 {
		return []byte{}, nil
	}
	return buf.Bytes(), nil
}

func (s *S3) Size(ctx context.Context, key string) (int64, error) {
	k, err := s.key(key)
	if err != nil {
		return 0, err
	}
	info, err := s.c.StatObject(ctx, s.bucket, k, minio.StatObjectOptions{})
	if missing(err) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	return info.Size, nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	k, err := s.key(key)
	if err != nil {
		return err
	}
	err = s.c.RemoveObject(ctx, s.bucket, k, minio.RemoveObjectOptions{})
	if missing(err) {
		return nil
	}
	return err
}

// DeleteMany is S3's DeleteObjects: one request for the keys, of which an invalid one fails alone; see BatchDeleter.
func (s *S3) DeleteMany(ctx context.Context, keys []string) []error {
	errs := make([]error, len(keys))
	if len(keys) > MaxDeleteBatch {
		err := errBatchTooBig(len(keys))
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	at := make(map[string][]int, len(keys)) // the positions of each key, which may be there twice
	var send []string
	for i, key := range keys {
		k, err := s.key(key)
		if err != nil {
			errs[i] = err
			continue
		}
		if at[k] == nil {
			send = append(send, k)
		}
		at[k] = append(at[k], i)
	}
	if len(send) == 0 {
		return errs
	}
	in := make(chan minio.ObjectInfo, len(send))
	for _, k := range send {
		in <- minio.ObjectInfo{Key: k}
	}
	close(in)
	for r := range s.c.RemoveObjects(ctx, s.bucket, in, minio.RemoveObjectsOptions{}) {
		if r.Err == nil || missing(r.Err) {
			continue
		}
		for _, i := range at[r.ObjectName] {
			errs[i] = r.Err
		}
	}
	return errs
}

func (s *S3) List(ctx context.Context, prefix string) ([]string, error) {
	ctx, cancel := context.WithCancel(ctx) // stops the listing when this returns early
	defer cancel()
	var out []string
	for o := range s.c.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix + prefix, Recursive: true}) {
		if o.Err != nil {
			return nil, o.Err
		}
		out = append(out, strings.TrimPrefix(o.Key, s.prefix))
	}
	sort.Strings(out)
	return out, nil
}

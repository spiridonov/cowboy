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
	"sync"
	"sync/atomic"
	"time"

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
	// Prefix is put in front of every key, so that one bucket can hold more than one cluster. Empty is none, which Amazon S3 does not
	// take: a bucket there may hold other things (the bucket of a Loki cell does), so that Cowboy's keys are always under a prefix of
	// its own. A prefix that does not end in "/" gets one.
	Prefix string
	// Region is the region of the bucket. Empty finds it (for Amazon S3) or takes us-east-1 (for the other stores).
	Region string
	// Insecure uses plain HTTP; the default is TLS.
	Insecure bool
	// Create makes the bucket if it is not there, which a dev cluster with a MinIO of its own wants. Processes that start together
	// may all ask for it: a bucket that another one made first is fine. Amazon S3 does not take it: a bucket there is made by
	// whoever owns the account, and a name with a typo in it is not to become one.
	Create bool
	// AccessKey and SecretKey are static credentials, which tests use. Empty takes them from the environment (AWS_ACCESS_KEY_ID and
	// AWS_SECRET_ACCESS_KEY, or MINIO_ACCESS_KEY and MINIO_SECRET_KEY), then from the role of the instance or the pod. A secret is
	// never a flag: it would show in the process list.
	AccessKey, SecretKey string
}

// S3 is a Bucket in an S3 bucket, or one of an S3-compatible store. It is safe for concurrent use.
type S3 struct {
	c        *minio.Client
	bucket   string
	prefix   string
	progress func(phase string, st PurgeStats) // see SetProgress; nil is none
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
	prefix, err := cleanPrefix(cfg.Prefix)
	if err != nil {
		return nil, err
	}
	if amazonS3(endpoint) {
		if prefix == "" {
			return nil, fmt.Errorf("objstore: the bucket %q is on Amazon S3, where it may hold what is not Cowboy's: name a prefix for Cowboy's keys (--object-s3-prefix)", cfg.Bucket)
		}
		if cfg.Create {
			return nil, fmt.Errorf("objstore: Cowboy does not make buckets on Amazon S3 (%q): the bucket must be there already", cfg.Bucket)
		}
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
	return &S3{c: c, bucket: cfg.Bucket, prefix: prefix}, nil
}

// amazonS3 says whether endpoint (a host or host:port) is Amazon S3's, whose buckets are shared with other things more often than not.
func amazonS3(endpoint string) bool {
	host, _, _ := strings.Cut(endpoint, ":")
	host = strings.ToLower(host)
	return strings.HasSuffix(host, ".amazonaws.com") || strings.HasSuffix(host, ".amazonaws.com.cn")
}

// cleanPrefix checks a key prefix and ends it in "/", so that "cowboy" is the keys under cowboy/ and not those of cowboyfoo. Empty is none.
func cleanPrefix(prefix string) (string, error) {
	if prefix == "" {
		return "", nil
	}
	if strings.HasPrefix(prefix, "/") || strings.Contains(prefix, "..") || strings.Contains(prefix, "//") || strings.ContainsAny(prefix, "\\\x00") {
		return "", fmt.Errorf("objstore: invalid key prefix %q (no leading slash, no empty or .. part)", prefix)
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return prefix, nil
}

// Prefix is what every key of this bucket has in front of it in the S3 bucket: empty, or ending in "/".
func (s *S3) Prefix() string { return s.prefix }

// SetProgress makes Purge call f with what it has done so far every PurgeProgressEvery objects, and when it ends a phase (the listing,
// the aborting of uploads). f is called from the goroutine of Purge.
func (s *S3) SetProgress(f func(phase string, st PurgeStats)) { s.progress = f }

// PurgeProgressEvery is how many objects Purge counts between two calls of the function SetProgress sets.
const PurgeProgressEvery = 10000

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

// Empty says whether there is no object under the bucket's prefix.
func (s *S3) Empty(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for o := range s.c.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix, Recursive: true, MaxKeys: 1}) {
		if o.Err != nil {
			return false, o.Err
		}
		return false, nil
	}
	return true, nil
}

// PurgeStats says what Purge found under the prefix.
type PurgeStats struct {
	// Objects and Bytes are the objects deleted, or found when it was a dry run.
	Objects, Bytes int64
	// Uploads is the number of multipart uploads that were never completed under the prefix (a process that was stopped in the middle of
	// a large put leaves one): they are not objects, a listing does not show them, and the bucket bills their parts until they are aborted.
	Uploads int64
	// First is the first key found, without the prefix (empty if there was none), so that a dry run shows what it would delete.
	First string
	// Truncated is true when a dry run stopped counting at DryRunLimit objects: there are more.
	Truncated bool
	// UploadsNotChecked is true when the credentials may not list the unfinished multipart uploads (s3:ListBucketMultipartUploads): the
	// objects were purged, and whether an upload is left under the prefix is not known.
	UploadsNotChecked bool
}

// DryRunLimit is how many objects a dry run of Purge counts before it stops and says there are more: a prefix of a test can hold millions
// of small objects, and a listing of them is an hour of requests to a bucket that other things use.
const DryRunLimit = 100000

// PurgeWorkers is how many requests that delete a batch of keys a Purge has in flight at once.
const PurgeWorkers = 4

// Purge deletes every object under the bucket's prefix, and none outside it, in requests of MaxDeleteBatch keys, and aborts the
// multipart uploads that were never completed under it. It is what takes a test's objects out of a bucket that holds other things, so it
// refuses a bucket that has no prefix, which would be the whole of the S3 bucket, and it checks the key of every object it is about to
// delete. maxPerSecond (0 is no limit) is how many keys it deletes a second, at most: a bucket that other things use does not want a
// delete of millions of keys as fast as the store takes it. With dryRun it only counts. It stops at the first object that cannot be
// deleted, and the stats say how far it got. It deletes the current versions of the keys: a bucket with versioning keeps the rest until
// its own rules expire them.
func (s *S3) Purge(ctx context.Context, dryRun bool, maxPerSecond int) (PurgeStats, error) {
	var st PurgeStats
	if s.prefix == "" {
		return st, errors.New("objstore: purge refuses a bucket with no prefix: it would delete the whole S3 bucket")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := time.Now()
	var deleted atomic.Int64
	pace := func() { // waits until the keys deleted so far are not more than maxPerSecond for the time since the start
		if maxPerSecond <= 0 {
			return
		}
		if wait := time.Duration(deleted.Load())*time.Second/time.Duration(maxPerSecond) - time.Since(start); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
			}
		}
	}
	// A request of MaxDeleteBatch keys takes about a second, so one at a time is about 1,000 keys a second: PurgeWorkers of them are in
	// flight at once, and pace holds all of them to maxPerSecond.
	var (
		batch    []string
		batches  = make(chan []string, PurgeWorkers)
		workers  sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	for i := 0; i < PurgeWorkers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for b := range batches {
				in := make(chan minio.ObjectInfo, len(b))
				for _, k := range b {
					in <- minio.ObjectInfo{Key: k}
				}
				close(in)
				for r := range s.c.RemoveObjects(ctx, s.bucket, in, minio.RemoveObjectsOptions{}) {
					if r.Err != nil && !missing(r.Err) {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("objstore: purge: deleting %q: %w", r.ObjectName, r.Err)
							cancel()
						})
					}
				}
				deleted.Add(int64(len(b)))
				pace()
			}
		}()
	}
	// stop ends the workers (what is queued is deleted first) and returns the first error that one of them met
	stop := func() error {
		close(batches)
		workers.Wait()
		return firstErr
	}
	// fail ends the workers and returns the error that stopped the purge: the first of a worker, if there is one (the error of the listing or
	// of the queue is then only the cancellation that it made), else err
	fail := func(err error) error {
		if serr := stop(); serr != nil {
			return serr
		}
		return err
	}
	flush := func() error {
		if len(batch) == 0 || dryRun {
			batch = batch[:0]
			return nil
		}
		b := append([]string(nil), batch...)
		batch = batch[:0]
		select {
		case batches <- b:
		case <-ctx.Done():
		}
		return ctx.Err()
	}
	for o := range s.c.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.prefix, Recursive: true}) {
		if o.Err != nil {
			return st, fail(o.Err)
		}
		if !strings.HasPrefix(o.Key, s.prefix) { // the listing is for the prefix; this is a check that it was
			return st, fail(fmt.Errorf("objstore: purge: the listing returned %q, which is not under %q: nothing more is deleted", o.Key, s.prefix))
		}
		if st.Objects == 0 {
			st.First = strings.TrimPrefix(o.Key, s.prefix)
		}
		batch = append(batch, o.Key)
		st.Objects++
		st.Bytes += o.Size
		if s.progress != nil && st.Objects%PurgeProgressEvery == 0 {
			s.progress("objects", st)
		}
		if len(batch) == MaxDeleteBatch {
			if err := flush(); err != nil {
				return st, fail(err)
			}
		}
		if dryRun && st.Objects >= DryRunLimit {
			st.Truncated = true
			return st, fail(nil)
		}
	}
	if err := flush(); err != nil {
		return st, fail(err)
	}
	if err := stop(); err != nil {
		return st, err
	}
	if s.progress != nil {
		s.progress("objects done", st)
	}
	last := ""
	for u := range s.c.ListIncompleteUploads(ctx, s.bucket, s.prefix, true) {
		if u.Err != nil {
			if minio.ToErrorResponse(u.Err).Code == "AccessDenied" {
				st.UploadsNotChecked = true
				break
			}
			return st, u.Err
		}
		if !strings.HasPrefix(u.Key, s.prefix) {
			return st, fmt.Errorf("objstore: purge: the listing of uploads returned %q, which is not under %q: nothing more is aborted", u.Key, s.prefix)
		}
		st.Uploads++
		if dryRun || u.Key == last { // RemoveIncompleteUpload aborts all the uploads of a key at once
			continue
		}
		last = u.Key
		if err := s.c.RemoveIncompleteUpload(ctx, s.bucket, u.Key); err != nil {
			return st, fmt.Errorf("objstore: purge: aborting the uploads of %q: %w", u.Key, err)
		}
		deleted.Add(1)
		pace()
	}
	if s.progress != nil {
		s.progress("uploads done", st)
	}
	return st, ctx.Err()
}

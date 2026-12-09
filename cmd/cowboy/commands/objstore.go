package commands

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/spiridonov/cowboy/pkg/objstore"
)

// objstoreCmd is the base command of what is done to the S3 bucket that is the object store, apart from running Cowboy on it: checking that
// a process can use it, and taking a run's objects out of a bucket that holds other things.
var objstoreCmd = &cobra.Command{
	Use:   "objstore",
	Short: "Check or empty the S3 bucket that is the object store",
}

var objstoreFlags systemFlags

var (
	objstoreExpectEmpty bool
	objstoreYes         bool
	objstoreRate        int
)

var objstoreCheckCmd = &cobra.Command{
	Use:   "check",
	Short: "Write, read and delete one object under the prefix, to see that this process can use the bucket",
	Long: `Connects to the S3 bucket the --object-s3-* flags name with the credentials of this process (the environment's, or the role of the
pod), writes a marker object under the prefix, reads it back whole and by range, and deletes it. With --expect-empty it first fails if
there is any object under the prefix: a run that starts over a prefix that holds the objects of another run would mix them.`,
	Args:         cobra.NoArgs,
	SilenceUsage: true, // a refusal is a line, not the usage of the command
	RunE: func(cmd *cobra.Command, _ []string) error {
		f := &objstoreFlags
		if err := f.needBucket(); err != nil {
			return err
		}
		b, err := f.s3Client()
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "bucket %s, prefix %q\n", f.s3Bucket, b.Prefix())
		ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
		defer cancel()
		if objstoreExpectEmpty {
			empty, err := b.Empty(ctx)
			if err != nil {
				return fmt.Errorf("listing under the prefix: %w", err)
			}
			if !empty {
				return fmt.Errorf("there are objects under the prefix %q already, which a run would mix with its own: `cowboy objstore purge` shows what they are", b.Prefix())
			}
			fmt.Fprintln(cmd.OutOrStdout(), "nothing is under the prefix")
		}
		id := make([]byte, 8)
		if _, err := rand.Read(id); err != nil {
			return err
		}
		key := "check/" + hex.EncodeToString(id)
		want := []byte("cowboy objstore check " + hex.EncodeToString(id))
		if err := b.Put(ctx, key, want); err != nil {
			return fmt.Errorf("writing %s: %w", key, err)
		}
		got, err := b.Get(ctx, key)
		if err != nil {
			return fmt.Errorf("reading %s back: %w", key, err)
		}
		part, err := b.GetRange(ctx, key, 7, 7)
		if err != nil {
			return fmt.Errorf("reading a range of %s: %w", key, err)
		}
		if !bytes.Equal(got, want) || !bytes.Equal(part, want[7:14]) {
			return errors.New("the marker object came back different from what was written")
		}
		if err := b.Delete(ctx, key); err != nil {
			return fmt.Errorf("deleting %s: %w", key, err)
		}
		fmt.Fprintln(cmd.OutOrStdout(), "write, read, range read and delete work")
		return nil
	},
}

var objstorePurgeCmd = &cobra.Command{
	Use:   "purge",
	Short: "Delete every object under the prefix, and nothing else in the bucket",
	Long: `Lists what is under the --object-s3-prefix of the bucket and says how many objects and bytes it is. Without --yes that is all it does.
With --yes it deletes them, in requests of 1000 keys, at most --max-per-second keys a second, and aborts the multipart uploads that were never completed under the prefix. It refuses a bucket with no prefix (that would be all of it), checks the key of every
object it deletes, and deletes only the current versions: a bucket with versioning keeps the rest until its own rules expire them.`,
	Args:         cobra.NoArgs,
	SilenceUsage: true, // a refusal is a line, not the usage of the command
	RunE: func(cmd *cobra.Command, _ []string) error {
		f := &objstoreFlags
		if err := f.needBucket(); err != nil {
			return err
		}
		b, err := f.s3Client()
		if err != nil {
			return err
		}
		out := cmd.OutOrStdout()
		fmt.Fprintf(out, "bucket %s, prefix %q\n", f.s3Bucket, b.Prefix())
		began := time.Now()
		b.SetProgress(func(phase string, st objstore.PurgeStats) {
			fmt.Fprintf(out, "%s: %s: %d objects, %.1f GB, %d unfinished uploads so far\n", time.Since(began).Round(time.Second), phase, st.Objects, float64(st.Bytes)/1e9, st.Uploads)
		})
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Hour)
		defer cancel()
		st, err := b.Purge(ctx, !objstoreYes, objstoreRate)
		verb := "deleted"
		if !objstoreYes {
			verb = "found (a dry run: --yes deletes them)"
		}
		more := ""
		if st.Truncated {
			more = fmt.Sprintf("at least (the count stopped at %d: there are more) ", objstore.DryRunLimit)
		}
		fmt.Fprintf(out, "%s%d objects, %.1f GB, %d unfinished multipart uploads %s", more, st.Objects, float64(st.Bytes)/1e9, st.Uploads, verb)
		if st.First != "" {
			fmt.Fprintf(out, "; the first is %q", st.First)
		}
		fmt.Fprintln(out)
		if st.UploadsNotChecked {
			fmt.Fprintln(out, "WARNING: the role may not list the unfinished multipart uploads (s3:ListBucketMultipartUploads), so whether one is left under the prefix is not known: a large put that was stopped leaves one, which the bucket bills until a lifecycle rule, or somebody who may, aborts it")
		}
		return err
	},
}

// needBucket refuses a command that has no bucket to work on: there is no directory object store for these commands.
func (f *systemFlags) needBucket() error {
	if f.s3Bucket == "" {
		return errors.New("--object-s3-bucket names the bucket to work on, and is not set")
	}
	return f.checkS3()
}

func init() {
	addS3Flags(objstoreCmd, &objstoreFlags)
	objstoreCheckCmd.Flags().BoolVar(&objstoreExpectEmpty, "expect-empty", false, "Fail if there is any object under the prefix")
	objstorePurgeCmd.Flags().BoolVar(&objstoreYes, "yes", false, "Delete the objects; without it the command only counts them")
	objstorePurgeCmd.Flags().IntVar(&objstoreRate, "max-per-second", 1000, "Delete at most this many keys a second (0 is no limit): the bucket is shared, and the store takes a delete faster than the things that use it want")
	objstoreCmd.AddCommand(objstoreCheckCmd, objstorePurgeCmd)
	rootCmd.AddCommand(objstoreCmd)
}

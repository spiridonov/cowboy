package commands

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// config parses flags the way a command line gives them, on a command that has the system flags.
func configOf(t *testing.T, args ...string) (map[string]int, int, int, error) {
	t.Helper()
	cmd := &cobra.Command{Use: "test"}
	var f systemFlags
	addSystemFlags(cmd, &f)
	require.NoError(t, cmd.ParseFlags(args))
	cfg, err := f.config()
	return cfg.TenantLimits, cfg.MaxStreamsPerTenant, cfg.PartitionStreams, err
}

// compose.yaml gives every node and the gateway these flags whether or not the user set the limits, and the defaults are empty ones: a node
// that refuses them does not start (it did, for a while: pflag's map flag takes no empty value).
func TestTheFlagsComposePassesByDefaultAreNoLimits(t *testing.T) {
	limits, max, partition, err := configOf(t, "--max-streams-per-tenant=0", "--tenant-stream-limit=", "--partition-streams=100000")
	require.NoError(t, err)
	require.Nil(t, limits)
	require.Zero(t, max)
	require.Equal(t, 100000, partition)

	limits, _, _, err = configOf(t)
	require.NoError(t, err)
	require.Nil(t, limits, "and so are no flags")
}

func TestTenantLimitsComeAsPairsRepeatedOrSeparatedByCommas(t *testing.T) {
	want := map[string]int{"big": 400000, "free": 0}
	for name, args := range map[string][]string{
		"repeated":  {"--tenant-stream-limit=big=400000", "--tenant-stream-limit=free=0"},
		"separated": {"--tenant-stream-limit=big=400000,free=0"},
	} {
		limits, _, _, err := configOf(t, args...)
		require.NoError(t, err, name)
		require.Equal(t, want, limits, name)
	}
	limits, _, _, err := configOf(t, "--tenant-stream-limit=big=400000")
	require.NoError(t, err)
	require.Equal(t, map[string]int{"big": 400000}, limits)
}

func TestATenantLimitThatIsNotATenantAndANumberIsRefused(t *testing.T) {
	for _, bad := range []string{"big", "big=", "=5", "big=ten", "big=-1", "big=1.5", "big=1,,free=2"} {
		_, _, _, err := configOf(t, "--tenant-stream-limit="+bad)
		require.Error(t, err, bad)
		require.Contains(t, err.Error(), "--tenant-stream-limit", bad)
	}
}

// s3Of parses flags like configOf and says what the S3 flags make of them, without connecting anywhere.
func s3Of(t *testing.T, args ...string) error {
	t.Helper()
	cmd := &cobra.Command{Use: "test"}
	var f systemFlags
	addSystemFlags(cmd, &f)
	require.NoError(t, cmd.ParseFlags(args))
	return f.checkS3()
}

func TestTheS3FlagsGoWithABucketAndInsteadOfTheDirectory(t *testing.T) {
	require.NoError(t, s3Of(t), "no flags: the directory is the object store")
	require.NoError(t, s3Of(t, "--object-dir=/objects"))
	require.NoError(t, s3Of(t, "--object-s3-bucket=logs", "--object-s3-endpoint=minio:9000", "--object-s3-insecure", "--object-s3-create-bucket"))

	require.ErrorContains(t, s3Of(t, "--object-s3-bucket=logs", "--object-dir=/objects"), "set one")
	for _, alone := range []string{"--object-s3-endpoint=minio:9000", "--object-s3-region=eu-west-1", "--object-s3-prefix=dev/", "--object-s3-insecure", "--object-s3-create-bucket"} {
		require.ErrorContains(t, s3Of(t, alone), "--object-s3-bucket", alone)
	}
}

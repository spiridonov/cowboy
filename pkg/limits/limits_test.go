package limits

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestATenantHasTheDefaultLimitUnlessItHasItsOwn(t *testing.T) {
	l := Limits{Default: 5_000, Tenants: map[string]int{"big": 50_000_000, "free": 0}}
	require.Equal(t, 5_000, l.Of("anyone"))
	require.Equal(t, 50_000_000, l.Of("big"))
	require.Equal(t, 0, l.Of("free"), "a limit of its own of zero is no limit, whatever the default is")

	require.Equal(t, 1, l.Partitions("anyone"))
	require.Equal(t, 5_000, l.Quota("anyone"), "one partition has the limit, exactly")
	require.Equal(t, 512, l.Partitions("big"))
	require.Equal(t, 98_633, l.Quota("big"))
	require.Equal(t, 1, l.Partitions("free"))
	require.Equal(t, 0, l.Quota("free"))
}

func TestThePartitionStreamsOfALimitsMoveThePartitions(t *testing.T) {
	l := Limits{Default: 40, PartitionStreams: 10}
	require.Equal(t, 4, l.Partitions("t"))
	require.Equal(t, 11, l.Quota("t"))
	l.PartitionStreams = 0
	require.Equal(t, 1, l.Partitions("t"), "zero is the default of 100k")
	require.Equal(t, 40, l.Quota("t"))
}

func TestLimitsMeanNothingBelowZero(t *testing.T) {
	require.NoError(t, Limits{}.Validate())
	require.NoError(t, Limits{Default: 1, Tenants: map[string]int{"a": 0, "b": 7}, PartitionStreams: 3}.Validate())
	require.ErrorContains(t, Limits{Default: -1}.Validate(), "default limit")
	require.ErrorContains(t, Limits{PartitionStreams: -1}.Validate(), "to a partition")
	require.ErrorContains(t, Limits{Tenants: map[string]int{"a": -1}}.Validate(), `"a"`)
	require.ErrorContains(t, Limits{Tenants: map[string]int{"": 1}}.Validate(), "needs a tenant")
}

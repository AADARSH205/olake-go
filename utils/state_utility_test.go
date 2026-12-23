package utils

import (
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/stretchr/testify/require"
)

func TestStateVersionFeatureBoundaries(t *testing.T) {
	original := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = original })

	// These versions are part of the persisted state contract. Keep the
	// expected cutoffs independent of the constants used by the helpers.
	for _, tc := range []struct {
		version                    int
		binary, decimal, fixedTime bool
	}{
		{0, false, false, false},
		{7, false, false, false},
		{8, true, false, false},
		{9, true, true, false},
		{10, true, true, true},
		{11, true, true, true},
	} {
		constants.LoadedStateVersion = tc.version
		require.Equal(t, tc.binary, IsBinarySupported(), "binary at state version %d", tc.version)
		require.Equal(t, tc.decimal, IsDecimalSupported(), "decimal at state version %d", tc.version)
		require.Equal(t, tc.fixedTime, IsFixedTimeSupported(), "fixed time at state version %d", tc.version)
	}
}

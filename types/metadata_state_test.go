package types

import (
	"testing"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

func TestSetMetadataStateResume(t *testing.T) {
	const checkpoint = `{"offset":9007199254740993}`
	for _, input := range []any{map[string]int64{"offset": 9007199254740993}, checkpoint} {
		state, err := SetMetadataState(input, "thread-1")
		require.NoError(t, err)
		require.Equal(t, "thread-1", state.ID)
		require.Equal(t, checkpoint, state.State)
	}
	state, err := SetMetadataState(make(chan int), "thread-1")
	require.Error(t, err)
	require.Nil(t, state)
}

func TestDedupInsertsRoundTrip(t *testing.T) {
	var state MetadataState
	data, err := json.Marshal(state)
	require.NoError(t, err)
	require.JSONEq(t, "{}", string(data))

	// An explicit false closes the overlap window. A missing update must
	// preserve that decision even after saving and reloading the checkpoint.
	for _, enabled := range []bool{true, false} {
		SetDedupInserts(&state, &enabled)
		SetDedupInserts(&state, nil)
		data, err = json.Marshal(state)
		require.NoError(t, err)
		var restored MetadataState
		require.NoError(t, json.Unmarshal(data, &restored))
		require.NotNil(t, restored.DedupInserts)
		require.Equal(t, enabled, *restored.DedupInserts)
	}
}

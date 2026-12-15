package jdbc

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLFilterBinary tests that a binary filter value is hex from state version 8 and text on older state. The
// schema is read from catalog JSON under that state version, as a sync reads its catalog.
func TestSQLFilterBinary(t *testing.T) {
	tests := []struct {
		name         string
		stateVersion int
		value        string
		expected     string
	}{
		{name: "hex", stateVersion: 8, value: "616263", expected: "`data` = X'616263'"},
		{name: "text before state version 8", stateVersion: 7, value: "616263", expected: "`data` = '616263'"},
		{name: "non-hex text before state version 8", stateVersion: 7, value: "update12", expected: "`data` = 'update12'"},
	}

	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			schema := types.NewTypeSchema()
			require.NoError(t, json.Unmarshal([]byte(`{"properties": {"data": {"type": ["binary"]}}}`), schema))
			stream := &types.ConfiguredStream{
				Stream: &types.Stream{Name: "users", Namespace: "db", Schema: schema},
				StreamMetadata: types.StreamMetadata{
					Normalization: new(true),
					FilterConfig: &types.FilterConfig{
						Conditions: []types.FilterCondition{{Column: "data", Operator: "=", Value: tc.value}},
					},
				},
			}

			filter, err := SQLFilter(stream, "mysql", "")
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}
}

// TestThresholdFilter tests that the cursor threshold applies to incremental streams, and to a full
// refresh only when its state already holds a cursor (a chunk of an incremental backfill run on its own).
func TestThresholdFilter(t *testing.T) {
	tests := []struct {
		name         string
		syncMode     types.SyncMode
		cursorValue  any
		expected     string
		expectedArgs []any
	}{
		{name: "incremental", syncMode: types.INCREMENTAL, cursorValue: 10, expected: "(`updated_at` IS NULL OR `updated_at` <= ?)", expectedArgs: []any{10}},
		{name: "full refresh with cursor in state", syncMode: types.FULLREFRESH, cursorValue: 10, expected: "(`updated_at` IS NULL OR `updated_at` <= ?)", expectedArgs: []any{10}},
		{name: "full refresh without cursor in state", syncMode: types.FULLREFRESH},
		{name: "cdc with cursor in state", syncMode: types.CDC, cursorValue: 10},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			schema := types.NewTypeSchema()
			require.NoError(t, json.Unmarshal([]byte(`{"properties": {"updated_at": {"type": ["integer"]}}}`), schema))
			stream := &types.ConfiguredStream{
				Stream:         &types.Stream{Name: "users", Namespace: "db", Schema: schema},
				StreamMetadata: types.StreamMetadata{SyncMode: tc.syncMode, CursorField: "updated_at"},
			}
			streamState := &types.StreamState{Stream: "users", Namespace: "db"}
			if tc.cursorValue != nil {
				streamState.State.Store("updated_at", tc.cursorValue)
			}
			state := &types.State{RWMutex: &sync.RWMutex{}, Type: types.StreamType, Streams: []*types.StreamState{streamState}}

			filter, args, err := ThresholdFilter(t.Context(), DriverOptions{Driver: constants.MySQL, Stream: stream, State: state})
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
			assert.Equal(t, tc.expectedArgs, args)
		})
	}
}

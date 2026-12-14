package jdbc

import (
	"encoding/json"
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

// sqlFilterStream is a stream with metadata as its selected stream settings, the way a sync reads them.
func sqlFilterStream(t *testing.T, metadata types.StreamMetadata) *types.ConfiguredStream {
	t.Helper()
	schema := types.NewTypeSchema()
	require.NoError(t, json.Unmarshal([]byte(`{"properties": {"data": {"type": ["binary"]}}}`), schema))
	return &types.ConfiguredStream{
		Stream:         &types.Stream{Name: "users", Namespace: "db", Schema: schema},
		StreamMetadata: metadata,
	}
}

// sqlFilterConfig is the selected stream settings of a structured filter (filter_config) with normalization on.
func sqlFilterConfig(logicalOperator string, conditions []types.FilterCondition) types.StreamMetadata {
	filter := &types.FilterConfig{LogicalOperator: logicalOperator, Conditions: conditions}
	return types.StreamMetadata{Normalization: new(true), FilterConfig: filter}
}

// TestSQLFilter tests the SQL a structured filter (filter_config) is pushed down as: the quoting of each driver, the
// literal of each value type, a null value, one and two conditions, and the threshold filter beside it.
func TestSQLFilter(t *testing.T) {
	timeText := "2022-07-01T15:30:00.000+00:00"
	tests := []struct {
		name       string
		driver     string
		threshold  string
		operator   string
		conditions []types.FilterCondition
		expected   string
	}{
		{name: "no condition", driver: "postgres", expected: ""},
		{name: "no condition keeps the threshold", driver: "postgres", threshold: `"id" > 5`, expected: `"id" > 5`},
		{
			name: "one condition, float", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "price", Operator: "<", Value: 239834.89}},
			expected:   `"price" < 239834.89`,
		},
		{
			name: "two conditions, And", driver: "postgres", operator: "And",
			conditions: []types.FilterCondition{{Column: "a", Operator: ">=", Value: float64(10)}, {Column: "b", Operator: "<=", Value: float64(20)}},
			expected:   `"a" >= 10 and "b" <= 20`,
		},
		{
			name: "two conditions, Or", driver: "postgres", operator: "Or",
			conditions: []types.FilterCondition{{Column: "a", Operator: "=", Value: float64(1)}, {Column: "b", Operator: "!=", Value: float64(2)}},
			expected:   `"a" = 1 or "b" != 2`,
		},
		{
			name: "threshold beside the filter", driver: "postgres", threshold: `"id" > 5`,
			conditions: []types.FilterCondition{{Column: "a", Operator: ">", Value: float64(1)}},
			expected:   `("id" > 5) AND ("a" > 1)`,
		},
		{
			name: "null with =", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "deleted_at", Operator: "=", Value: nil}},
			expected:   `"deleted_at" IS NULL`,
		},
		{
			name: "null with !=", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "deleted_at", Operator: "!=", Value: nil}},
			expected:   `"deleted_at" IS NOT NULL`,
		},
		{
			name: "text, with a quote escaped", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "name", Operator: "=", Value: "O'Brien"}},
			expected:   `"name" = 'O''Brien'`,
		},
		{
			name: "time text on postgres stays text", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "ts", Operator: ">=", Value: timeText}},
			expected:   `"ts" >= '2022-07-01T15:30:00.000+00:00'`,
		},
		{
			name: "time text on oracle", driver: "oracle",
			conditions: []types.FilterCondition{{Column: "TS", Operator: ">=", Value: timeText}},
			expected:   `"TS" >= TO_TIMESTAMP('2022-07-01 15:30:00.000', 'YYYY-MM-DD HH24:MI:SS.FF')`,
		},
		{
			name: "time text on db2", driver: "db2",
			conditions: []types.FilterCondition{{Column: "TS", Operator: ">=", Value: timeText}},
			expected:   `"TS" >= TIMESTAMP('2022-07-01 15:30:00.000000')`,
		},
		{
			name: "text that looks like a time but is none stays text", driver: "oracle",
			conditions: []types.FilterCondition{{Column: "TS", Operator: "=", Value: "2022-13-45T99:00:00Z"}},
			expected:   `"TS" = '2022-13-45T99:00:00Z'`,
		},
		{
			name: "bool on postgres", driver: "postgres", operator: "Or",
			conditions: []types.FilterCondition{{Column: "a", Operator: "=", Value: true}, {Column: "b", Operator: "=", Value: false}},
			expected:   `"a" = TRUE or "b" = FALSE`,
		},
		{
			name: "bool on mssql", driver: "mssql", operator: "Or",
			conditions: []types.FilterCondition{{Column: "a", Operator: "=", Value: true}, {Column: "b", Operator: "=", Value: false}},
			expected:   `[a] = 1 or [b] = 0`,
		},
		{
			name: "int and int64", driver: "mysql", operator: "And",
			conditions: []types.FilterCondition{{Column: "a", Operator: ">", Value: 5}, {Column: "b", Operator: "<", Value: int64(9223372036854775807)}},
			expected:   "`a` > 5 and `b` < 9223372036854775807",
		},
		{
			name: "any other value type is written as text", driver: "postgres",
			conditions: []types.FilterCondition{{Column: "a", Operator: "=", Value: json.Number("7")}},
			expected:   `"a" = '7'`,
		},
		{
			name: "an unknown driver is quoted as postgres", driver: "clickhouse",
			conditions: []types.FilterCondition{{Column: "a", Operator: "=", Value: float64(1)}},
			expected:   `"a" = 1`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metadata := sqlFilterConfig(tc.operator, tc.conditions)
			stream := sqlFilterStream(t, metadata)

			filter, err := SQLFilter(stream, tc.driver, tc.threshold)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}
}

// TestSQLFilterLegacy tests the SQL a legacy text filter (the "filter" field) is pushed down as: every value arrives
// as text and is told apart by its form.
func TestSQLFilterLegacy(t *testing.T) {
	tests := []struct {
		name     string
		driver   string
		filter   string
		expected string
	}{
		{name: "number", driver: "postgres", filter: `age > 18`, expected: `"age" > 18`},
		{name: "decimal number", driver: "postgres", filter: `price <= 99.99`, expected: `"price" <= 99.99`},
		{name: "quoted text", driver: "postgres", filter: `name = "John Doe"`, expected: `"name" = 'John Doe'`},
		{name: "quoted text, with a quote escaped", driver: "postgres", filter: `name = "O'Brien"`, expected: `"name" = 'O''Brien'`},
		{name: "plain word", driver: "postgres", filter: `status = active`, expected: `"status" = 'active'`},
		{name: "bool on postgres", driver: "postgres", filter: `flag = true`, expected: `"flag" = TRUE`},
		{name: "bool on mssql", driver: "mssql", filter: `flag = false`, expected: `[flag] = 0`},
		{name: "the word null with =", driver: "postgres", filter: `deleted_at = null`, expected: `"deleted_at" IS NULL`},
		{name: "the word null with !=", driver: "mysql", filter: `deleted_at != NULL`, expected: "`deleted_at` IS NOT NULL"},
		{name: "two conditions, and", driver: "postgres", filter: `age > 18 and status = "active"`, expected: `"age" > 18 and "status" = 'active'`},
		{name: "two conditions, OR", driver: "postgres", filter: `age < 5 OR flag = true`, expected: `"age" < 5 OR "flag" = TRUE`},
		{name: "quoted column name", driver: "postgres", filter: `"user-id" = 7`, expected: `"user-id" = 7`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metadata := types.StreamMetadata{Normalization: new(true), Filter: tc.filter}
			stream := sqlFilterStream(t, metadata)

			filter, err := SQLFilter(stream, tc.driver, "")
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}
}

// TestSQLFilterErrors tests the filters SQLFilter refuses.
func TestSQLFilterErrors(t *testing.T) {
	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })
	constants.LoadedStateVersion = 8

	nullWithGreater := []types.FilterCondition{{Column: "a", Operator: ">", Value: nil}}
	nullInSecondCondition := []types.FilterCondition{{Column: "a", Operator: "=", Value: float64(1)}, {Column: "b", Operator: "<", Value: nil}}
	binaryNotHex := []types.FilterCondition{{Column: "data", Operator: "=", Value: "zz"}}
	tests := []struct {
		name     string
		metadata types.StreamMetadata
		message  string
	}{
		{name: "null with an operator that is not = or !=", metadata: sqlFilterConfig("", nullWithGreater), message: "operator > not supported with NULL"},
		{name: "null in the second condition", metadata: sqlFilterConfig("And", nullInSecondCondition), message: "operator < not supported with NULL"},
		{name: "binary column with a value that is not hex", metadata: sqlFilterConfig("", binaryNotHex), message: "is not hex"},
		{name: "legacy filter that cannot be read", metadata: types.StreamMetadata{Filter: `age >> 18`}, message: "failed to parse stream filter"},
		{name: "legacy null with an operator that is not = or !=", metadata: types.StreamMetadata{Filter: `age > null`}, message: "operator > not supported with NULL"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stream := sqlFilterStream(t, tc.metadata)

			_, err := SQLFilter(stream, "mysql", "")
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.message)
		})
	}
}

// TestSQLFilterIgnoredWithNormalizationOff tests that a structured filter is not pushed down when normalization is
// off: only the threshold filter is left.
func TestSQLFilterIgnoredWithNormalizationOff(t *testing.T) {
	conditions := []types.FilterCondition{{Column: "a", Operator: "=", Value: float64(1)}}
	metadata := sqlFilterConfig("", conditions)
	metadata.Normalization = new(false)
	stream := sqlFilterStream(t, metadata)

	filter, err := SQLFilter(stream, "postgres", `"id" > 5`)
	require.NoError(t, err)
	assert.Equal(t, `"id" > 5`, filter)
}

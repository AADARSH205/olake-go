package driver

import (
	"testing"
	"time"

	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// mongoCondition is the BSON of one condition: {column: {operator: value}}.
func mongoCondition(column, operator string, value any) bson.D {
	return bson.D{{Key: column, Value: bson.D{{Key: operator, Value: value}}}}
}

// TestBuildMongoCondition tests the BSON of one condition of a structured filter (filter_config): each operator, and
// how a value is turned into the type MongoDB compares.
func TestBuildMongoCondition(t *testing.T) {
	objectID, err := primitive.ObjectIDFromHex("62a1c5577146a407536dbd74")
	require.NoError(t, err)
	timeValue := time.Date(2022, 7, 1, 15, 30, 0, 0, time.UTC)

	tests := []struct {
		name      string
		condition types.FilterCondition
		expected  bson.D
	}{
		{name: "operator >", condition: types.FilterCondition{Column: "a", Operator: ">", Value: float64(1)}, expected: mongoCondition("a", "$gt", float64(1))},
		{name: "operator >=", condition: types.FilterCondition{Column: "a", Operator: ">=", Value: float64(1)}, expected: mongoCondition("a", "$gte", float64(1))},
		{name: "operator <", condition: types.FilterCondition{Column: "a", Operator: "<", Value: float64(1)}, expected: mongoCondition("a", "$lt", float64(1))},
		{name: "operator <=", condition: types.FilterCondition{Column: "a", Operator: "<=", Value: float64(1)}, expected: mongoCondition("a", "$lte", float64(1))},
		{name: "operator =", condition: types.FilterCondition{Column: "a", Operator: "=", Value: float64(1)}, expected: mongoCondition("a", "$eq", float64(1))},
		{name: "operator !=", condition: types.FilterCondition{Column: "a", Operator: "!=", Value: float64(1)}, expected: mongoCondition("a", "$ne", float64(1))},
		{name: "bool stays a bool", condition: types.FilterCondition{Column: "flag", Operator: "=", Value: false}, expected: mongoCondition("flag", "$eq", false)},
		{name: "null stays null", condition: types.FilterCondition{Column: "a", Operator: "=", Value: nil}, expected: mongoCondition("a", "$eq", nil)},
		{name: "plain text stays text", condition: types.FilterCondition{Column: "name", Operator: "=", Value: "varchar_val"}, expected: mongoCondition("name", "$eq", "varchar_val")},
		{
			name:      "time text becomes a time",
			condition: types.FilterCondition{Column: "ts", Operator: ">=", Value: "2022-07-01T15:30:00.000+00:00"},
			expected:  mongoCondition("ts", "$gte", timeValue),
		},
		{
			name:      "_id of 24 hex characters becomes an ObjectID",
			condition: types.FilterCondition{Column: "_id", Operator: "!=", Value: "62a1c5577146a407536dbd74"},
			expected:  mongoCondition("_id", "$ne", objectID),
		},
		{
			name:      "_id of 24 characters that are not hex stays text",
			condition: types.FilterCondition{Column: "_id", Operator: "=", Value: "zzzzzzzzzzzzzzzzzzzzzzzz"},
			expected:  mongoCondition("_id", "$eq", "zzzzzzzzzzzzzzzzzzzzzzzz"),
		},
		{
			name:      "_id of another length stays text",
			condition: types.FilterCondition{Column: "_id", Operator: "=", Value: "abc"},
			expected:  mongoCondition("_id", "$eq", "abc"),
		},
		{
			name:      "24 hex characters in another column stay text",
			condition: types.FilterCondition{Column: "ref", Operator: "=", Value: "62a1c5577146a407536dbd74"},
			expected:  mongoCondition("ref", "$eq", "62a1c5577146a407536dbd74"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			condition := buildMongoCondition(false, tc.condition)
			assertMongoCondition(t, tc.expected, condition)
		})
	}
}

// TestBuildMongoConditionLegacy tests the BSON of one condition of a legacy text filter: every value arrives as text
// and is told apart by its form.
func TestBuildMongoConditionLegacy(t *testing.T) {
	objectID, err := primitive.ObjectIDFromHex("62a1c5577146a407536dbd74")
	require.NoError(t, err)
	timeValue := time.Date(2022, 7, 1, 15, 30, 0, 0, time.UTC)

	tests := []struct {
		name      string
		condition types.FilterCondition
		expected  bson.D
	}{
		{name: "the word null", condition: types.FilterCondition{Column: "a", Operator: "=", Value: "null"}, expected: mongoCondition("a", "$eq", nil)},
		{name: "quoted text loses its quotes", condition: types.FilterCondition{Column: "name", Operator: "=", Value: `"John Doe"`}, expected: mongoCondition("name", "$eq", "John Doe")},
		{name: "plain word", condition: types.FilterCondition{Column: "status", Operator: "!=", Value: "active"}, expected: mongoCondition("status", "$ne", "active")},
		{name: "true", condition: types.FilterCondition{Column: "flag", Operator: "=", Value: "true"}, expected: mongoCondition("flag", "$eq", true)},
		{name: "FALSE", condition: types.FilterCondition{Column: "flag", Operator: "=", Value: "FALSE"}, expected: mongoCondition("flag", "$eq", false)},
		{name: "integer", condition: types.FilterCondition{Column: "age", Operator: ">", Value: "18"}, expected: mongoCondition("age", "$gt", int64(18))},
		{name: "decimal number", condition: types.FilterCondition{Column: "price", Operator: "<=", Value: "99.99"}, expected: mongoCondition("price", "$lte", float64(99.99))},
		{
			name:      "quoted time text becomes a time",
			condition: types.FilterCondition{Column: "ts", Operator: ">=", Value: `"2022-07-01T15:30:00.000+00:00"`},
			expected:  mongoCondition("ts", "$gte", timeValue),
		},
		{
			name:      "_id of 24 hex characters becomes an ObjectID",
			condition: types.FilterCondition{Column: "_id", Operator: "=", Value: "62a1c5577146a407536dbd74"},
			expected:  mongoCondition("_id", "$eq", objectID),
		},
		{
			name:      "quoted _id of 24 hex characters becomes an ObjectID",
			condition: types.FilterCondition{Column: "_id", Operator: "=", Value: `"62a1c5577146a407536dbd74"`},
			expected:  mongoCondition("_id", "$eq", objectID),
		},
		{
			name:      "_id of 24 characters that are not hex stays text",
			condition: types.FilterCondition{Column: "_id", Operator: "=", Value: "zzzzzzzzzzzzzzzzzzzzzzzz"},
			expected:  mongoCondition("_id", "$eq", "zzzzzzzzzzzzzzzzzzzzzzzz"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			condition := buildMongoCondition(true, tc.condition)
			assertMongoCondition(t, tc.expected, condition)
		})
	}
}

// assertMongoCondition compares two conditions, and a time by its instant, because a parsed time carries its own
// location.
func assertMongoCondition(t *testing.T, expected, actual bson.D) {
	t.Helper()
	require.Len(t, actual, 1)
	assert.Equal(t, expected[0].Key, actual[0].Key)
	expectedOperation := expected[0].Value.(bson.D)
	actualOperation, ok := actual[0].Value.(bson.D)
	require.True(t, ok, "the condition of %s must be an operator document", actual[0].Key)
	require.Len(t, actualOperation, 1)
	assert.Equal(t, expectedOperation[0].Key, actualOperation[0].Key)
	expectedTime, isTime := expectedOperation[0].Value.(time.Time)
	if !isTime {
		assert.Equal(t, expectedOperation[0].Value, actualOperation[0].Value)
		return
	}
	actualTime, ok := actualOperation[0].Value.(time.Time)
	require.True(t, ok, "expected a time, got %T (%v)", actualOperation[0].Value, actualOperation[0].Value)
	assert.True(t, expectedTime.Equal(actualTime), "expected %s, got %s", expectedTime, actualTime)
}

// TestBuildFilter tests the query document a stream's filter becomes: none, one condition, and two conditions joined
// by the filter's logical operator. The stream is not incremental, so there is no threshold condition beside it.
func TestBuildFilter(t *testing.T) {
	first := types.FilterCondition{Column: "name", Operator: "=", Value: "varchar_val"}
	second := types.FilterCondition{Column: "flag", Operator: "=", Value: false}
	firstBSON := mongoCondition("name", "$eq", "varchar_val")
	secondBSON := mongoCondition("flag", "$eq", false)

	tests := []struct {
		name     string
		metadata types.StreamMetadata
		expected bson.D
	}{
		{
			name:     "no filter",
			metadata: types.StreamMetadata{Normalization: new(true)},
			expected: bson.D{},
		},
		{
			name:     "one condition",
			metadata: types.StreamMetadata{Normalization: new(true), FilterConfig: &types.FilterConfig{LogicalOperator: "And", Conditions: []types.FilterCondition{first}}},
			expected: bson.D{{Key: "$and", Value: bson.A{firstBSON}}},
		},
		{
			name:     "two conditions, And",
			metadata: types.StreamMetadata{Normalization: new(true), FilterConfig: &types.FilterConfig{LogicalOperator: "And", Conditions: []types.FilterCondition{first, second}}},
			expected: bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "$and", Value: bson.A{firstBSON, secondBSON}}}}}},
		},
		{
			name:     "two conditions, Or",
			metadata: types.StreamMetadata{Normalization: new(true), FilterConfig: &types.FilterConfig{LogicalOperator: "Or", Conditions: []types.FilterCondition{first, second}}},
			expected: bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "$or", Value: bson.A{firstBSON, secondBSON}}}}}},
		},
		{
			name:     "a structured filter is ignored with normalization off",
			metadata: types.StreamMetadata{Normalization: new(false), FilterConfig: &types.FilterConfig{LogicalOperator: "And", Conditions: []types.FilterCondition{first}}},
			expected: bson.D{},
		},
		{
			name:     "legacy, one condition",
			metadata: types.StreamMetadata{Filter: `name = "varchar_val"`},
			expected: bson.D{{Key: "$and", Value: bson.A{firstBSON}}},
		},
		{
			name:     "legacy, two conditions, or",
			metadata: types.StreamMetadata{Filter: `name = "varchar_val" or flag = false`},
			expected: bson.D{{Key: "$and", Value: bson.A{bson.D{{Key: "$or", Value: bson.A{firstBSON, secondBSON}}}}}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stream := &types.ConfiguredStream{
				Stream:         &types.Stream{Name: "users", Namespace: "db"},
				StreamMetadata: tc.metadata,
			}
			mongo := &Mongo{}

			filter, err := mongo.buildFilter(stream)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, filter)
		})
	}

	t.Run("a legacy filter that cannot be read fails", func(t *testing.T) {
		stream := &types.ConfiguredStream{
			Stream:         &types.Stream{Name: "users", Namespace: "db"},
			StreamMetadata: types.StreamMetadata{Filter: `age >> 18`},
		}
		mongo := &Mongo{}

		_, err := mongo.buildFilter(stream)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to parse stream filter")
	})
}

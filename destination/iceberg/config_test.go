package iceberg

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// specProperty is one writer property of spec.json.
type specProperty struct {
	Type    string `json:"type"`
	Const   any    `json:"const"`
	Enum    []any  `json:"enum"`
	Default any    `json:"default"`
}

// specVariants reads destination/iceberg/resources/spec.json: the writer's common properties and,
// per catalog type, the properties its variant adds.
func specVariants(t *testing.T) (common map[string]specProperty, variants []map[string]specProperty) {
	t.Helper()
	raw, err := os.ReadFile("resources/spec.json")
	require.NoError(t, err)
	var spec struct {
		Properties struct {
			Writer struct {
				Properties   map[string]specProperty `json:"properties"`
				Dependencies map[string]struct {
					OneOf []struct {
						Properties map[string]specProperty `json:"properties"`
					} `json:"oneOf"`
				} `json:"dependencies"`
			} `json:"writer"`
		} `json:"properties"`
	}
	require.NoError(t, json.Unmarshal(raw, &spec))
	common = spec.Properties.Writer.Properties
	require.NotEmpty(t, common)
	for _, dep := range spec.Properties.Writer.Dependencies {
		for _, v := range dep.OneOf {
			variants = append(variants, v.Properties)
		}
	}
	require.NotEmpty(t, variants)
	return common, variants
}

// TestConfigReadsEverySpecProperty: every property spec.json offers lands in a Config field.
func TestConfigReadsEverySpecProperty(t *testing.T) {
	common, variants := specVariants(t)
	tags := map[string]bool{}
	for f := range reflect.TypeFor[Config]().Fields() {
		name, _, _ := cutTag(f.Tag.Get("json"))
		tags[name] = true
	}
	var missing []string
	check := func(props map[string]specProperty) {
		for name := range props {
			if !tags[name] && !slices.Contains(missing, name) {
				missing = append(missing, name)
			}
		}
	}
	check(common)
	for _, v := range variants {
		check(v)
	}
	sort.Strings(missing)
	assert.Empty(t, missing, "spec properties no Config field reads")
}

func cutTag(tag string) (string, string, bool) {
	for i := range len(tag) {
		if tag[i] == ',' {
			return tag[:i], tag[i+1:], true
		}
	}
	return tag, "", false
}

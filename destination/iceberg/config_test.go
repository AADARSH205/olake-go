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

func TestAccessDelegationHeader(t *testing.T) {
	const headerKey = "header.X-Iceberg-Access-Delegation"

	testCases := []struct {
		name       string
		catalog    CatalogType
		configured string
		expected   string
	}{
		{
			name:     "biglake requests vended credentials",
			catalog:  "biglake",
			expected: "vended-credentials",
		},
		{
			name:     "horizon requests vended credentials",
			catalog:  "horizon",
			expected: "vended-credentials",
		},
		{
			name:    "generic rest sends no header by default",
			catalog: RestCatalog,
		},
		{
			name:       "generic rest keeps a configured value",
			catalog:    RestCatalog,
			configured: "vended-credentials",
			expected:   "vended-credentials",
		},
		{
			name:    "polaris sends no header by default",
			catalog: "polaris",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{
				CatalogType:          tc.catalog,
				IcebergS3Path:        "gs://test-bucket",
				RestCatalogURL:       "https://catalog.example.com",
				RESTAccessDelegation: tc.configured,
				JarPath:              "olake-iceberg-java-writer.jar",
			}
			require.NoError(t, config.Validate())

			raw, err := getServerConfigJSON(config, defaultServerPort, false, "", "")
			require.NoError(t, err)

			var serverConfig map[string]any
			require.NoError(t, json.Unmarshal(raw, &serverConfig))

			header, sent := serverConfig[headerKey]
			if tc.expected == "" {
				assert.False(t, sent, "expected no %s, got %v", headerKey, header)
				return
			}
			assert.Equal(t, tc.expected, header)
		})
	}
}

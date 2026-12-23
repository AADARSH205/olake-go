package spec

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceUISchemaLayout(t *testing.T) {
	for _, source := range []string{"mongodb", "postgres", "mysql", "oracle", "mssql", "s3", "db2", "kafka"} {
		t.Run(source, func(t *testing.T) {
			raw, err := LoadUISchema(source)
			require.NoError(t, err)
			var layout struct {
				Sections []struct {
					ID     string   `json:"id"`
					Fields []string `json:"fields"`
				} `json:"ui:sections"`
				Grid []map[string]int `json:"ui:grid"`
			}
			require.NoError(t, json.Unmarshal([]byte(raw), &layout))
			require.NotEmpty(t, layout.Grid)

			// A field should appear once in each layout so switching between
			// the section and grid views cannot hide or duplicate an input.
			sections := make(map[string]string)
			for _, section := range layout.Sections {
				for _, field := range section.Fields {
					require.NotContains(t, sections, field, "field repeated in section %q", section.ID)
					sections[field] = section.ID
				}
			}
			for _, row := range layout.Grid {
				for field := range row {
					require.Contains(t, sections, field, "grid field is duplicated or missing from sections")
					delete(sections, field)
				}
			}
			require.Empty(t, sections, "section fields missing from grid")
		})
	}
}

package iceberg

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/utils"
)

// TestColumnNamesOf: raw comes from Raw, and resolve maps a source name back through SourceNames;
// a column discover never saw is named the way the stream names its other columns.
func TestColumnNamesOf(t *testing.T) {
	reformatted := columnNamesOf(destination.TableSettings{
		SourceNames: map[string]string{"user_id": "UserID", "name": "name"},
	})
	assert.False(t, reformatted.raw)
	assert.Equal(t, "user_id", reformatted.resolve("UserID"))
	assert.Equal(t, "name", reformatted.resolve("name"))
	assert.Equal(t, utils.Reformat("CreatedAt"), reformatted.resolve("CreatedAt"), "a new column is reformatted, as the others were")

	kept := columnNamesOf(destination.TableSettings{
		SourceNames: map[string]string{"UserID": "UserID", "name": "name"},
	})
	assert.Equal(t, "UserID", kept.resolve("UserID"))
	assert.Equal(t, "CreatedAt", kept.resolve("CreatedAt"), "a stream that keeps source names keeps a new column's too")

	raw := columnNamesOf(destination.TableSettings{Raw: true})
	assert.True(t, raw.raw)
}

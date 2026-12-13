package indexdb

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

// previousIndexDir is the index directory earlier releases used for a stream: an index they built
// must be the one OpenKey opens.
func previousIndexDir(baseDir string, stream types.StreamInterface) string {
	streamID := stream.ID()
	baseDir = filepath.Join(baseDir, stream.GetDestinationDatabase(nil))
	sum := sha256.Sum256([]byte(streamID))
	safe := unsafeDirChars.ReplaceAllString(streamID, "_")
	if len(safe) > 80 {
		safe = safe[:80]
	}
	return filepath.Join(baseDir, fmt.Sprintf("%s-%s", safe, hex.EncodeToString(sum[:6])))
}

// OpenKey and DropKey find, by database and stream key, the directory the previous release used
// for the stream, so an index it built is reused.
func TestOpenKeyFindsThePreviousDirectory(t *testing.T) {
	cases := map[string]*types.ConfiguredStream{
		"source namespace": {Stream: &types.Stream{Name: "orders", Namespace: "public"}},
		"own database":     {Stream: &types.Stream{Name: "orders", Namespace: "public", DestinationDatabase: "Sales DB"}},
		"long, unsafe key": {Stream: &types.Stream{Name: "a/very:long name with spaces and/slashes that goes past eighty bytes of text", Namespace: "x"}},
	}
	for name, stream := range cases {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			t.Setenv(constants.IndexDBDir, base)

			index, err := openIndex(previousIndexDir(base, stream), DefaultOptions())
			require.NoError(t, err)
			batch := types.NewStreamIndexThread(index)
			batch.Put("k", types.RowLocation{FilePath: "s3://b/f.parquet", Position: 3})
			snapshot := int64(11)
			require.NoError(t, index.Commit(batch, &snapshot))
			require.NoError(t, index.Close())

			database := stream.GetDestinationDatabase(nil)
			assert.Equal(t, previousIndexDir(base, stream), keyDir(base, database, stream.ID()))
			byKey, err := OpenKey(database, stream.ID())
			require.NoError(t, err)
			got, err := byKey.LastCommittedSnapshot()
			require.NoError(t, err)
			assert.Equal(t, snapshot, got)
			loc, ok, err := byKey.Lookup("k")
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, int64(3), loc.Position)
			require.NoError(t, byKey.Close())

			require.NoError(t, DropKey(database, stream.ID()))
			_, err = os.Stat(previousIndexDir(base, stream))
			assert.True(t, os.IsNotExist(err))
			require.NoError(t, DropKey(database, stream.ID()), "dropping a missing index is no error")
			entries, err := os.ReadDir(filepath.Join(base, database))
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

// OLAKE_INDEX_DB_CACHE_SIZE is in MB, as helm and docker set it; an unset, bad or non-positive
// value is the default.
func TestDefaultOptionsCacheSizeInMB(t *testing.T) {
	for value, wantMB := range map[string]int64{
		"256": 256, "1": 1, "": constants.DefaultCacheSizeMB, "x": constants.DefaultCacheSizeMB,
		"0": constants.DefaultCacheSizeMB, "-5": constants.DefaultCacheSizeMB,
	} {
		t.Setenv(constants.IndexDBCacheSizePerStream, value)
		if got := DefaultOptions().CacheSize; got != wantMB<<20 {
			t.Errorf("%q: cache size %d bytes, want %d MB", value, got, wantMB)
		}
	}
}

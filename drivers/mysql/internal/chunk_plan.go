package driver

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
)

// chunkColumnsKey saves, next to a stream's chunks, the columns their boundaries were cut on, in order. Chunks
// saved before this key existed were cut on chunkKey.
const chunkColumnsKey = "chunk_columns"

// chunkPlan is what a stream's chunks are cut and read on.
type chunkPlan struct {
	// Columns are the key columns in boundary order; empty means the table is split by row offsets.
	Columns []string
	// Index returns rows in the order of Columns and is forced on every chunk query; empty when no index does.
	Index string
}

// chunkKey returns the columns a stream is split on: its chunk column, else its primary key columns in name order.
func chunkKey(stream types.StreamInterface) []string {
	if chunkColumn := stream.Self().StreamMetadata.ChunkColumn; chunkColumn != "" {
		return []string{chunkColumn}
	}
	columns := stream.GetStream().SourceDefinedPrimaryKey.Array()
	sort.Strings(columns)
	return columns
}

// planChunks puts columns in the order of the index that leads with them, PRIMARY before any other: an index returns
// rows in its own column order only, so any other order makes MySQL sort the table for every boundary.
func (m *MySQL) planChunks(ctx context.Context, stream types.StreamInterface, columns []string) (chunkPlan, error) {
	if len(columns) == 0 {
		return chunkPlan{}, nil
	}
	rows, err := m.client.QueryContext(ctx, jdbc.MySQLIndexColumnsQuery(), stream.Namespace(), stream.Name())
	if err != nil {
		return chunkPlan{}, fmt.Errorf("failed to read the indexes of stream %s: %w", stream.ID(), err)
	}
	defer rows.Close()
	var index chunkPlan
	var direction string
	for rows.Next() {
		var name, column, order string
		if err := rows.Scan(&name, &column, &order); err != nil {
			return chunkPlan{}, fmt.Errorf("failed to scan an index of stream %s: %w", stream.ID(), err)
		}
		if name != index.Index {
			index, direction = chunkPlan{Index: name}, order
		}
		if order != direction {
			column = "" // an index that mixes ASC and DESC returns rows in neither order
		}
		index.Columns = append(index.Columns, column)
		if sameColumns(index.Columns, columns) {
			return index, nil
		}
	}
	if err := rows.Err(); err != nil {
		return chunkPlan{}, fmt.Errorf("failed to read the indexes of stream %s: %w", stream.ID(), err)
	}
	logger.Warnf("stream %s: no index returns rows in the order of %v, so MySQL may scan or sort the table for every chunk", stream.ID(), columns)
	return chunkPlan{Columns: columns}, nil
}

// saveChunkPlan keeps the plan for this sync's chunk reads and, when the chunks are saved in the state (every mode
// but full refresh), saves its columns with them. The index is not saved: it can be gone by the next sync.
func (m *MySQL) saveChunkPlan(stream types.StreamInterface, plan chunkPlan) {
	m.chunkPlans.Store(stream.ID(), plan)
	if m.state != nil && stream.Self().GetSyncMode() != types.FULLREFRESH {
		m.state.SetCursor(stream.Self(), chunkColumnsKey, append([]string{}, plan.Columns...))
	}
}

// chunkPlanForRead returns the plan of this sync's split, else one for the columns the saved chunks were cut on.
func (m *MySQL) chunkPlanForRead(ctx context.Context, stream types.StreamInterface) (chunkPlan, error) {
	if plan, ok := m.chunkPlans.Load(stream.ID()); ok {
		return plan.(chunkPlan), nil
	}
	columns := chunkKey(stream)
	if m.state != nil {
		if saved, ok := stringList(m.state.GetCursor(stream.Self(), chunkColumnsKey)); ok {
			columns = saved
		}
	}
	plan, err := m.planChunks(ctx, stream, columns)
	if err != nil {
		return chunkPlan{}, err
	}
	if !slices.Equal(plan.Columns, columns) {
		plan = chunkPlan{Columns: columns} // the chunks were cut in another order than the index returns
	}
	m.chunkPlans.Store(stream.ID(), plan)
	return plan, nil
}

// sameColumns reports whether both lists hold the same columns, in any order.
func sameColumns(a, b []string) bool {
	sortedA, sortedB := slices.Clone(a), slices.Clone(b)
	sort.Strings(sortedA)
	sort.Strings(sortedB)
	return slices.Equal(sortedA, sortedB)
}

// stringList reads a column list saved in the state: []string in this sync, []any after a reload.
func stringList(value any) ([]string, bool) {
	switch list := value.(type) {
	case []string:
		return list, true
	case []any:
		columns := make([]string, 0, len(list))
		for _, item := range list {
			column, ok := item.(string)
			if !ok {
				return nil, false
			}
			columns = append(columns, column)
		}
		return columns, true
	}
	return nil, false
}

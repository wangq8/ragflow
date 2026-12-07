//go:build integration

package opensearch

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"ragflow/internal/common"
	"ragflow/internal/engine/types"
)

func TestOpenSearchGroupChunks(t *testing.T) {
	requireOSTestCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	eng, err := NewEngine(ctx, getOSTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	index := "ragflow_os_it_group_" + common.GenerateUUID()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := eng.DropChunkStore(ctx, index, osTestKBID); err != nil {
			t.Error(err)
		}
	})

	rows := []map[string]any{
		{"id": "a", "doc_id": "doc", "topic_kwd": "topic", "source_doc_ids": []string{"doc-z", "", "doc-a\n%"}, "content_with_weight": strings.Repeat("x", 8192)},
		{"id": "b", "doc_id": "doc", "topic_kwd": "topic", "source_doc_ids": []string{"doc-z", "", "doc-a\n%"}, "content_with_weight": "body"},
		{"id": "c", "doc_id": "doc", "topic_kwd": "empty", "source_doc_ids": []string{"doc-removed"}, "content_with_weight": ""},
		{"id": "d", "doc_id": "doc"},
	}
	if _, err := eng.InsertChunks(ctx, rows, index, osTestKBID, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.InsertChunks(ctx, []map[string]any{
		{"id": "other", "doc_id": "doc", "topic_kwd": "topic", "source_doc_ids": []string{"doc-other-dataset"}, "content_with_weight": "body"},
	}, index, "other-dataset", ""); err != nil {
		t.Fatal(err)
	}

	var groups []types.ChunkGroup
	err = eng.GroupChunks(ctx, types.ChunkGroupRequest{
		IndexName:              index,
		DatasetID:              osTestKBID,
		Fields:                 []string{"topic_kwd", "source_doc_ids"},
		ScalarFields:           []string{"topic_kwd"},
		RequireNonEmptyContent: true,
	}, func(group types.ChunkGroup) error {
		groups = append(groups, group)
		return nil
	})
	want := []types.ChunkGroup{{Fields: map[string]any{"topic_kwd": "topic", "source_doc_ids": []any{"doc-z", "", "doc-a\n%"}}, Count: 2}}
	if err != nil || !reflect.DeepEqual(groups, want) {
		t.Fatalf("groups=%+v err=%v", groups, err)
	}

	counts := make(map[any]int64)
	err = eng.GroupChunks(ctx, types.ChunkGroupRequest{
		IndexName:     index,
		DatasetID:     osTestKBID,
		Fields:        []string{"source_doc_ids"},
		GroupByMember: true,
	}, func(group types.ChunkGroup) error {
		counts[group.Fields["source_doc_ids"]] = group.Count
		return nil
	})
	if err != nil || !reflect.DeepEqual(counts, map[any]int64{"doc-z": 2, "": 2, "doc-a\n%": 2, "doc-removed": 1, nil: 1}) {
		t.Fatalf("member counts=%v err=%v", counts, err)
	}
}

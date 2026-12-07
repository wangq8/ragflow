package opensearch

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"ragflow/internal/engine/internal/esoscommon"
	"ragflow/internal/engine/types"
)

func TestGroupChunksPaginatesBuckets(t *testing.T) {
	calls := 0
	e := newSearchErrorEngine(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Path != "/ragflow_t/_search" || r.URL.Query().Get("allow_partial_search_results") != "false" {
			t.Fatalf("unexpected request URL %s", r.URL)
		}
		var body struct {
			Size  *int            `json:"size"`
			Query json.RawMessage `json:"query"`
			Aggs  map[string]struct {
				Composite struct {
					Size    int `json:"size"`
					Sources []map[string]map[string]struct {
						Field         string `json:"field"`
						MissingBucket bool   `json:"missing_bucket"`
					} `json:"sources"`
					After map[string]any `json:"after"`
				} `json:"composite"`
			} `json:"aggs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.Size == nil || *body.Size != 0 {
			t.Fatal("grouping must request zero hits")
		}
		for _, clause := range []string{`"kb_id":["dataset"]`, `"doc_id":["doc"]`, `"exists":{"field":"compile_kwd"}`} {
			if !strings.Contains(string(body.Query), clause) {
				t.Errorf("query %s is missing %s", body.Query, clause)
			}
		}
		composite := body.Aggs[esoscommon.ChunkGroupAggregation].Composite
		if composite.Size != esoscommon.ChunkGroupPageSize || len(composite.Sources) != 1 {
			t.Fatalf("unexpected composite %+v", composite)
		}
		terms := composite.Sources[0]["compile_kwd"]["terms"]
		if terms.Field != "compile_kwd" || !terms.MissingBucket {
			t.Fatalf("unexpected terms source %+v", terms)
		}

		switch calls {
		case 1:
			if len(composite.After) != 0 {
				t.Fatalf("unexpected initial cursor %v", composite.After)
			}
			buckets := make([]map[string]any, esoscommon.ChunkGroupPageSize)
			for i := range buckets {
				buckets[i] = map[string]any{"key": map[string]any{"compile_kwd": fmt.Sprintf("type%03d", i)}, "doc_count": 2}
			}
			data, err := json.Marshal(buckets)
			if err != nil {
				t.Fatal(err)
			}
			return searchErrorResponse(200, `{"aggregations":{"chunk_groups":{"after_key":{"compile_kwd":"cursor"},"buckets":`+string(data)+`}}}`), nil
		case 2:
			if !reflect.DeepEqual(composite.After, map[string]any{"compile_kwd": "cursor"}) {
				t.Fatalf("unexpected next cursor %v", composite.After)
			}
			return searchErrorResponse(200, `{"aggregations":{"chunk_groups":{"buckets":[{"key":{"compile_kwd":null},"doc_count":3}]}}}`), nil
		default:
			t.Fatal("unexpected extra page")
			return nil, nil
		}
	})
	var groups int
	var count int64
	err := e.GroupChunks(t.Context(), types.ChunkGroupRequest{
		IndexName:       "ragflow_t",
		DatasetID:       "dataset",
		Filter:          map[string]any{"doc_id": []string{"doc"}},
		Fields:          []string{"compile_kwd"},
		ScalarFields:    []string{"compile_kwd"},
		RequireAnyField: []string{"compile_kwd"},
	}, func(group types.ChunkGroup) error {
		if groups < esoscommon.ChunkGroupPageSize && group.Fields["compile_kwd"] != fmt.Sprintf("type%03d", groups) {
			t.Errorf("unexpected bucket %v", group)
		}
		if groups == esoscommon.ChunkGroupPageSize && group.Fields["compile_kwd"] != nil {
			t.Errorf("unexpected missing-field bucket %v", group)
		}
		groups++
		count += group.Count
		return nil
	})
	if err != nil || calls != 2 || groups != esoscommon.ChunkGroupPageSize+1 || count != 2*esoscommon.ChunkGroupPageSize+3 {
		t.Fatalf("groups=%d count=%d calls=%d err=%v", groups, count, calls, err)
	}
}

func TestGroupChunksByListMember(t *testing.T) {
	e := newSearchErrorEngine(t, func(r *http.Request) (*http.Response, error) {
		return searchErrorResponse(200, `{"aggregations":{"chunk_groups":{"buckets":[{"key":{"source_doc_ids":"doc"},"doc_count":5}]}}}`), nil
	})
	var groups []types.ChunkGroup
	err := e.GroupChunks(t.Context(), types.ChunkGroupRequest{
		IndexName:     "ragflow_t",
		DatasetID:     "dataset",
		Fields:        []string{"source_doc_ids"},
		GroupByMember: true,
	}, func(group types.ChunkGroup) error {
		groups = append(groups, group)
		return nil
	})
	want := []types.ChunkGroup{{Fields: map[string]any{"source_doc_ids": "doc"}, Count: 5}}
	if err != nil || !reflect.DeepEqual(groups, want) {
		t.Fatalf("groups=%v err=%v", groups, err)
	}
}

func TestGroupChunksDecodesWholeSourceLists(t *testing.T) {
	e := newSearchErrorEngine(t, func(r *http.Request) (*http.Response, error) {
		return searchErrorResponse(200, `{"aggregations":{"chunk_groups":{"buckets":[
			{"key":{"ragflow_group_has_content":"1","source_doc_ids":"lsb\nsa%0A%25\n"},"doc_count":3}
		]}}}`), nil
	})
	var groups []types.ChunkGroup
	err := e.GroupChunks(t.Context(), types.ChunkGroupRequest{
		IndexName:              "ragflow_t",
		DatasetID:              "dataset",
		Fields:                 []string{"source_doc_ids"},
		RequireNonEmptyContent: true,
	}, func(group types.ChunkGroup) error {
		groups = append(groups, group)
		return nil
	})
	want := []types.ChunkGroup{{Fields: map[string]any{"source_doc_ids": []any{"b", "a\n%"}}, Count: 3}}
	if err != nil || !reflect.DeepEqual(groups, want) {
		t.Fatalf("groups=%v err=%v", groups, err)
	}
}

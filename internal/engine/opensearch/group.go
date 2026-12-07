package opensearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"ragflow/internal/engine/internal/esoscommon"
	"ragflow/internal/engine/types"
)

const chunkGroupHasContent = "ragflow_group_has_content"

const chunkGroupContentScript = `
def content = params['_source']['content_with_weight'];
return content instanceof String && !content.isEmpty() ? '1' : null;
`

const chunkGroupValueScript = esoscommon.ChunkGroupValueFunction + `
return groupValue(params['_source'][params.field], params.separator);
`

func (e *Engine) GroupChunks(ctx context.Context, req types.ChunkGroupRequest, visit types.ChunkGroupVisitor) error {
	sources := make([]map[string]any, 0, len(req.Fields)+1)
	if req.RequireNonEmptyContent {
		// A missing value in this source excludes the row from all buckets.
		sources = append(sources, map[string]any{chunkGroupHasContent: map[string]any{
			"terms": map[string]any{"script": map[string]any{"source": chunkGroupContentScript}},
		}})
	}

	var scriptedFields []string
	for _, field := range req.Fields {
		terms := map[string]any{"missing_bucket": true}
		if req.GroupByMember || slices.Contains(req.ScalarFields, field) {
			terms["field"] = field
		} else {
			scriptedFields = append(scriptedFields, field)
			terms["script"] = map[string]any{
				"source": chunkGroupValueScript,
				"params": map[string]string{"field": field, "separator": "\n"},
			}
		}
		sources = append(sources, map[string]any{field: map[string]any{"terms": terms}})
	}

	filter := req.Filter
	if len(req.RequireAnyField) > 0 {
		filter = map[string]any{"and": []map[string]any{filter, types.AnyChunkFieldExists(req.RequireAnyField)}}
	}
	composite := map[string]any{"size": esoscommon.ChunkGroupPageSize, "sources": sources}
	body := map[string]any{
		"size":             0,
		"track_total_hits": false,
		"query":            buildBoolQueryFromCondition(filter, []string{req.DatasetID}, false, false),
		"aggs":             map[string]any{esoscommon.ChunkGroupAggregation: map[string]any{"composite": composite}},
	}
	return esoscommon.VisitChunkGroupPages("opensearch", composite, func() (*esoscommon.ChunkGroupPage, error) {
		return e.searchChunkGroups(ctx, req.IndexName, body, composite["after"] == nil)
	}, func(group types.ChunkGroup) error {
		if req.RequireNonEmptyContent {
			delete(group.Fields, chunkGroupHasContent)
		}
		esoscommon.DecodeChunkGroupFields(group.Fields, scriptedFields)
		return visit(group)
	})
}

func (e *Engine) searchChunkGroups(ctx context.Context, indexName string, body map[string]any, firstPage bool) (*esoscommon.ChunkGroupPage, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode opensearch chunk grouping: %w", err)
	}
	var response struct {
		TimedOut     bool                                  `json:"timed_out"`
		Aggregations map[string]*esoscommon.ChunkGroupPage `json:"aggregations"`
	}
	params := map[string]string{"allow_partial_search_results": "false"}
	if err := e.doSearchInto(ctx, []string{indexName}, bytes.NewReader(payload), params, &response); err != nil {
		var missing *indexNotFoundError
		if firstPage && errors.As(err, &missing) {
			return nil, nil
		}
		return nil, fmt.Errorf("search opensearch chunk groups: %w", err)
	}
	if response.TimedOut {
		return nil, fmt.Errorf("opensearch chunk grouping timed out")
	}
	page := response.Aggregations[esoscommon.ChunkGroupAggregation]
	if page == nil {
		return nil, fmt.Errorf("opensearch response is missing chunk groups")
	}
	return page, nil
}

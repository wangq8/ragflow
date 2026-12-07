package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"

	"ragflow/internal/engine/internal/esoscommon"
	"ragflow/internal/engine/types"
)

const chunkGroupValueScript = esoscommon.ChunkGroupValueFunction + `
String key = groupValue(params['_source'][params.field], params.separator);
if (key != null) {
    emit(key);
}
`

const chunkGroupHasContent = "ragflow_group_has_content"

func (e *Engine) GroupChunks(ctx context.Context, req types.ChunkGroupRequest, visit types.ChunkGroupVisitor) error {
	filter := req.Filter
	if len(req.RequireAnyField) > 0 {
		filter = map[string]any{"and": []map[string]any{filter, types.AnyChunkFieldExists(req.RequireAnyField)}}
	}
	body, composite, scriptedFields := chunkGroupQuery(req, filter)
	return esoscommon.VisitChunkGroupPages("elasticsearch", composite, func() (*esoscommon.ChunkGroupPage, error) {
		return e.searchChunkGroups(ctx, req.IndexName, body)
	}, func(group types.ChunkGroup) error {
		esoscommon.DecodeChunkGroupFields(group.Fields, scriptedFields)
		return visit(group)
	})
}

func chunkGroupQuery(req types.ChunkGroupRequest, filter map[string]any) (body, composite map[string]any, scriptedFields []string) {
	sources := make([]map[string]any, 0, len(req.Fields))
	runtimeFields := make(map[string]any)
	for i, field := range req.Fields {
		groupField := field
		if !req.GroupByMember && !slices.Contains(req.ScalarFields, field) {
			groupField = fmt.Sprintf("ragflow_group_value_%d", i)
			scriptedFields = append(scriptedFields, field)
			runtimeFields[groupField] = map[string]any{
				"type": "keyword",
				"script": map[string]any{
					"source": chunkGroupValueScript,
					"params": map[string]string{"field": field, "separator": "\n"},
				},
			}
		}
		sources = append(sources, map[string]any{field: map[string]any{
			"terms": map[string]any{"field": groupField, "missing_bucket": true},
		}})
	}
	composite = map[string]any{"size": esoscommon.ChunkGroupPageSize, "sources": sources}
	query := buildBoolQueryFromCondition(filter, []string{req.DatasetID}, false, false)
	if req.RequireNonEmptyContent {
		// An indexed-field exists check also matches empty strings.
		runtimeFields[chunkGroupHasContent] = map[string]any{
			"type":   "boolean",
			"script": "def value = params['_source']['content_with_weight']; emit(value instanceof String && !value.isEmpty());",
		}
		query = map[string]any{"bool": map[string]any{"filter": []any{
			query,
			map[string]any{"term": map[string]bool{chunkGroupHasContent: true}},
		}}}
	}
	body = map[string]any{
		"size":             0,
		"track_total_hits": false,
		"query":            query,
		"aggs":             map[string]any{esoscommon.ChunkGroupAggregation: map[string]any{"composite": composite}},
	}
	if len(runtimeFields) > 0 {
		body["runtime_mappings"] = runtimeFields
	}
	return body, composite, scriptedFields
}

func (e *Engine) searchChunkGroups(ctx context.Context, indexName string, body map[string]any) (*esoscommon.ChunkGroupPage, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode elasticsearch chunk grouping: %w", err)
	}
	res, err := e.client.Search(
		e.client.Search.WithContext(ctx),
		e.client.Search.WithIndex(indexName),
		e.client.Search.WithBody(bytes.NewReader(payload)),
		e.client.Search.WithAllowPartialSearchResults(false),
	)
	if err != nil {
		return nil, fmt.Errorf("search elasticsearch chunk groups: %w", err)
	}
	defer res.Body.Close()

	var response struct {
		TimedOut     bool                                  `json:"timed_out"`
		Aggregations map[string]*esoscommon.ChunkGroupPage `json:"aggregations"`
		Error        struct {
			Type      string `json:"type"`
			Reason    string `json:"reason"`
			RootCause []struct {
				Reason   string `json:"reason"`
				CausedBy struct {
					Reason string `json:"reason"`
				} `json:"caused_by"`
			} `json:"root_cause"`
		} `json:"error"`
	}
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return nil, fmt.Errorf("decode elasticsearch chunk groups (%s): %w", res.Status(), err)
	}
	if res.StatusCode == http.StatusNotFound && response.Error.Type == "index_not_found_exception" {
		return nil, nil
	}
	if res.IsError() {
		if len(response.Error.RootCause) > 0 {
			cause := response.Error.RootCause[0]
			if cause.CausedBy.Reason != "" {
				cause.Reason = cause.CausedBy.Reason
			}
			return nil, fmt.Errorf("search elasticsearch chunk groups (%s): %s: %s", res.Status(), response.Error.Reason, cause.Reason)
		}
		return nil, fmt.Errorf("search elasticsearch chunk groups (%s): %s", res.Status(), response.Error.Reason)
	}
	if response.TimedOut {
		return nil, fmt.Errorf("elasticsearch chunk grouping timed out")
	}
	page := response.Aggregations[esoscommon.ChunkGroupAggregation]
	if page == nil {
		return nil, fmt.Errorf("elasticsearch response is missing chunk groups")
	}
	return page, nil
}

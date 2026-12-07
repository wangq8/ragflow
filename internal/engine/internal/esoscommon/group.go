package esoscommon

import (
	"fmt"
	"reflect"
	"strings"

	"ragflow/internal/engine/types"
)

const ChunkGroupAggregation = "chunk_groups"
const ChunkGroupPageSize = 500

type ChunkGroupPage struct {
	AfterKey map[string]any `json:"after_key"`
	Buckets  []struct {
		Key   map[string]any `json:"key"`
		Count int64          `json:"doc_count"`
	} `json:"buckets"`
}

// VisitChunkGroupPages advances the composite aggregation cursor between fetches.
func VisitChunkGroupPages(engineName string, composite map[string]any, fetch func() (*ChunkGroupPage, error), visit types.ChunkGroupVisitor) error {
	for {
		page, err := fetch()
		if err != nil {
			return err
		}
		if page == nil || len(page.Buckets) == 0 {
			return nil
		}
		for _, bucket := range page.Buckets {
			if err := visit(types.ChunkGroup{Fields: bucket.Key, Count: bucket.Count}); err != nil {
				return err
			}
		}
		if len(page.Buckets) < ChunkGroupPageSize || len(page.AfterKey) == 0 {
			return nil
		}
		if reflect.DeepEqual(composite["after"], page.AfterKey) {
			return fmt.Errorf("%s chunk grouping did not advance the bucket cursor", engineName)
		}
		composite["after"] = page.AfterKey
	}
}

// Keyword buckets expand lists into separate values. When the caller needs
// source order, encode a list as one key with escaped line separators.
const ChunkGroupValueFunction = `
String groupValue(def value, String separator) {
    if (value instanceof String) {
        return 's' + value;
    }
    if (value instanceof List) {
        StringBuilder key = new StringBuilder('l');
        for (def item : value) {
            if (item instanceof String) {
                key.append('s').append(item.replace('%', '%25').replace(separator, '%0A'));
            }
            key.append(separator);
        }
        return key.toString();
    }
    return null;
}
`

func DecodeChunkGroupFields(fields map[string]any, scriptedFields []string) {
	for _, field := range scriptedFields {
		if key, ok := fields[field]; ok {
			fields[field] = decodeChunkGroupValue(key)
		}
	}
}

var chunkGroupUnescape = strings.NewReplacer("%0A", "\n", "%25", "%")

func decodeChunkGroupValue(key any) any {
	value, ok := key.(string)
	if !ok || value == "" {
		return nil
	}
	if value[0] == 's' {
		return value[1:]
	}
	items := make([]any, 0)
	if len(value) == 1 {
		return items
	}
	for item := range strings.SplitSeq(strings.TrimSuffix(value[1:], "\n"), "\n") {
		if text, ok := strings.CutPrefix(item, "s"); ok {
			items = append(items, chunkGroupUnescape.Replace(text))
		} else {
			items = append(items, nil)
		}
	}
	return items
}

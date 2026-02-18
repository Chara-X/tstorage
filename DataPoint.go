package tstorage

import (
	"github.com/nakabonne/tstorage"
)

var _ tstorage.DataPoint

// [tstorage.DataPoint]
type DataPoint struct {
	Timestamp int64   `json:"timestamp"`
	Value     float64 `json:"value"`
}

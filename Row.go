package tstorage

import "github.com/nakabonne/tstorage"

var _ tstorage.Row

// [tstorage.Row]
type Row struct {
	Metric string
	Labels []Label
	DataPoint
}

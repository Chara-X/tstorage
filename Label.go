package tstorage

import "github.com/nakabonne/tstorage"

var _ tstorage.Label

// [tstorage.Label]
type Label struct {
	Name  string
	Value string
}

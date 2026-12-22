package datafile

// ColumnStats tracks statistics for a single column during writing
type ColumnStats struct {
	ValueCount int64
	NullCount  int64
	NanCount   int64
	MinValue   interface{}
	MaxValue   interface{}
	ColumnSize int64
}

// newColumnStats creates a new ColumnStats instance
func newColumnStats() *ColumnStats {
	return &ColumnStats{
		ValueCount: 0,
		NullCount:  0,
		NanCount:   0,
		MinValue:   nil,
		MaxValue:   nil,
		ColumnSize: 0,
	}
}

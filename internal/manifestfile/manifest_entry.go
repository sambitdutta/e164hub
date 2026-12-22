package manifestfile

type ManifestEntry struct {
	Status             int32    `avro:"status"`
	SnapshotID         *int64   `avro:"snapshot_id"`
	SequenceNumber     *int64   `avro:"sequence_number"`
	FileSequenceNumber *int64   `avro:"file_sequence_number"`
	DataFile           DataFile `avro:"data_file"`
}

// DataFile represents a data file in a manifest
type DataFile struct {
	Content         int32            `avro:"content"` // Changed from ContentType to int32
	FilePath        string           `avro:"file_path"`
	FileFormat      string           `avro:"file_format"`
	Partition       map[string]int32 `avro:"partition"` // Changed from map to struct
	RecordCount     int64            `avro:"record_count"`
	FileSizeInBytes int64            `avro:"file_size_in_bytes"`
	ColumnSizes     map[int32]int64  `avro:"column_sizes"`      // Changed key to int32
	ValueCounts     map[int32]int64  `avro:"value_counts"`      // Changed key to int32
	NullValueCounts map[int32]int64  `avro:"null_value_counts"` // Changed key to int32
	NanValueCounts  map[int32]int64  `avro:"nan_value_counts"`  // Changed key to int32
	LowerBounds     map[int32][]byte `avro:"lower_bounds"`      // Changed key to int32
	UpperBounds     map[int32][]byte `avro:"upper_bounds"`      // Changed key to int32
	KeyMetadata     []byte           `avro:"key_metadata"`
	SplitOffsets    []int64          `avro:"split_offsets"`
	EqualityIds     []int32          `avro:"equality_ids"`
	SortOrderID     *int32           `avro:"sort_order_id"`
}

const (
	ContentTypeData            int32 = 0 // Data files
	ContentTypePositionDeletes int32 = 1 // Position delete files
	ContentTypeEqualityDeletes int32 = 2 // Equality delete files
)

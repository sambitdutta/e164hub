package manifestlist

// ContentType represents the type of content in a manifest file
type ContentType int

const (
	ContentTypeData    ContentType = 0
	ContentTypeDeletes ContentType = 1
)

func (c ContentType) String() string {
	switch c {
	case ContentTypeData:
		return "DATA"
	case ContentTypeDeletes:
		return "DELETES"
	default:
		return "DATA"
	}
}

// FieldSummary contains summary statistics for a partition field
type FieldSummary struct {
	ContainsNull *bool  `avro:"contains_null"`
	ContainsNaN  *bool  `avro:"contains_nan"`
	LowerBound   []byte `avro:"lower_bound"`
	UpperBound   []byte `avro:"upper_bound"`
}

// ManifestFile represents a single manifest file entry in the manifest list
type ManifestFile struct {
	ManifestPath           string         `avro:"manifest_path"`
	ManifestLength         int64          `avro:"manifest_length"`
	PartitionSpecID        int32          `avro:"partition_spec_id"`
	Content                ContentType    `avro:"content"`
	SequenceNumber         int64          `avro:"sequence_number"`
	MinSequenceNumber      int64          `avro:"min_sequence_number"`
	AddedSnapshotID        int64          `avro:"added_snapshot_id"`
	AddedDataFilesCount    *int32         `avro:"added_data_files_count"`
	ExistingDataFilesCount *int32         `avro:"existing_data_files_count"`
	DeletedDataFilesCount  *int32         `avro:"deleted_data_files_count"`
	AddedRowsCount         *int64         `avro:"added_rows_count"`
	AddedFilesSize         *int64         `avro:"added_files_size"`
	ExistingRowsCount      *int64         `avro:"existing_rows_count"`
	DeletedRowsCount       *int64         `avro:"deleted_rows_count"`
	Partitions             []FieldSummary `avro:"partitions"`
	KeyMetadata            []byte         `avro:"key_metadata"`
}

// ManifestListStats contains statistics about the manifest list
type ManifestListStats struct {
	TotalDataFiles int64
	TotalRecords   int64
	TotalFilesSize int64
	AddedDataFiles int64
	AddedRecords   int64
	AddedFilesSize int64
}

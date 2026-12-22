package snapshotspec

// type SnapshotContext struct {
// 	SnapshotID     int64
// 	SequenceNumber int64
// 	CreatedAt      time.Time
// }

// Snapshot represents a table snapshot
type Snapshot struct {
	SnapshotID       int64           `json:"snapshot-id"`
	ParentSnapshotID *int64          `json:"parent-snapshot-id,omitempty"`
	SequenceNumber   int64           `json:"sequence-number"`
	TimestampMS      int64           `json:"timestamp-ms"`
	ManifestList     string          `json:"manifest-list"`
	Summary          SnapshotSummary `json:"summary"`
	SchemaID         *int32          `json:"schema-id,omitempty"`
}

// SnapshotSummary contains snapshot statistics
type SnapshotSummary struct {
	Operation        string `json:"operation"`
	AddedDataFiles   string `json:"added-data-files,omitempty"`
	DeletedDataFiles string `json:"deleted-data-files,omitempty"`
	AddedRecords     string `json:"added-records,omitempty"`
	DeletedRecords   string `json:"deleted-records,omitempty"`
	AddedFilesSize   string `json:"added-files-size,omitempty"`
	DeletedFilesSize string `json:"deleted-files-size,omitempty"`
	TotalDataFiles   string `json:"total-data-files,omitempty"`
	TotalDeleteFiles string `json:"total-delete-files,omitempty"`
	TotalRecords     string `json:"total-records,omitempty"`
	TotalFilesSize   string `json:"total-files-size,omitempty"`
}

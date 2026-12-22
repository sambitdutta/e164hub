package snapshotspec

import (
	"strconv"
)

// SnapshotSummaryBuilder helps build snapshot summaries
type SnapshotSummaryBuilder struct {
	summary SnapshotSummary
}

// NewSnapshotSummaryBuilder creates a new builder
func NewSnapshotSummaryBuilder(operation string) *SnapshotSummaryBuilder {
	return &SnapshotSummaryBuilder{
		summary: SnapshotSummary{
			Operation: operation,
		},
	}
}

// WithAddedDataFiles sets the number of added data files
func (b *SnapshotSummaryBuilder) WithAddedDataFiles(count int64) *SnapshotSummaryBuilder {
	b.summary.AddedDataFiles = strconv.FormatInt(count, 10)
	return b
}

// WithDeletedDataFiles sets the number of deleted data files
func (b *SnapshotSummaryBuilder) WithDeletedDataFiles(count int64) *SnapshotSummaryBuilder {
	b.summary.DeletedDataFiles = strconv.FormatInt(count, 10)
	return b
}

// WithAddedRecords sets the number of added records
func (b *SnapshotSummaryBuilder) WithAddedRecords(count int64) *SnapshotSummaryBuilder {
	b.summary.AddedRecords = strconv.FormatInt(count, 10)
	return b
}

// WithDeletedRecords sets the number of deleted records
func (b *SnapshotSummaryBuilder) WithDeletedRecords(count int64) *SnapshotSummaryBuilder {
	b.summary.DeletedRecords = strconv.FormatInt(count, 10)
	return b
}

// WithAddedFilesSize sets the size of added files in bytes
func (b *SnapshotSummaryBuilder) WithAddedFilesSize(size int64) *SnapshotSummaryBuilder {
	b.summary.AddedFilesSize = strconv.FormatInt(size, 10)
	return b
}

// WithDeletedFilesSize sets the size of deleted files in bytes
func (b *SnapshotSummaryBuilder) WithDeletedFilesSize(size int64) *SnapshotSummaryBuilder {
	b.summary.DeletedFilesSize = strconv.FormatInt(size, 10)
	return b
}

// WithTotalDataFiles sets the total number of data files
func (b *SnapshotSummaryBuilder) WithTotalDataFiles(count int64) *SnapshotSummaryBuilder {
	b.summary.TotalDataFiles = strconv.FormatInt(count, 10)
	return b
}

// WithTotalRecords sets the total number of records
func (b *SnapshotSummaryBuilder) WithTotalRecords(count int64) *SnapshotSummaryBuilder {
	b.summary.TotalRecords = strconv.FormatInt(count, 10)
	return b
}

// WithTotalFilesSize sets the total size of files
func (b *SnapshotSummaryBuilder) WithTotalFilesSize(size int64) *SnapshotSummaryBuilder {
	b.summary.TotalFilesSize = strconv.FormatInt(size, 10)
	return b
}

// Build returns the snapshot summary
func (b *SnapshotSummaryBuilder) Build() SnapshotSummary {
	return b.summary
}

// Example usage helper
func CreateAppendSummary(addedFiles, addedRecords, addedSize int64) SnapshotSummary {
	return NewSnapshotSummaryBuilder(OperationAppend).
		WithAddedDataFiles(addedFiles).
		WithAddedRecords(addedRecords).
		WithAddedFilesSize(addedSize).
		Build()
}

// Constants for operations
const (
	OperationAppend    = "append"
	OperationReplace   = "replace"
	OperationOverwrite = "overwrite"
	OperationDelete    = "delete"
)

package metadata

import (
	"github.com/sambitdutta/e164hub/internal/partitionspec"
	"github.com/sambitdutta/e164hub/internal/snapshotspec"
)

// TableMetadata represents the Iceberg table metadata
type TableMetadata struct {
	FormatVersion      int                            `json:"format-version"`
	TableUUID          string                         `json:"table-uuid"`
	Location           string                         `json:"location"`
	LastSequenceNumber int64                          `json:"last-sequence-number"`
	LastUpdatedMS      int64                          `json:"last-updated-ms"`
	LastColumnID       int32                          `json:"last-column-id"`
	Schemas            []Schema                       `json:"schemas"`
	CurrentSchemaID    int32                          `json:"current-schema-id"`
	PartitionSpecs     []*partitionspec.PartitionSpec `json:"partition-specs"`
	DefaultSpecID      int32                          `json:"default-spec-id"`
	LastPartitionID    int32                          `json:"last-partition-id"`
	Properties         map[string]string              `json:"properties,omitempty"`
	CurrentSnapshotID  *int64                         `json:"current-snapshot-id"`
	Snapshots          []snapshotspec.Snapshot        `json:"snapshots,omitempty"`
	SnapshotLog        []SnapshotLogEntry             `json:"snapshot-log,omitempty"`
	MetadataLog        []MetadataLogEntry             `json:"metadata-log,omitempty"`
	SortOrders         []SortOrder                    `json:"sort-orders"`
	DefaultSortOrderID int32                          `json:"default-sort-order-id"`
}

func (tm *TableMetadata) GetCurrentSchema() *Schema {
	for _, schema := range tm.Schemas {
		if schema.SchemaID == tm.CurrentSchemaID {
			return &schema
		}
	}
	return nil
}

func (tm *TableMetadata) GetCurrentSnapshot() *snapshotspec.Snapshot {
	if tm == nil {
		return nil
	}

	for _, snapshot := range tm.Snapshots {
		if tm.CurrentSnapshotID != nil && snapshot.SnapshotID == *tm.CurrentSnapshotID {
			return &snapshot
		}
	}
	return nil
}

// Schema represents an Iceberg table schema
type Schema struct {
	SchemaID           int32   `json:"schema-id"`
	IdentifierFieldIDs []int32 `json:"identifier-field-ids,omitempty"`
	Fields             []Field `json:"fields"`
}

// Field represents a schema field
type Field struct {
	ID       int32  `json:"id"`
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Type     string `json:"type"` // Can be primitive or nested
	Doc      string `json:"doc,omitempty"`
}

// SnapshotLogEntry tracks snapshot history
type SnapshotLogEntry struct {
	TimestampMS int64 `json:"timestamp-ms"`
	SnapshotID  int64 `json:"snapshot-id"`
}

// MetadataLogEntry tracks metadata file history
type MetadataLogEntry struct {
	TimestampMS  int64  `json:"timestamp-ms"`
	MetadataFile string `json:"metadata-file"`
}

// SortOrder represents a sort order specification
type SortOrder struct {
	OrderID int32       `json:"order-id"`
	Fields  []SortField `json:"fields"`
}

// SortField represents a field in a sort order
type SortField struct {
	SourceID  int32  `json:"source-id"`
	Transform string `json:"transform"`
	Direction string `json:"direction"`
	NullOrder string `json:"null-order"`
}

// Constants for sort directions
const (
	SortDirectionAsc  = "asc"
	SortDirectionDesc = "desc"
)

// Constants for null ordering
const (
	NullOrderFirst = "nulls-first"
	NullOrderLast  = "nulls-last"
)

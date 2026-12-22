package metadata

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/parquet-go/parquet-go"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/partitionspec"
	"github.com/sambitdutta/e164hub/internal/snapshotspec"
)

// MetadataManager manages Iceberg table metadata
type MetadataManager struct {
	objectStorage *objectstorage.ObjectStorage
	tableName     string
	tableLocation string

	metadata *TableMetadata
	version  int // Metadata version number
}

// MetadataManagerOptions contains configuration for creating a MetadataManager
type MetadataManagerOptions struct {
	ObjectStorage *objectstorage.ObjectStorage
	TableName     string
	TableLocation string // e.g., "s3://bucket/warehouse/db/table"
	Schema        *parquet.Schema
	PartitionSpec *partitionspec.PartitionSpec
}

// NewMetadataManager creates a new metadata manager
func NewMetadataManager(opts MetadataManagerOptions) (*MetadataManager, error) {
	if opts.ObjectStorage == nil {
		return nil, fmt.Errorf("ObjectStorage is required")
	}
	if opts.TableName == "" {
		return nil, fmt.Errorf("TableName is required")
	}
	if opts.Schema == nil {
		return nil, fmt.Errorf("Schema is required")
	}

	manager := &MetadataManager{
		objectStorage: opts.ObjectStorage,
		tableName:     opts.TableName,
		tableLocation: opts.TableLocation,
		version:       0,
	}

	// Try to load existing metadata
	existingMetadata, err := manager.loadLatestMetadata(context.Background())
	if err == nil && existingMetadata != nil {
		manager.metadata = existingMetadata
		return manager, nil
	}

	// Create new metadata if none exists
	schema := convertParquetSchemaToIceberg(opts.Schema)

	metadata := &TableMetadata{
		FormatVersion:      2, // Iceberg format version 2
		TableUUID:          uuid.New().String(),
		Location:           opts.TableLocation,
		LastSequenceNumber: 0,
		LastUpdatedMS:      time.Now().UnixMilli(),
		LastColumnID:       int32(len(schema.Fields)),
		Schemas:            []Schema{schema},
		CurrentSchemaID:    schema.SchemaID,
		PartitionSpecs:     []*partitionspec.PartitionSpec{},
		DefaultSpecID:      0,
		LastPartitionID:    0,
		Properties:         make(map[string]string),
		CurrentSnapshotID:  nil,
		Snapshots:          []snapshotspec.Snapshot{},
		SnapshotLog:        []SnapshotLogEntry{},
		MetadataLog:        []MetadataLogEntry{},
		SortOrders:         []SortOrder{{OrderID: 0, Fields: []SortField{}}}, // Unsorted
		DefaultSortOrderID: 0,
	}

	// Add partition spec if provided
	if opts.PartitionSpec != nil {
		metadata.PartitionSpecs = []*partitionspec.PartitionSpec{opts.PartitionSpec}
		metadata.DefaultSpecID = opts.PartitionSpec.SpecID
		metadata.LastPartitionID = getLastPartitionID(opts.PartitionSpec)
	}

	manager.metadata = metadata
	return manager, nil
}

func (m *MetadataManager) GetMetadata() *TableMetadata {
	if m.metadata == nil {
		return nil
	}

	return m.metadata
}

// convertParquetSchemaToIceberg converts a Parquet schema to Iceberg schema format
func convertParquetSchemaToIceberg(schema *parquet.Schema) Schema {
	fields := make([]Field, 0, len(schema.Fields()))

	for _, field := range schema.Fields() {
		icebergField := Field{
			ID:       int32(field.ID()),
			Name:     field.Name(),
			Required: field.Required(),
			Type:     convertParquetTypeToIceberg(field.Type()),
		}
		fields = append(fields, icebergField)
	}

	return Schema{
		SchemaID: 0,
		Fields:   fields,
	}
}

// convertParquetTypeToIceberg converts Parquet type to Iceberg type string
func convertParquetTypeToIceberg(typ parquet.Type) string {
	switch typ.Kind() {
	case parquet.Boolean:
		return "boolean"
	case parquet.Int32:
		return "int"
	case parquet.Int64:
		return "long"
	case parquet.Float:
		return "float"
	case parquet.Double:
		return "double"
	case parquet.ByteArray:
		return "string"
	case parquet.FixedLenByteArray:
		return fmt.Sprintf("fixed[%d]", typ.Length())
	default:
		return "string" // Fallback
	}
}

// getLastPartitionID returns the highest partition field ID
func getLastPartitionID(spec *partitionspec.PartitionSpec) int32 {
	if spec == nil || len(spec.Fields) == 0 {
		return 0
	}

	maxID := spec.Fields[0].FieldID
	for _, field := range spec.Fields[1:] {
		if field.FieldID > maxID {
			maxID = field.FieldID
		}
	}
	return maxID
}

// AddSnapshot adds a new snapshot to the metadata
func (m *MetadataManager) AddSnapshot(
	ctx context.Context,
	manifestListPath string,
	summary snapshotspec.SnapshotSummary,
	snapshotContext *snapshotspec.Snapshot,
) (int64, error) {
	if m.metadata == nil {
		return 0, fmt.Errorf("metadata is not initialized")
	}
	if snapshotContext == nil {
		return 0, fmt.Errorf("snapshotContext is required")
	}
	if snapshotContext.SnapshotID == 0 {
		return 0, fmt.Errorf("snapshotContext.SnapshotID is required")
	}

	now := time.Now()
	snapshotID := snapshotContext.SnapshotID

	// Get parent snapshot ID
	var parentSnapshotID *int64
	if m.metadata.CurrentSnapshotID != nil {
		parentSnapshotID = m.metadata.CurrentSnapshotID
	}

	// Increment sequence number
	m.metadata.LastSequenceNumber = snapshotContext.SequenceNumber

	snapshot := snapshotspec.Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: parentSnapshotID,
		SequenceNumber:   snapshotContext.SequenceNumber,
		TimestampMS:      snapshotContext.TimestampMS,
		ManifestList:     manifestListPath,
		Summary:          summary,
		SchemaID:         &m.metadata.CurrentSchemaID,
	}

	// Add snapshot
	m.metadata.Snapshots = append(m.metadata.Snapshots, snapshot)
	m.metadata.CurrentSnapshotID = &snapshotID
	m.metadata.LastUpdatedMS = now.UnixMilli()

	// Add to snapshot log
	m.metadata.SnapshotLog = append(m.metadata.SnapshotLog, SnapshotLogEntry{
		TimestampMS: snapshotContext.TimestampMS,
		SnapshotID:  snapshotID,
	})

	// Write updated metadata
	if err := m.writeMetadata(); err != nil {
		return 0, fmt.Errorf("failed to write metadata: %w", err)
	}

	return snapshotID, nil
}

// writeMetadata writes the metadata to object storage
func (m *MetadataManager) writeMetadata() error {
	// Increment version
	m.version++

	// Generate filename: v{version}.metadata.json
	filename := fmt.Sprintf("v%d.metadata.json", m.version)
	fileHandle := m.objectStorage.Object(filename)

	// Update metadata log
	m.metadata.MetadataLog = append(m.metadata.MetadataLog, MetadataLogEntry{
		TimestampMS:  time.Now().UnixMilli(),
		MetadataFile: m.objectStorage.Location() + filename,
	})

	// Serialize to JSON
	data, err := json.MarshalIndent(m.metadata, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	fileWriter := fileHandle.NewWriter(context.Background())
	defer fileWriter.Close()

	// Write data
	if _, err := fileWriter.Write(data); err != nil {
		return fmt.Errorf("failed to write metadata file: %w", err)
	}

	// Write version hint file
	if err := m.writeVersionHint(context.Background()); err != nil {
		return fmt.Errorf("failed to write version hint: %w", err)
	}

	fmt.Printf("Wrote metadata version %d: %s\n", m.version, m.objectStorage.Location()+filename)
	return nil
}

// writeVersionHint writes a version hint file for quick lookup
func (m *MetadataManager) writeVersionHint(ctx context.Context) error {
	versionHint := fmt.Sprintf("%d", m.version)
	_, err := m.objectStorage.Object("version-hint.text").NewWriter(ctx).Write([]byte(versionHint))
	if err != nil {
		return fmt.Errorf("failed to write version hint: %w", err)
	}

	return nil
}

// loadLatestMetadata loads the latest metadata file
func (m *MetadataManager) loadLatestMetadata(ctx context.Context) (*TableMetadata, error) {
	// Try to read version hint
	versionDataHandle := m.objectStorage.Object("version-hint.text")
	versionDataReader, err := versionDataHandle.NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read version hint: %w", err)
	}
	defer versionDataReader.Close()

	versionData, err := io.ReadAll(versionDataReader)
	if err != nil {
		return nil, fmt.Errorf("failed to read version hint data: %w", err)
	}

	if len(versionData) == 0 {
		return nil, fmt.Errorf("version hint is empty")
	}

	// Parse version number
	var version int
	if _, err := fmt.Sscanf(string(versionData), "%d", &version); err != nil {
		return nil, fmt.Errorf("invalid version hint: %w", err)
	}

	// Read metadata file
	filename := fmt.Sprintf("v%d.metadata.json", version)
	metadataHandle := m.objectStorage.Object(filename)
	metadataReader, err := metadataHandle.NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata file: %w", err)
	}
	defer metadataReader.Close()

	data, err := io.ReadAll(metadataReader)
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata file data: %w", err)
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("metadata file is empty")
	}

	// Unmarshal JSON
	var metadata TableMetadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	m.version = version
	return &metadata, nil
}

// Close flushes any pending changes
func (m *MetadataManager) Close() error {
	// Final metadata write if needed
	return m.writeMetadata()
}

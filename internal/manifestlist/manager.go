package manifestlist

import (
	"fmt"
	"io"
	"log"
	"strconv"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/sambitdutta/e164hub/internal/buffer"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/ocfwriter"
	"github.com/sambitdutta/e164hub/internal/partitionspec"
	"github.com/sambitdutta/e164hub/internal/snapshotspec"
)

// ManifestListManagerOptions contains options for creating a ManifestListManager
type ManifestListManagerOptions struct {
	ObjectStorage                *objectstorage.ObjectStorage
	TableName                    string
	SnapshotID                   int64
	SequenceNumber               int64
	MaxManifestListFileSizeBytes int64
	BufferArena                  *buffer.BufferArena
	PartitionSpec                *partitionspec.PartitionSpec
	OnFileCompletion             func(path string, stats *ManifestListStats) error
	ExistingManifestFiles        []*ManifestFile
	Snapshot                     *snapshotspec.Snapshot
}

// ManifestListManager manages manifest list entries
type ManifestListManager struct {
	opts      *ManifestListManagerOptions
	ocfWriter io.WriteCloser
	buffer    *buffer.Buffer

	// Statistics
	totalDataFiles int64
	totalRecords   int64
	totalFilesSize int64
	addedDataFiles int64
	addedRecords   int64
	addedFilesSize int64

	// Avro schema for serialization
	schema avro.Schema
}

// BuildManager creates a new ManifestListManager
func (options *ManifestListManagerOptions) BuildManager() (*ManifestListManager, error) {
	if options.ObjectStorage == nil {
		return nil, fmt.Errorf("Objectstorage is required")
	}
	if options.TableName == "" {
		return nil, fmt.Errorf("TableName is required")
	}
	if options.SnapshotID == 0 {
		return nil, fmt.Errorf("SnapshotID is required")
	}
	if options.BufferArena == nil {
		return nil, fmt.Errorf("BufferArena is required")
	}
	if options.PartitionSpec == nil {
		return nil, fmt.Errorf("PartitionSpec is required")
	}

	// Set defaults
	if options.MaxManifestListFileSizeBytes == 0 {
		options.MaxManifestListFileSizeBytes = 32 * 1024 * 1024 // 32MB
	}

	// Parse Avro schema for manifest list entries
	schema, err := avro.Parse(manifestListSchema)
	if err != nil {
		return nil, fmt.Errorf("failed to parse manifest list schema: %w", err)
	}

	m := &ManifestListManager{
		opts:           options,
		ocfWriter:      nil,
		schema:         schema,
		buffer:         options.BufferArena.NewBuffer(),
		totalDataFiles: strToInt64(options.Snapshot.Summary.TotalDataFiles),
		totalRecords:   strToInt64(options.Snapshot.Summary.TotalRecords),
		totalFilesSize: strToInt64(options.Snapshot.Summary.TotalFilesSize),
		addedDataFiles: strToInt64(options.Snapshot.Summary.AddedDataFiles),
		addedRecords:   strToInt64(options.Snapshot.Summary.AddedRecords),
		addedFilesSize: strToInt64(options.Snapshot.Summary.AddedFilesSize),
	}

	for _, mf := range options.ExistingManifestFiles {
		if err := m.WriteManifestFileEntry(mf); err != nil {
			return nil, fmt.Errorf("failed to add existing manifest file to manifest list: %w", err)
		}
	}

	return m, nil
}

func strToInt64(str string) int64 {
	var val int64
	val, _ = strconv.ParseInt(str, 10, 64)

	return val
}

// WriteManifestFileEntry adds a manifest file to the current manifest list
func (m *ManifestListManager) WriteManifestFileEntry(entry *ManifestFile) error {
	// Initialize writer if needed
	if m.ocfWriter == nil {
		if err := m.initializeWriter(); err != nil {
			return fmt.Errorf("failed to initialize manifest list writer: %w", err)
		}
	}

	data, err := avro.Marshal(m.schema, entry)
	if err != nil {
		return fmt.Errorf("failed to serialize manifest file: %w", err)
	}

	// Write to OCF writer
	if _, err := m.ocfWriter.Write(data); err != nil {
		return fmt.Errorf("failed to write to OCF writer: %w", err)
	}

	m.updateStatistics(entry)

	return nil
}

func (m *ManifestListManager) updateStatistics(entry *ManifestFile) {
	if entry.AddedDataFilesCount != nil {
		m.addedDataFiles += int64(*entry.AddedDataFilesCount)
		m.totalDataFiles += int64(*entry.AddedDataFilesCount)
	}

	if entry.AddedRowsCount != nil {
		m.addedRecords += *entry.AddedRowsCount
		m.totalRecords += *entry.AddedRowsCount
	}

	if entry.AddedFilesSize != nil {
		m.addedFilesSize += *entry.AddedFilesSize
		m.totalFilesSize += *entry.AddedFilesSize
	}
}

func (m *ManifestListManager) OnFileCreation(path string, size int64) error {
	if m.opts.OnFileCompletion == nil {
		return nil
	}

	return m.opts.OnFileCompletion(path, &ManifestListStats{
		TotalFilesSize: m.totalFilesSize,
		TotalDataFiles: m.totalDataFiles,
		TotalRecords:   m.totalRecords,

		AddedDataFiles: m.addedDataFiles,
		AddedRecords:   m.addedRecords,
		AddedFilesSize: m.addedFilesSize,
	})
}

// initializeWriter creates a new manifest list writer
func (m *ManifestListManager) initializeWriter() error {
	opts := ocfwriter.WriterOptions{
		ObjectStorage:         m.opts.ObjectStorage,
		InitialBlockSizeBytes: 64 * 1024,  // 64KB blocks
		MaxBlockSizeBytes:     512 * 1024, // 512KB max block size
		MaxBlockCount:         1000,       // Max 1000 entries per block
		MaxFileSizeBytes:      m.opts.MaxManifestListFileSizeBytes,
		Buffer:                m.buffer,
		FileFormatArgs: ocfwriter.FileFormatArgs{
			Format: "snap-%d-%d-manifest-list.avro",
			Args:   []any{m.opts.SnapshotID, time.Now().Unix()},
		},
		OnFileCreation: m.OnFileCreation,
	}

	writer, err := opts.BuildWriter()
	if err != nil {
		return err
	}

	m.ocfWriter = writer
	log.Printf("Initialized manifest list writer for snapshot %d", m.opts.SnapshotID)
	return nil
}

// Close finalizes the current manifest list
func (m *ManifestListManager) Close() error {
	if m.ocfWriter != nil {
		if err := m.ocfWriter.Close(); err != nil {
			return fmt.Errorf("failed to close manifest list writer: %w", err)
		}
		m.ocfWriter = nil
	}

	return nil
}

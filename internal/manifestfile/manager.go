package manifestfile

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/parquet-go/parquet-go"
	"github.com/sambitdutta/e164hub/internal/buffer"
	"github.com/sambitdutta/e164hub/internal/manifestlist"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/ocfwriter"
	"github.com/sambitdutta/e164hub/internal/partitionspec"
)

type ManifestFileManager struct {
	opts *ManifestFileManagerOptions

	ocfWriter  io.WriteCloser
	buffer     *buffer.Buffer
	schema     avro.Schema
	syncMarker [16]byte
	snapshotId *int64

	// Statistics
	manifestFile           *manifestlist.ManifestFile
	snapshotSequenceNumber int64
	currentDataFiles       []*ManifestEntry
	partitionBounds        map[string]*PartitionBounds

	// Aggregate statistics
	totalRecords       int64
	totalDataFiles     int32
	totalFileSizeBytes int64
	minSequenceNumber  int64
	maxSequenceNumber  int64

	// Manifest list manager reference
	// manifestListManager ManifestListWriter
	partitionSpec *partitionspec.PartitionSpec
}

// ManifestListWriter interface for sending completed manifest files
type ManifestListWriter interface {
	WriteManifestFileEntry(manifestFile *manifestlist.ManifestFile) error
}

// Add PartitionBounds type
type PartitionBounds struct {
	ContainsNull bool
	ContainsNaN  *bool
	LowerBound   []byte
	UpperBound   []byte
}

type ManifestFileManagerOptions struct {
	ObjectStorage            *objectstorage.ObjectStorage
	TableName                string
	Schema                   *parquet.Schema
	MaxManifestFileSizeBytes int64
	BufferArena              *buffer.BufferArena
	SnapshotID               int64

	SequenceNumber      int64 // Add sequence number from snapshot context
	PartitionSpec       *partitionspec.PartitionSpec
	ManifestListManager ManifestListWriter
	OnFileCreation      func(data *manifestlist.ManifestFile) error
}

func (opts *ManifestFileManagerOptions) BuildManager() (*ManifestFileManager, error) {
	parsedSchema, err := avro.Parse(manifestSchema)
	if err != nil {
		return nil, err
	}

	var syncMarker [16]byte
	_, err = rand.Read(syncMarker[:])
	if err != nil {
		return nil, err
	}

	return &ManifestFileManager{
		opts:       opts,
		schema:     parsedSchema,
		syncMarker: syncMarker,
		buffer:     opts.BufferArena.NewBuffer(),
		snapshotId: &opts.SnapshotID,

		snapshotSequenceNumber: opts.SequenceNumber,
		partitionSpec:          opts.PartitionSpec,
		partitionBounds:        make(map[string]*PartitionBounds),
		currentDataFiles:       make([]*ManifestEntry, 0),
	}, nil
}

func (m *ManifestFileManager) GetOptions() *ManifestFileManagerOptions {
	return m.opts
}

func ptr[T any](v T) *T {
	return &v
}

func (m *ManifestFileManager) OnFileCreation(filepath string, fileSizeBytes int64) error {
	// Build complete ManifestFile from accumulated statistics
	m.manifestFile = &manifestlist.ManifestFile{
		ManifestPath:           filepath,
		ManifestLength:         fileSizeBytes,
		PartitionSpecID:        m.partitionSpec.SpecID,
		Content:                manifestlist.ContentTypeData,
		SequenceNumber:         m.snapshotSequenceNumber,
		MinSequenceNumber:      m.minSequenceNumber,
		AddedSnapshotID:        *m.snapshotId,
		AddedDataFilesCount:    ptr(m.totalDataFiles),
		ExistingDataFilesCount: ptr(int32(0)), // New files only
		DeletedDataFilesCount:  ptr(int32(0)), // No deletes
		AddedRowsCount:         ptr(m.totalRecords),
		AddedFilesSize:         ptr(m.totalFileSizeBytes),
		ExistingRowsCount:      ptr(int64(0)),
		DeletedRowsCount:       ptr(int64(0)),
		Partitions:             m.buildPartitionSummaries(),
		KeyMetadata:            nil, // No encryption
	}

	if m.opts.OnFileCreation != nil {
		if err := m.opts.OnFileCreation(m.manifestFile); err != nil {
			return fmt.Errorf("OnFileCreation callback failed: %w", err)
		}
	}

	return nil
}

func (m *ManifestFileManager) initializeWriter() error {
	writerOpts := ocfwriter.WriterOptions{
		ObjectStorage:         m.opts.ObjectStorage,
		MaxBlockCount:         1000,
		MaxBlockSizeBytes:     512 * 1024, // 512KB
		InitialBlockSizeBytes: 64 * 1024,  // 64KB
		Buffer:                m.buffer,
		Schema:                m.schema,
		SyncMarker:            m.syncMarker,
		MaxFileSizeBytes:      m.opts.MaxManifestFileSizeBytes,
		FileFormatArgs: ocfwriter.FileFormatArgs{
			Format: "manifest-%d.avro",
			Args:   []any{time.Now().UnixNano()},
		},
		OnFileCreation: m.OnFileCreation,
	}

	writer, err := writerOpts.BuildWriter()
	if err != nil {
		return err
	}

	m.ocfWriter = writer
	return nil
}

func (m *ManifestFileManager) WriteManifestEntry(entry *ManifestEntry) error {
	if m.ocfWriter == nil {
		if err := m.initializeWriter(); err != nil {
			return err
		}
	}

	// Set snapshot ID
	entry.SnapshotID = m.snapshotId

	var buf bytes.Buffer
	encoder, err := avro.NewEncoder(manifestSchema, &buf)
	if err != nil {
		return err
	}

	if err := encoder.Encode(entry); err != nil {
		return err
	}

	entryBytes := buf.Bytes()

	_, err = m.ocfWriter.Write(entryBytes)
	if err != nil {
		return err
	}

	// Accumulate statistics from this entry
	m.accumulateEntryStatistics(entry)

	return nil
}

func (m *ManifestFileManager) finalizeWriter() error {
	if m.ocfWriter == nil {
		return nil
	}

	if err := m.ocfWriter.Close(); err != nil {
		return err
	}

	m.ocfWriter = nil

	m.resetStatistics()

	return nil
}

func (m *ManifestFileManager) Close() error {
	if err := m.finalizeWriter(); err != nil {
		return err
	}

	return nil
}

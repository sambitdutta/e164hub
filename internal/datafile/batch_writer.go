package datafile

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/sambitdutta/e164hub/internal/buffer"
	"github.com/sambitdutta/e164hub/internal/manifestfile"
	"github.com/sambitdutta/e164hub/internal/model"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/partitionspec"
	"github.com/sambitdutta/e164hub/internal/pool"
	"github.com/sambitdutta/e164hub/internal/writerutil"
)

// BatchWriter handles writing Arrow records to Parquet files in GCS
type BatchWriter struct {
	maxRowGroupLen       int64
	maxFileSizeBytes     int64
	maxRowGroupSizeBytes int64
	writeBufferSize      int
	pageBufferSize       int

	fw            *DataFileWriter
	gcsSink       *writerutil.FileWriter
	schema        *parquet.Schema
	objectStorage *objectstorage.ObjectStorage
	bufferPool    *pool.SlabBufferPool
	slabArena     *buffer.BufferArena
	buffer        []parquet.Row

	// Metrics
	recordsWritten int64
	filesWritten   int64

	fileBytesWritten     int64
	rowGroupBytesWritten int64

	// File statistics tracking for Iceberg manifests
	currentFileRecordCount int64
	currentFileStartTime   int64
	rowGroupCount          int
	rowGroupBoundaries     []int64 // Track actual row group byte offsets

	// Column-level statistics tracking
	columnStats map[int32]*ColumnStats

	// Callback for file rotation notifications with comprehensive file statistics
	onFileRotated func(entry *manifestfile.ManifestEntry)

	partitionSpec   *partitionspec.PartitionSpec
	partitionValues map[string]int32
}

// WriterOptions contains options for creating a BatchWriter
type WriterOptions struct {
	ObjectStorage                                          *objectstorage.ObjectStorage
	MaxRowGroupLen, MaxFileSizeBytes, MaxRowGroupSizeBytes int64
	SlabArena                                              *buffer.BufferArena
	WriteBufferSize, PageBufferSize                        int
	BufferPool                                             *pool.SlabBufferPool
	OnFileRotated                                          func(entry *manifestfile.ManifestEntry)
	PartitionSpec                                          *partitionspec.PartitionSpec
	PartitionValues                                        map[string]int32
}

// NewBatchWriter creates a new BatchWriter instance
func NewBatchWriter(opts WriterOptions) (*BatchWriter, error) {
	return &BatchWriter{
		maxRowGroupLen:       opts.MaxRowGroupLen,
		maxFileSizeBytes:     opts.MaxFileSizeBytes,
		maxRowGroupSizeBytes: opts.MaxRowGroupSizeBytes,
		objectStorage:        opts.ObjectStorage,
		bufferPool:           pool.NewSlabBufferPool(opts.SlabArena),
		slabArena:            opts.SlabArena,
		buffer:               make([]parquet.Row, 0, 1000),
		writeBufferSize:      opts.WriteBufferSize,
		pageBufferSize:       opts.PageBufferSize,
		onFileRotated:        opts.OnFileRotated,
		partitionSpec:        opts.PartitionSpec,
		partitionValues:      opts.PartitionValues,
	}, nil
}

func (w *BatchWriter) initializeWriter(schema *parquet.Schema) error {
	if schema == nil {
		return fmt.Errorf("schema cannot be nil")
	}

	w.schema = schema

	// Create a new file writer for the Parquet file
	// objectHandle := w.objectStorage.Folder(w.schema.Fingerprint()).Object(w.generateFilename())
	objectHandle := w.objectStorage.Object(w.generateFilename())
	w.gcsSink = writerutil.NewFileWriter(objectHandle.NewWriter(context.Background()))
	writer, err := NewDataFileWriter(DataFileWriterOptions{
		Sink:            w.gcsSink,
		MaxRowGroupLen:  w.maxRowGroupLen,
		Schema:          schema,
		WriteBufferSize: w.writeBufferSize,
		PageBufferSize:  w.pageBufferSize,
		BufferPool:      w.bufferPool,
	})
	if err != nil {
		_ = w.gcsSink.Close()
		return err
	}

	w.fw = writer
	w.rowGroupBytesWritten = 0
	w.fileBytesWritten = 0

	// Initialize file statistics tracking
	w.currentFileRecordCount = 0
	w.currentFileStartTime = time.Now().UnixMilli()
	w.rowGroupCount = 0
	w.rowGroupBoundaries = make([]int64, 0)

	// Initialize column statistics tracking
	w.columnStats = make(map[int32]*ColumnStats)
	for i := range schema.Fields() {
		w.columnStats[int32(i+1)] = newColumnStats()
	}

	return nil
}

func (w *BatchWriter) rotateFile(changeSnapshot bool) error {
	if w.fw == nil {
		return nil
	}

	// Generate the filename before closing
	currentFileName := w.generateFilename()

	// Construct the full path including the bucket folder
	filePath := fmt.Sprintf("%s%s", w.objectStorage.Location(), currentFileName)

	if err := w.fw.Close(); err != nil {
		return err
	}

	// FIXME: changeSnapshot true

	// Generate comprehensive file statistics and notify callback
	if w.onFileRotated != nil {
		fileStats := w.generateFileStats(filePath)
		w.onFileRotated(fileStats)
	}

	if err := w.gcsSink.Close(); err != nil {
		return err
	}

	// Clear the writer reference and update metrics
	w.fw = nil
	w.gcsSink = nil
	w.filesWritten++

	w.rowGroupBytesWritten = 0
	w.fileBytesWritten = 0

	return nil
}

// WriteBatch writes multiple records efficiently in a single operation
func (w *BatchWriter) Write(ctx context.Context, record *model.GenericRecord) error {
	if record == nil || record.Schema == nil || record.Data == nil {
		return nil
	}

	schema := record.Schema
	row := record.Data
	if w.schema == nil {
		if err := w.initializeWriter(schema); err != nil {
			return err
		}
	}

	// Match schema
	if !parquet.EqualNodes(w.schema, schema) {
		if err := w.rotateFile(true); err != nil {
			return err
		}

		// Reinitialize writer for the next file
		if err := w.initializeWriter(schema); err != nil {
			return err
		}
	}

	if float64(w.fileBytesWritten) >= float64(w.maxFileSizeBytes)*0.9 {
		if err := w.rotateFile(false); err != nil {
			return err
		}

		// Reinitialize writer for the next file
		if err := w.initializeWriter(w.schema); err != nil {
			return err
		}
	}

	if len(w.buffer) >= cap(w.buffer) {
		fmt.Println("cap reached, flushing...", w.recordsWritten)
		if err := w.flush(); err != nil {
			return err
		}
	}

	w.buffer = append(w.buffer, row)
	w.recordsWritten++
	w.currentFileRecordCount++

	// Update column statistics for the new row
	w.updateColumnStats(row)

	return nil
}

// Flush forces a flush of the current buffer
func (w *BatchWriter) flush() error {
	if w.fw == nil {
		return nil // Nothing to flush
	}

	if len(w.buffer) == 0 {
		return nil // No buffered data
	}

	rows := w.buffer
	chunks := slices.Chunk(rows, 100)
	for chunk := range chunks {
		if err := w.fw.WriteBatch(chunk); err != nil {
			return err
		}

		beforeBytes := w.bufferPool.Len()
		if err := w.fw.FlushColumnWriters(); err != nil {
			return err
		}

		afterBytes := w.bufferPool.Len()
		diff := int64(afterBytes - beforeBytes)
		w.rowGroupBytesWritten += diff
		w.fileBytesWritten += diff

		fmt.Printf("Flushed %d bytes (row group: %d, file: %d)\n",
			diff, w.rowGroupBytesWritten, w.fileBytesWritten)

		// Flush row groups if needed
		if w.rowGroupBytesWritten >= w.maxRowGroupSizeBytes {
			fmt.Println("max rg size reached, flushing row group")
			if err := w.fw.Flush(); err != nil {
				return err
			}

			// Record the actual byte boundary where this row group ends
			w.rowGroupBoundaries = append(w.rowGroupBoundaries, w.fileBytesWritten)
			w.rowGroupBytesWritten = 0
			w.rowGroupCount++
		}
	}

	w.buffer = w.buffer[:0] // Reset buffer after flush

	return nil
}

// Close finalizes the writer and releases resources
func (w *BatchWriter) Close() error {
	if w.fw == nil {
		return nil
	}

	if err := w.flush(); err != nil {
		return err
	}

	currentFileName := w.generateFilename()
	// Construct the full path including the bucket folder
	filePath := fmt.Sprintf("%s%s", w.objectStorage.Location(), currentFileName)

	if err := w.fw.Close(); err != nil {
		return err
	}

	// Generate comprehensive file statistics and notify callback
	if w.onFileRotated != nil {
		fileStats := w.generateFileStats(filePath)
		w.onFileRotated(fileStats)
	}

	if err := w.gcsSink.Close(); err != nil {
		return err
	}

	w.bufferPool.Reset()
	w.slabArena.Reset()

	return nil
}

// generateFilename generates a unique filename for the Parquet file
func (w *BatchWriter) generateFilename() string {
	return fmt.Sprintf("part-%d.parquet", w.filesWritten)
}

// generateFileStats creates comprehensive file statistics for Iceberg manifest creation
// This method now collects actual column-level statistics during writing rather than estimating
func (w *BatchWriter) generateFileStats(filePath string) *manifestfile.ManifestEntry {
	// Collect actual column-level statistics from tracked data
	columnSizes := make(map[int32]int64)
	valueCounts := make(map[int32]int64)
	nullValueCounts := make(map[int32]int64)
	nanValueCounts := make(map[int32]int64)
	lowerBounds := make(map[int32][]byte)
	upperBounds := make(map[int32][]byte)

	// Populate statistics from collected column stats
	if w.columnStats != nil {
		for columnName, colStats := range w.columnStats {
			columnSizes[columnName] = colStats.ColumnSize
			valueCounts[columnName] = colStats.ValueCount
			nullValueCounts[columnName] = colStats.NullCount
			nanValueCounts[columnName] = colStats.NanCount

			// Only serialize bounds for numeric types (when MinValue/MaxValue are not nil)
			if colStats.MinValue != nil {
				lowerBounds[columnName] = serializeNumericValue(colStats.MinValue)
			}
			if colStats.MaxValue != nil {
				upperBounds[columnName] = serializeNumericValue(colStats.MaxValue)
			}
		}
	}

	partitionValues := make(map[string]int32)
	if w.partitionSpec != nil && w.partitionSpec.IsPartitioned() {
		maps.Copy(partitionValues, w.partitionValues)
	}

	var splitOffsets []int64
	if len(w.rowGroupBoundaries) > 0 {
		splitOffsets = make([]int64, len(w.rowGroupBoundaries))
		copy(splitOffsets, w.rowGroupBoundaries)
	}

	return &manifestfile.ManifestEntry{
		Status:     1,
		SnapshotID: nil,
		DataFile: manifestfile.DataFile{
			Content:         manifestfile.ContentTypeData,
			FilePath:        filePath,
			FileFormat:      "PARQUET",
			Partition:       partitionValues,
			RecordCount:     w.currentFileRecordCount,
			FileSizeInBytes: int64(w.gcsSink.Size()),
			ColumnSizes:     columnSizes,
			ValueCounts:     valueCounts,
			NullValueCounts: nullValueCounts,
			NanValueCounts:  nanValueCounts,
			LowerBounds:     lowerBounds,
			UpperBounds:     upperBounds,
			KeyMetadata:     nil,
			SplitOffsets:    splitOffsets,
			EqualityIds:     nil,
			SortOrderID:     nil,
		},
	}
}

// updateColumnStats updates statistics for each column based on the row data
func (w *BatchWriter) updateColumnStats(row parquet.Row) {
	if w.schema == nil || w.columnStats == nil {
		return
	}

	// Iterate through each field in the schema
	for i, field := range w.schema.Fields() {
		stats := w.columnStats[int32(i+1)]
		value := row[i]
		// Check for null values first
		if value.IsNull() {
			stats.NullCount++
			continue
		}

		// Only increment value count for non-null values
		stats.ValueCount++

		// Extract the actual value based on the column type
		var actualValue interface{}
		var valueSize int64
		var isNumericType bool

		switch field.Type().Kind() {
		case parquet.Boolean:
			actualValue = value.Boolean()
			valueSize = 1
			isNumericType = false
		case parquet.Int32:
			actualValue = value.Int32()
			valueSize = 4
			isNumericType = true
		case parquet.Int64:
			actualValue = value.Int64()
			valueSize = 8
			isNumericType = true
		case parquet.Float:
			actualValue = value.Float()
			valueSize = 4
			isNumericType = true
		case parquet.Double:
			actualValue = value.Double()
			valueSize = 8
			isNumericType = true
		case parquet.ByteArray:
			byteData := value.ByteArray()
			actualValue = string(byteData)
			valueSize = int64(len(byteData))
			isNumericType = false // Skip min/max for strings
		case parquet.FixedLenByteArray:
			byteData := value.ByteArray()
			actualValue = byteData
			valueSize = int64(len(byteData))
			isNumericType = false // Skip min/max for byte arrays
		default:
			byteData := value.ByteArray()
			actualValue = string(byteData)
			valueSize = int64(len(byteData))
			isNumericType = false // Skip min/max for unknown types
		}

		// Check for NaN values (for float/double types)
		if isNaN(actualValue) {
			stats.NanCount++
		}

		// Update min/max bounds (NaN values are excluded from bounds)
		if isNumericType && !isNaN(actualValue) {
			if stats.MinValue == nil || compareValues(actualValue, stats.MinValue) < 0 {
				stats.MinValue = actualValue
			}
			if stats.MaxValue == nil || compareValues(actualValue, stats.MaxValue) > 0 {
				stats.MaxValue = actualValue
			}
		}

		// Add actual value size to column size
		stats.ColumnSize += valueSize
	}
}

// isNaN checks if a value is NaN (for numeric types)
func isNaN(value interface{}) bool {
	switch v := value.(type) {
	case float32:
		return math.IsNaN(float64(v))
	case float64:
		return math.IsNaN(v)
	default:
		return false
	}
}

// compareValues compares two values - simplified for numeric types only
func compareValues(a, b interface{}) int {
	switch va := a.(type) {
	case int32:
		if vb, ok := b.(int32); ok {
			return compareInt32(va, vb)
		}
	case int64:
		if vb, ok := b.(int64); ok {
			return compareInt64(va, vb)
		}
	case float32:
		if vb, ok := b.(float32); ok {
			return compareFloat32(va, vb)
		}
	case float64:
		if vb, ok := b.(float64); ok {
			return compareFloat64(va, vb)
		}
	}
	return 0 // Unsupported or mismatched types
}

func compareInt32(a, b int32) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareFloat32(a, b float32) int {
	if math.IsNaN(float64(a)) || math.IsNaN(float64(b)) {
		return 0 // Skip NaN comparisons
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareFloat64(a, b float64) int {
	if math.IsNaN(a) || math.IsNaN(b) {
		return 0 // Skip NaN comparisons
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// serializeNumericValue converts numeric values to bytes for bounds storage
func serializeNumericValue(value interface{}) []byte {
	if value == nil {
		return nil
	}

	switch v := value.(type) {
	case bool:
		if v {
			return []byte{1}
		}
		return []byte{0}
	case int32:
		bytes := make([]byte, 4)
		binary.LittleEndian.PutUint32(bytes, uint32(v))
		return bytes
	case int64:
		bytes := make([]byte, 8)
		binary.LittleEndian.PutUint64(bytes, uint64(v))
		return bytes
	case float32:
		bits := math.Float32bits(v)
		bytes := make([]byte, 4)
		binary.LittleEndian.PutUint32(bytes, bits)
		return bytes
	case float64:
		bits := math.Float64bits(v)
		bytes := make([]byte, 8)
		binary.LittleEndian.PutUint64(bytes, bits)
		return bytes
	default:
		// This should never happen since we only call this for numeric types
		return nil
	}
}

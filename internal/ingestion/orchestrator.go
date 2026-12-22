package ingestion

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hamba/avro/v2/ocf"
	"github.com/parquet-go/parquet-go"
	"github.com/sambitdutta/e164hub/internal/buffer"
	"github.com/sambitdutta/e164hub/internal/datafile"
	"github.com/sambitdutta/e164hub/internal/manifestfile"
	"github.com/sambitdutta/e164hub/internal/manifestlist"
	"github.com/sambitdutta/e164hub/internal/metadata"
	"github.com/sambitdutta/e164hub/internal/model"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/partitionspec"
	"github.com/sambitdutta/e164hub/internal/snapshotspec"
)

// Orchestrator manages the ingestion pipeline
type Orchestrator struct {
	cfg             *OrchestratorConfig
	writers         map[int]*datafile.BatchWriter
	writersMutex    sync.RWMutex
	recordChannel   chan *model.GenericRecord
	batchingChannel chan *recordInfo
	stopChannel     chan struct{}
	wg              sync.WaitGroup
	metrics         *Metrics

	partitionSpec *partitionspec.PartitionSpec

	// Iceberg integration
	manifestFileManager *manifestfile.ManifestFileManager
	manifestFileMutex   sync.RWMutex

	metadataManager *metadata.MetadataManager
	metadataMutex   sync.RWMutex

	manifestListManager *manifestlist.ManifestListManager
	manifestListMutex   sync.RWMutex

	// snapshot info
	previousSnapshotContext *snapshotspec.Snapshot
	snapshotContext         *snapshotspec.Snapshot
	snapshotMutex           sync.RWMutex
}

// RecordInfo represents information about a record for a specific bucket
type recordInfo struct {
	record *model.GenericRecord
	bucket int
}

// OrchestratorConfig holds configuration for the orchestrator
type OrchestratorConfig struct {
	ObjectStorage    *objectstorage.ObjectStorage
	MaxFileSize      int64
	MaxRowGroupSize  int64
	MaxRowGroupLen   int64
	PartitionBuckets int
	BatchSize        int // Number of records per batch
	WorkerCount      int // Number of worker goroutines
	SlabArenaBuilder func(chunkSize, slabSize int) *buffer.BufferArena
	ReadBufferSize   int64
	WriteBufferSize  int64
	PageBufferSize   int64

	// Iceberg configuration
	IcebergTableName     string // e.g., "phonehub_data"
	EnableIceberg        bool   // Whether to enable Iceberg integration
	PhoneNumberFieldID   int32  // Field ID of phone number in schema (for bucketing)
	PhoneNumberFieldName string // Field name of phone number in schema (for bucketing)
}

// DefaultOrchestratorConfig returns default configuration
func DefaultOrchestratorConfig() *OrchestratorConfig {
	return &OrchestratorConfig{
		MaxFileSize:          512 * 1024 * 1024, // 512MB
		MaxRowGroupSize:      128 * 1024 * 1024, // 128MB
		MaxRowGroupLen:       5000,              // Default max row group length
		PartitionBuckets:     1024,
		BatchSize:            500, // Smaller batch size to prevent overflow
		WorkerCount:          2,   // Fewer workers to reduce contention
		ReadBufferSize:       1024 * 1024,
		WriteBufferSize:      1024 * 1024,
		PageBufferSize:       256 * 1024,
		PhoneNumberFieldID:   1,              // Default field ID for phone number
		PhoneNumberFieldName: "phone_number", // Default field name for phone number
	}
}

// validate validates the orchestrator configuration
func (cfg *OrchestratorConfig) validate() error {
	if cfg.ObjectStorage == nil {
		return fmt.Errorf("ObjectStorage is required")
	}

	if cfg.MaxFileSize <= 0 {
		return fmt.Errorf("MaxFileSize must be greater than 0")
	}

	if cfg.MaxRowGroupSize <= 0 {
		return fmt.Errorf("MaxRowGroupSize must be greater than 0")
	}

	if cfg.MaxRowGroupLen <= 0 {
		return fmt.Errorf("MaxRowGroupLen must be greater than 0")
	}

	if cfg.PartitionBuckets <= 0 {
		return fmt.Errorf("PartitionBuckets must be greater than 0")
	}

	if cfg.BatchSize <= 0 {
		return fmt.Errorf("BatchSize must be greater than 0")
	}

	if cfg.WorkerCount <= 0 {
		return fmt.Errorf("WorkerCount must be greater than 0")
	}

	// Validate that row group size is smaller than file size
	if cfg.MaxRowGroupSize >= cfg.MaxFileSize {
		return fmt.Errorf("MaxRowGroupSize must be smaller than MaxFileSize")
	}

	return nil
}

// Metrics holds ingestion metrics
type Metrics struct {
	RecordsProcessed int64
	RecordsSkipped   int64
	ErrorCount       int64
	mutex            sync.RWMutex
}

// NewOrchestratorWithFlags creates a new ingestion orchestrator using direct configuration
func NewOrchestratorWithFlags(cfg *OrchestratorConfig) (*Orchestrator, error) {
	// Validate configuration first
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	var partitionSpec *partitionspec.PartitionSpec
	if cfg.EnableIceberg {
		partitionSpec = partitionspec.CreatePhoneBucketPartitionSpec(
			cfg.PhoneNumberFieldID,
			int32(cfg.PartitionBuckets),
		)
		fmt.Printf("Created partition spec: bucket[%d] on field ID %d\n",
			cfg.PartitionBuckets, cfg.PhoneNumberFieldID)
	}

	orchestrator := &Orchestrator{
		cfg:             cfg,
		writers:         make(map[int]*datafile.BatchWriter),
		recordChannel:   make(chan *model.GenericRecord, cfg.BatchSize*50), // Much larger buffer
		batchingChannel: make(chan *recordInfo, cfg.WorkerCount*10),        // Larger buffer for workers
		stopChannel:     make(chan struct{}),
		metrics:         &Metrics{},
		partitionSpec:   partitionSpec,
	}

	// Initialize Iceberg table manager if enabled
	if cfg.EnableIceberg && cfg.IcebergTableName != "" {
		fmt.Printf("Iceberg integration enabled for table: %s\n", cfg.IcebergTableName)
	}

	return orchestrator, nil
}

func (o *Orchestrator) finalizeSnapshot(manifestListPath string, data *manifestlist.ManifestListStats) error {
	if !o.cfg.EnableIceberg || o.metadataManager == nil {
		return nil
	}

	// Build snapshot summary from accumulated stats
	summary := snapshotspec.NewSnapshotSummaryBuilder(snapshotspec.OperationAppend).
		WithAddedDataFiles(data.AddedDataFiles).
		WithAddedRecords(data.AddedRecords).
		WithAddedFilesSize(data.AddedFilesSize).
		WithTotalDataFiles(data.TotalDataFiles).
		WithTotalRecords(data.TotalRecords).
		WithTotalFilesSize(data.TotalFilesSize).
		Build()

	o.metadataMutex.RLock()
	defer o.metadataMutex.RUnlock()

	// Add snapshot to metadata
	snapshotID, err := o.metadataManager.AddSnapshot(context.Background(), manifestListPath, summary, o.snapshotContext)
	if err != nil {
		return fmt.Errorf("failed to add snapshot: %w", err)
	}

	fmt.Printf("Created snapshot %d with manifest list: %s\n", snapshotID, manifestListPath)
	return nil
}

func (o *Orchestrator) initializeMetadataManager(schema *parquet.Schema) error {
	o.metadataMutex.Lock()
	defer o.metadataMutex.Unlock()

	if o.metadataManager != nil {
		return nil
	}

	tableLocation := o.cfg.ObjectStorage.Folder("tables", o.cfg.IcebergTableName, "metadata").Location()
	metadataOpts := metadata.MetadataManagerOptions{
		ObjectStorage: o.cfg.ObjectStorage.Folder("tables", o.cfg.IcebergTableName),
		TableName:     o.cfg.IcebergTableName,
		TableLocation: tableLocation,
		Schema:        schema,
		PartitionSpec: o.partitionSpec,
	}

	manager, err := metadata.NewMetadataManager(metadataOpts)
	if err != nil {
		return fmt.Errorf("failed to create metadata manager: %w", err)
	}

	o.metadataManager = manager

	return nil
}

func (o *Orchestrator) initializeManifestListManager() error {
	o.manifestListMutex.Lock()
	defer o.manifestListMutex.Unlock()

	if o.manifestListManager != nil {
		return nil
	}

	var manifestFiles []*manifestlist.ManifestFile

	// Load current snapshot manifest files if available
	if o.snapshotContext != nil && o.snapshotContext.ManifestList != "" {
		// Load existing manifest files
		file, err := o.cfg.ObjectStorage.ResolveObjectLocation(o.snapshotContext.ManifestList)
		if err != nil {
			return fmt.Errorf("failed to resolve previous manifest list: %w", err)
		}

		reader, err := file.NewReader(context.Background())
		if err != nil {
			return fmt.Errorf("failed to open previous manifest list: %w", err)
		}

		defer reader.Close()

		decoder, err := ocf.NewDecoder(reader)
		if err != nil {
			return fmt.Errorf("failed to create OCF decoder: %w", err)
		}

		for decoder.HasNext() {
			var manifestFile manifestlist.ManifestFile
			if err := decoder.Decode(&manifestFile); err != nil {
				if err == io.EOF {
					break
				}
				return fmt.Errorf("failed to decode manifest file: %w", err)
			}

			manifestFile.ExistingRowsCount = manifestFile.AddedRowsCount
			manifestFiles = append(manifestFiles, &manifestFile)
		}

		if err := decoder.Error(); err != nil {
			return fmt.Errorf("decoder error: %w", err)
		}
	}

	// Get current snapshot context
	currentSnap := o.getSnapshotContext()
	if currentSnap == nil {
		return fmt.Errorf("no snapshot context available to initialize Iceberg table")
	}

	listOpts := manifestlist.ManifestListManagerOptions{
		ObjectStorage:                o.cfg.ObjectStorage.Folder("tables", o.cfg.IcebergTableName, "metadata"),
		TableName:                    o.cfg.IcebergTableName,
		BufferArena:                  o.cfg.SlabArenaBuilder(64*1024, 512*1024),
		MaxManifestListFileSizeBytes: 32 * 1024 * 1024,
		SnapshotID:                   currentSnap.SnapshotID,
		SequenceNumber:               currentSnap.SequenceNumber,
		PartitionSpec:                o.partitionSpec,
		OnFileCompletion:             o.finalizeSnapshot,
		ExistingManifestFiles:        manifestFiles,
		Snapshot:                     currentSnap,
	}

	listManager, err := listOpts.BuildManager()
	if err != nil {
		return fmt.Errorf("failed to initialize manifest list manager: %w", err)
	}

	o.manifestListManager = listManager
	return nil
}

func (o *Orchestrator) initializeManifestFileManager(schema *parquet.Schema) error {
	if !o.cfg.EnableIceberg {
		return nil // Iceberg not enabled
	}

	o.manifestFileMutex.Lock()
	defer o.manifestFileMutex.Unlock()

	if o.manifestFileManager != nil {
		return nil
	}

	// Get current snapshot context
	currentSnap := o.getSnapshotContext()
	if currentSnap == nil {
		return fmt.Errorf("no snapshot context available to initialize Iceberg table")
	}

	o.manifestListMutex.RLock()
	defer o.manifestListMutex.RUnlock()

	fileOpts := manifestfile.ManifestFileManagerOptions{
		ObjectStorage:            o.cfg.ObjectStorage.Folder("tables", o.cfg.IcebergTableName, "metadata"),
		TableName:                o.cfg.IcebergTableName,
		Schema:                   schema,
		MaxManifestFileSizeBytes: 8 * 1024 * 1024, // 8MB
		BufferArena:              o.cfg.SlabArenaBuilder(64*1024, 512*1024),
		SnapshotID:               currentSnap.SnapshotID,
		OnFileCreation: func(data *manifestlist.ManifestFile) error {
			return o.manifestListManager.WriteManifestFileEntry(data)
		},
	}
	manager, err := fileOpts.BuildManager()
	if err != nil {
		return fmt.Errorf("failed to initialize manifest entry manager: %w", err)
	}

	o.manifestFileManager = manager
	return nil
}

func ptr[T any](v T) *T {
	return &v
}

func (o *Orchestrator) createSnapshotContext() error {
	o.snapshotMutex.Lock()
	defer o.snapshotMutex.Unlock()

	if o.snapshotContext == nil {
		metadata := o.metadataManager.GetMetadata()
		o.snapshotContext = metadata.GetCurrentSnapshot()
		if o.snapshotContext == nil {
			snapID := time.Now().UnixMilli()
			var schemaID int32
			if metadata != nil {
				schemaID = metadata.CurrentSchemaID
			}
			o.snapshotContext = &snapshotspec.Snapshot{
				SnapshotID:     snapID,
				SequenceNumber: 1,
				TimestampMS:    snapID,
				SchemaID:       ptr(int32(schemaID)),
			}
		} else {
			temp := *o.snapshotContext
			o.previousSnapshotContext = &temp

			// Create new Snapshot Context
			snapID := time.Now().UnixMilli()
			o.snapshotContext = &snapshotspec.Snapshot{
				ParentSnapshotID: ptr(o.previousSnapshotContext.SnapshotID),
				SnapshotID:       snapID,
				SequenceNumber:   atomic.AddInt64(&o.snapshotContext.SequenceNumber, 1),
				TimestampMS:      snapID,
			}
		}
	}

	if o.snapshotContext != nil && time.Since(time.Unix(o.snapshotContext.TimestampMS/1000, 0)) <= 24*time.Hour {
		return nil
	}

	// Close data writers
	o.writersMutex.Lock()
	defer o.writersMutex.Unlock()

	for _, writer := range o.writers {
		if err := writer.Close(); err != nil {
			log.Printf("Warning: Failed to close writer during snapshot rotation: %v", err)
			return err
		}
	}

	o.writers = make(map[int]*datafile.BatchWriter)

	// Close manifest writer
	o.manifestFileMutex.Lock()
	defer o.manifestFileMutex.Unlock()
	if o.manifestFileManager != nil {
		if err := o.manifestFileManager.Close(); err != nil {
			log.Printf("Warning: Failed to flush manifest during rotation: %v", err)
		}

		o.manifestFileManager = nil
	}

	// Close manifest list writer
	o.manifestListMutex.Lock()
	defer o.manifestListMutex.Unlock()
	if o.manifestListManager != nil {
		if err := o.manifestListManager.Close(); err != nil {
			log.Printf("Warning: Failed to flush manifest list during rotation: %v", err)
		}

		o.manifestListManager = nil
	}

	// Close metadata manager
	o.metadataMutex.Lock()
	defer o.metadataMutex.Unlock()
	if o.metadataManager != nil {
		if err := o.metadataManager.Close(); err != nil {
			log.Printf("Warning: Failed to close metadata manager: %v", err)
		}

		o.metadataManager = nil
	}

	// rotate snapshot context
	temp := *o.snapshotContext
	o.previousSnapshotContext = &temp

	// Create new Snapshot Context
	snapID := time.Now().UnixMilli()
	o.snapshotContext = &snapshotspec.Snapshot{
		ParentSnapshotID: ptr(o.previousSnapshotContext.SnapshotID),
		SnapshotID:       snapID,
		SequenceNumber:   atomic.AddInt64(&o.snapshotContext.SequenceNumber, 1),
		TimestampMS:      snapID,
	}

	return nil
}

// processRecord processes a batch of records
func (o *Orchestrator) processRecord(ctx context.Context, rec *recordInfo) error {
	if rec == nil || rec.record == nil {
		return nil
	}

	if err := o.initializeMetadataManager(rec.record.Schema); err != nil {
		log.Printf("Warning: Failed to initialize metadata manager: %v", err)
	}

	if err := o.createSnapshotContext(); err != nil {
		return fmt.Errorf("error creating snapshot %w", err)
	}

	if err := o.initializeManifestListManager(); err != nil {
		log.Printf("Warning: Failed to initialize manifest list manager: %v", err)
	}

	if err := o.initializeManifestFileManager(rec.record.Schema); err != nil {
		log.Printf("Warning: Failed to initialize Iceberg table: %v", err)
	}

	writer, err := o.getOrCreateWriter(rec.bucket)
	if err != nil {
		o.updateMetrics(func(m *Metrics) { m.ErrorCount++ })
		return err
	}

	if err := writer.Write(ctx, rec.record); err != nil {
		o.updateMetrics(func(m *Metrics) { m.ErrorCount++ })
		return err
	}

	o.updateMetrics(func(m *Metrics) { m.RecordsProcessed++ })
	return nil
}

// Stop stops the ingestion orchestrator
func (o *Orchestrator) Stop() error {
	fmt.Println("Stopping ingestion orchestrator...")
	fmt.Println("len writers", len(o.writers))

	// Signal stop first
	close(o.stopChannel)

	// Close record channel to stop new ingestion
	close(o.recordChannel)

	// Wait for all goroutines to finish with timeout
	done := make(chan struct{})
	go func() {
		o.wg.Wait()
		close(done)
	}()

	<-done

	// Close all writers
	var closeErrors []error
	o.writersMutex.Lock()
	for bucket, writer := range o.writers {
		if err := writer.Close(); err != nil {
			log.Printf("Warning: Failed to close writer for bucket %d: %v", bucket, err)
			closeErrors = append(closeErrors, err)
		}
	}
	o.writers = make(map[int]*datafile.BatchWriter)
	o.writersMutex.Unlock()

	// Close manifest file manager
	o.manifestFileMutex.Lock()
	if o.manifestFileManager != nil {
		if err := o.manifestFileManager.Close(); err != nil {
			log.Printf("Warning: Failed to close manifest file manager: %v", err)
			closeErrors = append(closeErrors, err)
		}
		o.manifestFileManager = nil
	}
	o.manifestFileMutex.Unlock()

	o.manifestListMutex.Lock()
	if o.manifestListManager != nil {
		if err := o.manifestListManager.Close(); err != nil {
			log.Printf("Warning: Failed to close manifest list manager: %v", err)
			closeErrors = append(closeErrors, err)
		}
		o.manifestListManager = nil
	}
	o.manifestListMutex.Unlock()

	// Close metadata manager
	o.metadataMutex.Lock()
	if o.metadataManager != nil {
		if err := o.metadataManager.Close(); err != nil {
			log.Printf("Warning: Failed to close metadata manager: %v", err)
			closeErrors = append(closeErrors, err)
		}
		o.metadataManager = nil
	}
	o.metadataMutex.Unlock()

	// Report final metrics
	o.reportMetrics()

	fmt.Println("Ingestion orchestrator stopped")

	// Return combined errors if any
	if len(closeErrors) > 0 {
		return fmt.Errorf("encountered %d errors during shutdown", len(closeErrors))
	}

	return nil
}

// Start starts the ingestion orchestrator
func (o *Orchestrator) Start(ctx context.Context) error {
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		o.runRecordBatcher(ctx)
	}()

	// Start batch processors (multiple workers for parallel processing)
	// for i := 0; i < o.cfg.WorkerCount; i++ {
	o.wg.Add(1)
	go func(workerID int) {
		defer o.wg.Done()
		o.runBatchProcessor(ctx, workerID)
	}(10001)
	// }

	// Start metrics reporter
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		o.runMetricsReporter(ctx)
	}()

	fmt.Printf("Ingestion orchestrator started with %d workers\n", o.cfg.WorkerCount)
	return nil
}

// IngestRecord adds a single generic record to the ingestion pipeline
func (o *Orchestrator) ingestRecord(record *model.GenericRecord) error {
	// Try to send with a timeout to prevent indefinite blocking
	select {
	case o.recordChannel <- record:
		return nil
	case <-o.stopChannel:
		return fmt.Errorf("orchestrator is stopping")
	}
}

func (o *Orchestrator) ingestFromParquetFile(ctx context.Context, filepath string) error {
	// Check for cancellation before starting
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-o.stopChannel:
		return fmt.Errorf("orchestrator is stopping")
	default:
	}

	f, err := os.Open(filepath)
	if err != nil {
		return err
	}
	defer f.Close()

	s, err := f.Stat()
	if err != nil {
		return err
	}

	// Open with performance optimizations for large-scale processing
	pf, err := parquet.OpenFile(f, s.Size(),
		parquet.OptimisticRead(true),                // Faster reads with assumptions
		parquet.FileReadMode(parquet.ReadModeAsync), // Async I/O for better performance
		parquet.SkipPageIndex(true),                 // Skip column index if not needed
		parquet.ReadBufferSize(int(o.cfg.ReadBufferSize)),
	)
	if err != nil {
		return err
	}

	fmt.Printf("Processing file: %s (%d bytes, %d row groups)\n",
		filepath, s.Size(), len(pf.RowGroups()))

	for _, rowGroup := range pf.RowGroups() {
		// Check for cancellation between row groups
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.stopChannel:
			return fmt.Errorf("orchestrator is stopping")
		default:
		}

		if err := o.processRowGroup(ctx, rowGroup); err != nil {
			return err
		}
	}

	return nil
}

func (o *Orchestrator) processRowGroup(ctx context.Context, rowGroup parquet.RowGroup) error {
	// Check for cancellation
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-o.stopChannel:
		return fmt.Errorf("orchestrator is stopping")
	default:
	}

	// Extract schema from row group
	schema := rowGroup.Schema()
	numRows := rowGroup.NumRows()
	fmt.Printf("Processing row group with %d fields, %d rows\n", len(schema.Fields()), numRows)

	// Read data by iterating through columns and building rows
	return o.processRowGroupByColumns(ctx, rowGroup, schema)
}

func (o *Orchestrator) processRowGroupByColumns(ctx context.Context, rowGroup parquet.RowGroup, schema *parquet.Schema) error {
	// Read data row by row using row reader for better performance
	rowReader := parquet.NewRowGroupRowReader(rowGroup)
	defer func() {
		if err := rowReader.Close(); err != nil {
			log.Printf("Warning: Failed to close row reader: %v", err)
		}
	}()

	const batchSize = 100 // Smaller batch size to reduce memory pressure
	rows := make([]parquet.Row, batchSize)

	for {
		// Check for cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.stopChannel:
			return fmt.Errorf("orchestrator is stopping")
		default:
		}

		n, err := rowReader.ReadRows(rows)
		if err != nil && err != io.EOF {
			return err
		}
		if err == io.EOF || n == 0 {
			break
		}

		// Process each row in the batch with rate limiting
		for i := 0; i < n; i++ {
			// Check for cancellation during row processing
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-o.stopChannel:
				return fmt.Errorf("orchestrator is stopping")
			default:
			}

			// Create GenericRecord directly from the parquet.Row and schema
			genericRecord := model.NewGenericRecord(rows[i], schema)
			if err := o.ingestRecord(genericRecord); err != nil {
				o.updateMetrics(func(m *Metrics) { m.RecordsSkipped++ })
				return err
			}
		}
	}

	return nil
}

// IngestFromDirectory ingests all Parquet files from a directory
func (o *Orchestrator) IngestFromDirectory(ctx context.Context, dirPath string) error {
	//var i int
	return filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		// Check for cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.stopChannel:
			return fmt.Errorf("orchestrator is stopping")
		default:
		}

		if err != nil {
			return err
		}

		if filepath.Ext(path) == ".parquet" {
			if err := o.ingestFromParquetFile(ctx, path); err != nil {
				fmt.Printf("Failed to ingest file %s: %v\n", path, err)
			}
		}

		return nil
	})
}

// runRecordBatcher collects individual records into batches by bucket
func (o *Orchestrator) runRecordBatcher(ctx context.Context) {
	defer close(o.batchingChannel)

	for {
		select {
		case <-ctx.Done():
			// Drain remaining records with timeout
			o.drainRecordChannel(time.Second * 2)
			return
		case <-o.stopChannel:
			// Drain remaining records with timeout
			o.drainRecordChannel(time.Second * 2)
			return
		case record, ok := <-o.recordChannel:
			if !ok {
				return // Channel closed
			}
			recInfo := &recordInfo{
				record: record,
				bucket: record.GetPartitionBucket(o.cfg.PartitionBuckets),
			}
			select {
			case o.batchingChannel <- recInfo:
			case <-ctx.Done():
				return
			case <-o.stopChannel:
				return
			}
		}
	}
}

// drainRecordChannel drains remaining records with a timeout
func (o *Orchestrator) drainRecordChannel(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case record, ok := <-o.recordChannel:
			if !ok {
				return // Channel closed
			}
			// Process remaining records if possible
			recInfo := &recordInfo{
				record: record,
				bucket: record.GetPartitionBucket(o.cfg.PartitionBuckets),
			}

			o.batchingChannel <- recInfo
		default:
			return // No more records
		}
	}
}

// runBatchProcessor processes batches of records in parallel
func (o *Orchestrator) runBatchProcessor(ctx context.Context, workerID int) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-o.stopChannel:
			return
		case record, ok := <-o.batchingChannel:
			if !ok {
				return // Channel closed
			}
			if record == nil {
				continue
			}

			if err := o.processRecord(ctx, record); err != nil {
				log.Printf("Worker %d failed to process record for bucket %d: %v", workerID, record.bucket, err)
			}
		}
	}
}

// getOrCreateWriter gets or creates a writer for a partition bucket
func (o *Orchestrator) getOrCreateWriter(bucket int) (*datafile.BatchWriter, error) {
	o.writersMutex.RLock()
	writer, exists := o.writers[bucket]
	o.writersMutex.RUnlock()

	if exists {
		return writer, nil
	}

	o.writersMutex.Lock()
	defer o.writersMutex.Unlock()

	// Double-check after acquiring write lock
	if writer, exists := o.writers[bucket]; exists {
		return writer, nil
	}

	// Create callback to register files with Iceberg when they're rotated
	onFileRotated := func(entry *manifestfile.ManifestEntry) {
		if !o.cfg.EnableIceberg {
			return
		}

		o.manifestFileMutex.RLock()
		manager := o.manifestFileManager
		o.manifestFileMutex.RUnlock()

		if manager != nil {
			if err := manager.WriteManifestEntry(entry); err != nil {
				log.Printf("Warning: Failed to register file %s with Iceberg: %v",
					entry.DataFile.FilePath, err)
			}
		}
	}

	partitionFieldName := "phone_bucket" // Default
	if o.partitionSpec != nil && o.partitionSpec.IsPartitioned() {
		partitionFieldName = o.partitionSpec.Fields[0].Name
	}

	writer, err := datafile.NewBatchWriter(datafile.WriterOptions{
		MaxRowGroupLen:       o.cfg.MaxRowGroupLen,
		MaxRowGroupSizeBytes: o.cfg.MaxRowGroupSize,
		MaxFileSizeBytes:     o.cfg.MaxFileSize,
		ObjectStorage:        o.cfg.ObjectStorage.Folder("tables", o.cfg.IcebergTableName, "data", fmt.Sprintf("bucket=%d", bucket)),
		SlabArena:            o.cfg.SlabArenaBuilder(128*1024, 4*1024*1024),
		WriteBufferSize:      int(o.cfg.WriteBufferSize),
		PageBufferSize:       int(o.cfg.PageBufferSize),
		OnFileRotated:        onFileRotated, // Connect the callback
		PartitionSpec:        o.partitionSpec,
		PartitionValues:      map[string]int32{partitionFieldName: int32(bucket)},
	})
	if err != nil {
		return nil, err
	}

	o.writers[bucket] = writer
	return writer, nil
}

func (o *Orchestrator) getSnapshotContext() *snapshotspec.Snapshot {
	o.snapshotMutex.RLock()
	defer o.snapshotMutex.RUnlock()

	return o.snapshotContext
}

// runMetricsReporter periodically reports metrics
func (o *Orchestrator) runMetricsReporter(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-o.stopChannel:
			return
		case <-ticker.C:
			o.reportMetrics()
		}
	}
}

// reportMetrics reports current metrics
func (o *Orchestrator) reportMetrics() {
	o.metrics.mutex.RLock()
	defer o.metrics.mutex.RUnlock()

	fmt.Printf("Ingestion Metrics: Processed=%d, Skipped=%d, Errors=%d\n",
		o.metrics.RecordsProcessed,
		o.metrics.RecordsSkipped,
		o.metrics.ErrorCount,
	)
}

// updateMetrics safely updates metrics
func (o *Orchestrator) updateMetrics(fn func(*Metrics)) {
	o.metrics.mutex.Lock()
	fn(o.metrics)
	o.metrics.mutex.Unlock()
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"cloud.google.com/go/storage"
	"github.com/sambitdutta/e164hub/internal/buffer"
	"github.com/sambitdutta/e164hub/internal/ingestion"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"google.golang.org/api/option"
)

func main() {
	// Command line flags
	// maxRowGroupLen := flag.Int64("maxRowGroupLen", 5000, "Max row group length (default: 5000)")
	// maxRowGroupSize := flag.Int64("maxRowGroupSize", 128*1024*1024, "Max row group size in bytes (default: 128MB)")
	// maxFileSize := flag.Int64("maxFileSize", 512*1024*1024, "Max file size in bytes (default: 512MB)")
	// bucketName := flag.String("bucketName", "phonehub-test", "GCS bucket name")
	// workerCount := flag.Int("workerCount", 8, "Number of parallel workers")
	// partitionBuckets := flag.Int("partitionBuckets", 1024, "Number of partition buckets")
	// batchSize := flag.Int("batchSize", 100, "Number of records per batch")
	// dir := flag.String("dir", "", "Directory containing sample data")
	// readBufferSize := flag.Int("readBufferSize", 1014*1024, "Read buffer size")
	// writeBufferSize := flag.Int64("writeBufferSize", 1014*1024, "Write buffer size")
	// pageBufferSize := flag.Int64("pageBufferSize", 1014*1024, "Page buffer size")

	maxRowGroupLen := flag.Int64("maxRowGroupLen", 5000, "Max row group length")
	maxRowGroupSize := flag.Int64("maxRowGroupSize", 1024*1024, "Max row group size in bytes (default: 128MB)")
	maxFileSize := flag.Int64("maxFileSize", 4*1024*1024, "Max file size in bytes (default: 512MB)")
	bucketName := flag.String("bucketName", "phonehub-test", "GCS bucket name")
	workerCount := flag.Int("workerCount", 8, "Number of parallel workers")
	partitionBuckets := flag.Int("partitionBuckets", 10, "Number of partition buckets")
	batchSize := flag.Int("batchSize", 100, "Number of records per batch")
	dir := flag.String("dir", "", "Directory containing sample data")
	readBufferSize := flag.Int64("readBufferSize", 1014*1024, "Read buffer size")
	writeBufferSize := flag.Int64("writeBufferSize", 1014*1024, "Write buffer size")
	pageBufferSize := flag.Int64("pageBufferSize", 256*1024, "Page buffer size")

	// Iceberg flags
	enableIceberg := flag.Bool("enableIceberg", true, "Enable Iceberg table integration")
	icebergTableName := flag.String("icebergTableName", "phonehub_data", "Iceberg table name")

	flag.Parse()

	fmt.Printf("Starting PhoneHub ingestion with config:\n")
	fmt.Printf("  GCS Bucket: %s\n", *bucketName)
	fmt.Printf("  Max File Size: %d MB\n", (*maxFileSize)/(1024*1024))
	fmt.Printf("  Max Row Group Size: %d MB\n", (*maxRowGroupSize)/(1024*1024))
	fmt.Printf("  Worker Count: %d\n", *workerCount)
	fmt.Printf("  Partition Buckets: %d\n", *partitionBuckets)
	fmt.Printf("  Batch Size: %d\n", *batchSize)

	// Create object storage client that connects to the fake GCS server
	newObjectStorage := func() (*objectstorage.ObjectStorage, error) {
		ctx := context.Background()
		// These options configure the storage client to talk to the fake server
		client, err := storage.NewClient(ctx,
			option.WithEndpoint("http://localhost:4443/storage/v1/"),
			option.WithoutAuthentication(),
			option.WithTelemetryDisabled(),
		)
		if err != nil {
			return nil, err
		}
		return objectstorage.New(client, *bucketName), nil
	}

	newSlabArena := func(chunkSize, slabSize int) *buffer.BufferArena {
		return buffer.NewBufferArena(chunkSize, slabSize)
	}

	objectStorage, err := newObjectStorage()
	if err != nil {
		log.Fatalf("Failed to create object storage: %v", err)
	}

	// bufferPool := pool.NewSlabBufferPool(newSlabArena(128*1024, 1024*1024)) // 128KB chunk size, 1MB slab size

	// Create orchestrator with flags
	orchestrator, err := ingestion.NewOrchestratorWithFlags(&ingestion.OrchestratorConfig{
		ObjectStorage:    objectStorage,
		MaxFileSize:      *maxFileSize,
		MaxRowGroupSize:  *maxRowGroupSize,
		MaxRowGroupLen:   *maxRowGroupLen,
		PartitionBuckets: *partitionBuckets,
		BatchSize:        *batchSize,
		WorkerCount:      *workerCount,
		SlabArenaBuilder: newSlabArena,
		ReadBufferSize:   *readBufferSize,
		WriteBufferSize:  *writeBufferSize,
		PageBufferSize:   *pageBufferSize,
		EnableIceberg:    *enableIceberg,
		IcebergTableName: *icebergTableName,
	})
	if err != nil {
		log.Fatalf("Failed to create orchestrator: %v", err)
	}

	// Setup graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	// defer cancel()

	// Handle shutdown signals
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-signalChan
		log.Println("Received shutdown signal")
		cancel()
	}()

	// Start orchestrator
	if err := orchestrator.Start(ctx); err != nil {
		log.Fatalf("Failed to start orchestrator: %v", err)
	}

	// Check if we have sample data to ingest
	if _, err := os.Stat(*dir); err == nil {
		fmt.Printf("Ingesting sample data from %s\n", *dir)
		go func() {
			if err := ingestSampleData(ctx, orchestrator, *dir); err != nil {
				log.Printf("Failed to ingest sample data: %v", err)
			}
		}()
	} else {
		log.Fatal("Sample data directory does not exist")
	}

	// Wait for shutdown signal or completion
	// select {
	// case <-ctx.Done():
	// 	log.Println("Context cancelled, shutting down...")
	// case <-time.After(10 * time.Second):
	// 	log.Println("Timeout reached, shutting down...")
	// }

	<-ctx.Done()

	// Graceful shutdown
	log.Println("Shutting down...")
	if err := orchestrator.Stop(); err != nil {
		log.Printf("Failed to stop orchestrator: %v", err)
	}

	log.Println("Shutdown complete")
}

// ingestSampleData ingests data from sample Parquet files
func ingestSampleData(ctx context.Context, orchestrator *ingestion.Orchestrator, sampleDataDir string) error {
	return orchestrator.IngestFromDirectory(ctx, sampleDataDir)
}

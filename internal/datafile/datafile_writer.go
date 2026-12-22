package datafile

import (
	"fmt"
	"io"

	"github.com/parquet-go/parquet-go"
)

// DataFileWriter is responsible for writing data files to GCS
type DataFileWriter struct {
	*parquet.Writer
	sink io.WriteCloser
}

type DataFileWriterOptions struct {
	Sink            io.WriteCloser
	MaxRowGroupLen  int64
	Schema          *parquet.Schema
	BufferPool      parquet.BufferPool
	WriteBufferSize int
	PageBufferSize  int
}

// NewDataFileWriter creates a new DataFileWriter
func NewDataFileWriter(opts DataFileWriterOptions) (*DataFileWriter, error) {
	writer := parquet.NewWriter(opts.Sink, opts.Schema,
		parquet.ColumnPageBuffers(opts.BufferPool),      // Custom arena-based buffer pool
		parquet.WriteBufferSize(opts.WriteBufferSize),   // Optimized write buffer for frequent flushes
		parquet.PageBufferSize(opts.PageBufferSize),     // Optimized page buffer size
		parquet.MaxRowsPerRowGroup(opts.MaxRowGroupLen), // Set max rows per row group
	)

	return &DataFileWriter{
		Writer: writer,
		sink:   opts.Sink,
	}, nil
}

// Write writes a data file using a custom column-oriented approach
func (w *DataFileWriter) Write(row parquet.Row) error {
	columnWriters := w.ColumnWriters()

	// Bounds checking
	if len(row) > len(columnWriters) {
		return fmt.Errorf("row has %d values but only %d column writers available", len(row), len(columnWriters))
	}

	for i, col := range row {
		if _, err := columnWriters[i].WriteRowValues([]parquet.Value{col}); err != nil {
			return err
		}
	}

	return nil
}

func (w *DataFileWriter) WriteBatch(rows []parquet.Row) error {
	columnWriters := w.ColumnWriters()
	// columns
	for i := 0; i < len(rows[0]); i++ {
		values := make([]parquet.Value, len(rows))
		// rows
		for j, row := range rows {
			// check out of index
			if i < len(row) {
				values[j] = row[i]
			} else {
				values[j] = parquet.NullValue() // Handle missing values
			}
		}

		if _, err := columnWriters[i].WriteRowValues(values); err != nil {
			return err
		}
	}

	return nil
}

func (w *DataFileWriter) FlushColumnWriters() error {
	for _, col := range w.ColumnWriters() {
		if err := col.Flush(); err != nil {
			return err
		}
	}

	return nil
}

// Close closes the DataFileWriter and finalizes the file
func (w *DataFileWriter) Close() error {
	if err := w.Writer.Close(); err != nil {
		return err
	}

	// return w.sink.Close()
	return nil
}

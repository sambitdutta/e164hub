package ocfwriter

import (
	"bytes"
	"compress/flate"
	"context"
	"fmt"
	"io"

	"github.com/hamba/avro/v2"
	"github.com/sambitdutta/e164hub/internal/avroutil"
	"github.com/sambitdutta/e164hub/internal/objectstorage"
	"github.com/sambitdutta/e164hub/internal/writerutil"
)

const (
	ocfBlockHeaderSize = 16
)

type WriterOptions struct {
	ObjectStorage         *objectstorage.ObjectStorage
	MaxFileSizeBytes      int64
	MaxBlockCount         int
	MaxBlockSizeBytes     int
	InitialBlockSizeBytes int
	Buffer                fileBuffer
	Schema                avro.Schema
	SyncMarker            [16]byte
	FileFormatArgs        FileFormatArgs
	OnFileCreation        func(filepath string, fileSizeBytes int64) error
}

type FileFormatArgs struct {
	Format string
	Args   []any
}

type fileBuffer interface {
	io.WriterTo
	io.Writer
	Len() int
	Reset()
}

type Writer struct {
	opts     *WriterOptions
	sink     *writerutil.FileWriter
	filepath string

	header     io.WriterTo
	syncMarker [16]byte
	schema     avro.Schema

	// block buffer
	block []byte

	// number of records in the block
	count int
}

func (options *WriterOptions) BuildWriter() (*Writer, error) {
	if options.FileFormatArgs.Format == "" {
		return nil, fmt.Errorf("FileFormatArgs.format is required")
	}

	if len(options.FileFormatArgs.Args) == 0 {
		return nil, fmt.Errorf("FileFormatArgs.args is required")
	}

	header, err := avroutil.NewOcfHeader(options.Schema, options.SyncMarker)
	if err != nil {
		return nil, err
	}

	writer := &Writer{
		header:     header,
		opts:       options,
		syncMarker: options.SyncMarker,
		schema:     options.Schema,
		block:      make([]byte, ocfBlockHeaderSize, max(ocfBlockHeaderSize, options.InitialBlockSizeBytes)),
	}

	if err := writer.initializeWriter(); err != nil {
		return nil, err
	}

	return writer, nil
}

func (w *Writer) initializeWriter() error {
	filename := fmt.Sprintf(w.opts.FileFormatArgs.Format, w.opts.FileFormatArgs.Args...)
	obj := w.opts.ObjectStorage.Object(filename)
	sink := writerutil.NewFileWriter(obj.NewWriter(context.Background()))
	w.sink = sink
	w.filepath = w.opts.ObjectStorage.Location() + filename

	w.reset()
	w.count = 0
	w.block = w.block[:ocfBlockHeaderSize]

	return nil
}

func (w *Writer) rotateFile() error {
	if err := w.Close(); err != nil {
		return err
	}

	w.reset()

	return nil
}

func (w *Writer) Write(record []byte) (int, error) {
	// check if writing this entry would exceed the max manifest file size
	if float64(w.opts.Buffer.Len()) >= float64(w.opts.MaxFileSizeBytes) {
		if err := w.rotateFile(); err != nil {
			return 0, err
		}

		if err := w.initializeWriter(); err != nil {
			return 0, err
		}
	}

	size := len(w.block) + len(record)
	if (size > w.opts.MaxBlockSizeBytes && size > cap(w.block)) || w.count >= w.opts.MaxBlockCount {
		_, err := w.writeBuffer()
		if err != nil {
			return 0, err
		}
	}

	w.block = append(w.block, record...)
	w.count++
	return len(record), nil
}

// func encodeAvroLong(value int64) []byte {
// 	// Step 1: Zigzag encode
// 	zigzagged := uint64((value << 1) ^ (value >> 63))

// 	// Step 2: Varint encode
// 	var result []byte
// 	for zigzagged >= 0x80 {
// 		result = append(result, byte(zigzagged)|0x80)
// 		zigzagged >>= 7
// 	}
// 	result = append(result, byte(zigzagged))
// 	return result
// }

// encodeAvroLong encodes a long value using Avro's zigzag + varint encoding
func encodeAvroLong(value int64) []byte {
	// Zigzag encoding: map signed to unsigned
	encoded := uint64((value << 1) ^ (value >> 63))

	// Varint encoding
	var buf [10]byte
	i := 0
	for encoded >= 0x80 {
		buf[i] = byte(encoded) | 0x80
		encoded >>= 7
		i++
	}
	buf[i] = byte(encoded)
	return buf[:i+1]
}

func (w *Writer) writeBuffer() (int, error) {
	if w.count == 0 {
		return 0, nil
	}

	data := w.block[ocfBlockHeaderSize:]
	var buf bytes.Buffer
	writer, err := flate.NewWriter(&buf, flate.DefaultCompression)
	if err != nil {
		return 0, err
	}

	if _, err := writer.Write(data); err != nil {
		return 0, err
	}

	if err := writer.Close(); err != nil {
		return 0, err
	}

	compressedData := buf.Bytes()
	w.block = w.block[:0]
	w.block = append(w.block, encodeAvroLong(int64(w.count))...)             // Avro varint count
	w.block = append(w.block, encodeAvroLong(int64(len(compressedData)))...) // Avro varint size
	w.block = append(w.block, compressedData...)
	w.block = append(w.block, w.syncMarker[:]...)

	// write to underlying buffer
	n, err := w.opts.Buffer.Write(w.block)
	if err != nil {
		return 0, err
	}

	// Reset
	w.block = w.block[:ocfBlockHeaderSize]
	w.count = 0

	return n, nil
}

// Flush to GCS
func (w *Writer) flush() error {
	if w.sink == nil {
		return fmt.Errorf("sink is nil")
	}

	_, err := w.writeBuffer()
	if err != nil {
		return err
	}

	_, err = w.header.WriteTo(w.sink)
	if err != nil {
		return err
	}

	_, err = w.opts.Buffer.WriteTo(w.sink)
	if err != nil {
		return err
	}

	w.reset()

	return nil
}

func (w *Writer) reset() {
	w.opts.Buffer.Reset()
	w.block = w.block[:ocfBlockHeaderSize]
	w.count = 0
}

func (w *Writer) Close() error {
	if w.sink == nil {
		return nil
	}

	if err := w.flush(); err != nil {
		return err
	}

	if err := w.sink.Close(); err != nil {
		return err
	}

	if w.opts.OnFileCreation != nil {
		if err := w.opts.OnFileCreation(w.filepath, w.sink.Size()); err != nil {
			return err
		}
	}

	return nil
}

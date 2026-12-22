package model

import (
	"fmt"

	"github.com/parquet-go/parquet-go"
	"github.com/twmb/murmur3"
)

// GenericRecord represents a generic record that can work with any parquet schema
type GenericRecord struct {
	Data   parquet.Row
	Schema *parquet.Schema
}

// NewGenericRecord creates a new generic record
func NewGenericRecord(data parquet.Row, schema *parquet.Schema) *GenericRecord {
	return &GenericRecord{
		Data:   data,
		Schema: schema,
	}
}

// GetPartitionBucket returns the partition bucket for this record
// Uses the first string field for partitioning
func (gr *GenericRecord) GetPartitionBucket(numBuckets int) int {
	// Find the first string field to use for partitioning
	// fmt.Println("len matching", len(gr.Schema.Fields()), len(gr.Data), gr.Schema.Fields())
	for i, field := range gr.Schema.Fields() {
		if field.Type().String() == "BYTE_ARRAY" || field.Type().String() == "STRING" {
			// Get the string value from this field
			if i < len(gr.Data) {
				value := gr.Data[i]

				if !value.IsNull() {
					str := value.String()
					return hashStringToBucket(str, numBuckets)
				}
			}
		}
	}

	// Fallback: use bucket 0 if no string field found
	return 0
}

// hashStringToBucket hashes a string to a bucket number using MurmurHash3 (Iceberg standard)
func hashStringToBucket(value string, numBuckets int) int {
	// Use Iceberg standard: MurmurHash3 with seed 42
	hash := murmur3.SeedSum32(42, []byte(value))
	return int(hash % uint32(numBuckets))
}

// GetPartitionPath returns the partition path for the record
func (gr *GenericRecord) GetPartitionPath(numBuckets int) string {
	bucket := gr.GetPartitionBucket(numBuckets)
	return fmt.Sprintf("bucket=%d", bucket)
}

// Validate performs basic validation on the record
func (gr *GenericRecord) Validate() error {
	if gr.Data == nil {
		return fmt.Errorf("record data is nil")
	}
	if gr.Schema == nil {
		return fmt.Errorf("record schema is nil")
	}
	if len(gr.Data) != len(gr.Schema.Fields()) {
		return fmt.Errorf("schema field count (%d) doesn't match data column count (%d)",
			len(gr.Schema.Fields()), len(gr.Data))
	}
	return nil
}

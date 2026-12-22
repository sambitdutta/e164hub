package partitionspec

import (
	"fmt"
	"strings"
)

// PartitionSpec defines how a table is partitioned according to Iceberg specification
type PartitionSpec struct {
	SpecID int32            `json:"spec-id"` // Unique identifier for this partition spec
	Fields []PartitionField `json:"fields"`  // List of partition fields
}

// PartitionField defines a single partition field
type PartitionField struct {
	SourceID  int32  `json:"source-id"` // Schema field ID that this partition is derived from
	FieldID   int32  `json:"field-id"`  // Unique partition field ID
	Name      string `json:"name"`      // Partition field name (e.g., "phone_bucket")
	Transform string `json:"transform"` // Transform function (identity, bucket[N], day, hour, etc.)
}

// Transform types constants
const (
	TransformIdentity = "identity"
	TransformBucket   = "bucket"
	TransformDay      = "day"
	TransformHour     = "hour"
	TransformMonth    = "month"
	TransformYear     = "year"
	TransformTruncate = "truncate"
)

// GetFieldByName returns a partition field by name
func (ps *PartitionSpec) GetFieldByName(name string) *PartitionField {
	if ps == nil {
		return nil
	}
	for i := range ps.Fields {
		if ps.Fields[i].Name == name {
			return &ps.Fields[i]
		}
	}
	return nil
}

// GetFieldByID returns a partition field by field ID
func (ps *PartitionSpec) GetFieldByID(fieldID int32) *PartitionField {
	if ps == nil {
		return nil
	}
	for i := range ps.Fields {
		if ps.Fields[i].FieldID == fieldID {
			return &ps.Fields[i]
		}
	}
	return nil
}

// IsPartitioned returns true if the spec has partition fields
func (ps *PartitionSpec) IsPartitioned() bool {
	return ps != nil && len(ps.Fields) > 0
}

// FieldNames returns all partition field names in order
func (ps *PartitionSpec) FieldNames() []string {
	if ps == nil {
		return nil
	}
	names := make([]string, len(ps.Fields))
	for i, field := range ps.Fields {
		names[i] = field.Name
	}
	return names
}

// FieldCount returns the number of partition fields
func (ps *PartitionSpec) FieldCount() int {
	if ps == nil {
		return 0
	}
	return len(ps.Fields)
}

// String returns a string representation of the partition spec
func (ps *PartitionSpec) String() string {
	if ps == nil || !ps.IsPartitioned() {
		return "unpartitioned"
	}

	var parts []string
	for _, field := range ps.Fields {
		parts = append(parts, fmt.Sprintf("%s(%s)", field.Transform, field.Name))
	}
	return strings.Join(parts, ", ")
}

// Validate validates the partition spec
func (ps *PartitionSpec) Validate() error {
	if ps == nil {
		return fmt.Errorf("partition spec is nil")
	}

	if ps.SpecID < 0 {
		return fmt.Errorf("spec-id must be non-negative, got %d", ps.SpecID)
	}

	// Check for duplicate field IDs
	fieldIDs := make(map[int32]bool)
	for _, field := range ps.Fields {
		if field.FieldID < 0 {
			return fmt.Errorf("field-id must be non-negative, got %d for field %s", field.FieldID, field.Name)
		}
		if fieldIDs[field.FieldID] {
			return fmt.Errorf("duplicate field-id %d", field.FieldID)
		}
		fieldIDs[field.FieldID] = true

		if field.Name == "" {
			return fmt.Errorf("field name cannot be empty")
		}
		if field.Transform == "" {
			return fmt.Errorf("transform cannot be empty for field %s", field.Name)
		}
	}

	return nil
}

// CreatePhoneBucketPartitionSpec creates a partition spec for phone number bucketing
// This matches Iceberg's bucket transform specification
func CreatePhoneBucketPartitionSpec(phoneNumberFieldID int32, numBuckets int32) *PartitionSpec {
	return &PartitionSpec{
		SpecID: 0,
		Fields: []PartitionField{
			{
				SourceID:  phoneNumberFieldID,                    // The phone number field ID from schema
				FieldID:   1000,                                  // Partition field ID (starting from 1000)
				Name:      "phone_bucket",                        // Partition field name
				Transform: fmt.Sprintf("bucket[%d]", numBuckets), // e.g., "bucket[16]"
			},
		},
	}
}

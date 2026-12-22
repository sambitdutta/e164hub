package manifestfile

import (
	"bytes"
	"encoding/binary"

	"github.com/sambitdutta/e164hub/internal/manifestlist"
)

// accumulateEntryStatistics accumulates statistics from a manifest entry
func (m *ManifestFileManager) accumulateEntryStatistics(entry *ManifestEntry) {
	// Initialize if this is the first entry
	if len(m.currentDataFiles) == 0 {
		m.initializeStatistics()
	}

	// Add to current data files list
	m.currentDataFiles = append(m.currentDataFiles, entry)

	// Update aggregate statistics
	m.totalDataFiles++
	m.totalRecords += entry.DataFile.RecordCount
	m.totalFileSizeBytes += entry.DataFile.FileSizeInBytes

	// Track sequence numbers (use snapshot sequence number for all entries)
	if m.minSequenceNumber == 0 || m.snapshotSequenceNumber < m.minSequenceNumber {
		m.minSequenceNumber = m.snapshotSequenceNumber
	}
	if m.snapshotSequenceNumber > m.maxSequenceNumber {
		m.maxSequenceNumber = m.snapshotSequenceNumber
	}

	// Aggregate partition bounds
	m.aggregatePartitionBoundsFromDataFile(&entry.DataFile)

	// Handle bounds from LowerBounds/UpperBounds maps
	m.aggregateColumnBounds(&entry.DataFile)
}

// initializeStatistics initializes statistics tracking
func (m *ManifestFileManager) initializeStatistics() {
	m.currentDataFiles = make([]*ManifestEntry, 0)
	m.partitionBounds = make(map[string]*PartitionBounds)
	m.totalRecords = 0
	m.totalDataFiles = 0
	m.totalFileSizeBytes = 0
	m.minSequenceNumber = m.snapshotSequenceNumber
	m.maxSequenceNumber = m.snapshotSequenceNumber
}

// aggregatePartitionBoundsFromDataFile handles partition bounds from DataFile.Partition
func (m *ManifestFileManager) aggregatePartitionBoundsFromDataFile(dataFile *DataFile) {
	// Handle partition values (map[string]any) - we know they're int32 bucket values
	for fieldName, partitionValue := range dataFile.Partition {
		m.updatePartitionBoundsForBucket(fieldName, partitionValue)
	}

	// Handle null counts per field (though bucket partitions shouldn't have nulls)
	for fieldID, nullCount := range dataFile.NullValueCounts {
		fieldName := m.getFieldNameFromID(fieldID)
		if fieldName != "" {
			bounds := m.getOrCreatePartitionBounds(fieldName)
			if nullCount > 0 {
				bounds.ContainsNull = true
			}
		}
	}

	// NaN is not applicable for int32 bucket values, but keep for completeness
	for fieldID, nanCount := range dataFile.NanValueCounts {
		fieldName := m.getFieldNameFromID(fieldID)
		if fieldName != "" && nanCount > 0 {
			bounds := m.getOrCreatePartitionBounds(fieldName)
			containsNaN := true
			bounds.ContainsNaN = &containsNaN
		}
	}
}

// getFieldNameFromID converts a field ID to field name using partition spec
func (m *ManifestFileManager) getFieldNameFromID(fieldID int32) string {
	if m.opts.PartitionSpec == nil {
		return ""
	}

	for _, field := range m.opts.PartitionSpec.Fields {
		if field.FieldID == fieldID {
			return field.Name
		}
	}

	return ""
}

// aggregateColumnBounds handles column bounds from LowerBounds/UpperBounds maps
func (m *ManifestFileManager) aggregateColumnBounds(dataFile *DataFile) {
	// Process lower bounds
	for fieldID, lowerBoundBytes := range dataFile.LowerBounds {
		fieldName := m.getFieldNameFromID(fieldID)
		if fieldName == "" {
			continue
		}

		bounds := m.getOrCreatePartitionBounds(fieldName)

		// Update lower bound if this is smaller
		if bounds.LowerBound == nil || bytes.Compare(lowerBoundBytes, bounds.LowerBound) < 0 {
			bounds.LowerBound = make([]byte, len(lowerBoundBytes))
			copy(bounds.LowerBound, lowerBoundBytes)
		}
	}

	// Process upper bounds
	for fieldID, upperBoundBytes := range dataFile.UpperBounds {
		fieldName := m.getFieldNameFromID(fieldID)
		if fieldName == "" {
			continue
		}

		bounds := m.getOrCreatePartitionBounds(fieldName)

		// Update upper bound if this is larger
		if bounds.UpperBound == nil || bytes.Compare(upperBoundBytes, bounds.UpperBound) > 0 {
			bounds.UpperBound = make([]byte, len(upperBoundBytes))
			copy(bounds.UpperBound, upperBoundBytes)
		}
	}
}

// updatePartitionBoundsForBucket updates partition bounds for a bucket partition field
// Simplified since we know bucket values are always int32
func (m *ManifestFileManager) updatePartitionBoundsForBucket(fieldName string, bucketValue int32) {
	bounds := m.getOrCreatePartitionBounds(fieldName)

	// Serialize bucket value to bytes (big-endian)
	valueBytes := serializeInt32(bucketValue)

	// Update lower bound (min bucket number)
	if bounds.LowerBound == nil || bytes.Compare(valueBytes, bounds.LowerBound) < 0 {
		bounds.LowerBound = make([]byte, 4)
		copy(bounds.LowerBound, valueBytes)
	}

	// Update upper bound (max bucket number)
	if bounds.UpperBound == nil || bytes.Compare(valueBytes, bounds.UpperBound) > 0 {
		bounds.UpperBound = make([]byte, 4)
		copy(bounds.UpperBound, valueBytes)
	}
}

// serializeInt32 converts an int32 to bytes (big-endian)
func serializeInt32(value int32) []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(value))
	return buf
}

// getOrCreatePartitionBounds gets or creates partition bounds for a field
func (m *ManifestFileManager) getOrCreatePartitionBounds(fieldName string) *PartitionBounds {
	if bounds, exists := m.partitionBounds[fieldName]; exists {
		return bounds
	}

	bounds := &PartitionBounds{
		ContainsNull: false,
		ContainsNaN:  nil,
		LowerBound:   nil,
		UpperBound:   nil,
	}
	m.partitionBounds[fieldName] = bounds
	return bounds
}

// buildPartitionSummaries builds the partition summaries from accumulated bounds
// IMPORTANT: Must be in PartitionSpec field order, not alphabetical!
func (m *ManifestFileManager) buildPartitionSummaries() []manifestlist.FieldSummary {
	if m.opts.PartitionSpec == nil || !m.opts.PartitionSpec.IsPartitioned() {
		return nil
	}

	var summaries []manifestlist.FieldSummary

	// Iterate in PartitionSpec field order (NOT alphabetical!)
	for _, partitionField := range m.opts.PartitionSpec.Fields {
		fieldName := partitionField.Name

		// Get bounds for this field
		bounds, exists := m.partitionBounds[fieldName]
		if !exists {
			// No data for this partition field - add null summary
			summaries = append(summaries, manifestlist.FieldSummary{
				ContainsNull: ptr(true),
				ContainsNaN:  nil,
				LowerBound:   nil,
				UpperBound:   nil,
			})
			continue
		}

		// Add summary for this partition field
		summaries = append(summaries, manifestlist.FieldSummary{
			ContainsNull: &bounds.ContainsNull,
			ContainsNaN:  bounds.ContainsNaN,
			LowerBound:   bounds.LowerBound,
			UpperBound:   bounds.UpperBound,
		})
	}

	return summaries
}

// resetStatistics resets statistics for the next manifest file
func (m *ManifestFileManager) resetStatistics() {
	m.currentDataFiles = make([]*ManifestEntry, 0)
	m.partitionBounds = make(map[string]*PartitionBounds)
	m.totalRecords = 0
	m.totalDataFiles = 0
	m.totalFileSizeBytes = 0
	m.minSequenceNumber = m.snapshotSequenceNumber
	m.maxSequenceNumber = m.snapshotSequenceNumber
	m.manifestFile = nil
}

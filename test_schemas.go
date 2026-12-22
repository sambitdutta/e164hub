package main

import (
	"fmt"

	"github.com/hamba/avro/v2"
)

const (
	manifestListSchema = `{
		"type": "record",
		"name": "manifest_file",
		"fields": [
			{
				"name": "manifest_path",
				"type": "string"
			},
			{
				"name": "manifest_length",
				"type": "long"
			},
			{
				"name": "partition_spec_id",
				"type": "int"
			},
			{
				"name": "content",
				"type": {
					"type": "enum",
					"name": "content_type",
					"symbols": ["DATA", "POSITION_DELETES", "EQUALITY_DELETES"]
				},
				"default": "DATA"
			},
			{
				"name": "sequence_number",
				"type": "long"
			},
			{
				"name": "min_sequence_number",
				"type": "long"
			},
			{
				"name": "added_snapshot_id",
				"type": "long"
			},
			{
				"name": "added_data_files_count",
				"type": ["null", "int"],
				"default": null
			},
			{
				"name": "existing_data_files_count",
				"type": ["null", "int"],
				"default": null
			},
			{
				"name": "deleted_data_files_count",
				"type": ["null", "int"],
				"default": null
			},
			{
				"name": "added_rows_count",
				"type": ["null", "long"],
				"default": null
			},
			{
				"name": "existing_rows_count",
				"type": ["null", "long"],
				"default": null
			},
			{
				"name": "deleted_rows_count",
				"type": ["null", "long"],
				"default": null
			},
			{
				"name": "partitions",
				"type": ["null", {
					"type": "array",
					"items": {
						"type": "record",
						"name": "field_summary",
						"fields": [
							{
								"name": "contains_null",
								"type": "boolean"
							},
							{
								"name": "contains_nan",
								"type": ["null", "boolean"],
								"default": null
							},
							{
								"name": "lower_bound",
								"type": ["null", "bytes"],
								"default": null
							},
							{
								"name": "upper_bound",
								"type": ["null", "bytes"],
								"default": null
							}
						]
					}
				}],
				"default": null
			},
			{
				"name": "key_metadata",
				"type": ["null", "bytes"],
				"default": null
			}
		]
	}`

	manifestSchema = `{
		"type": "record",
		"name": "manifest_entry",
		"fields": [
			{
				"name": "status",
				"type": "int"
			},
			{
				"name": "snapshot_id",
				"type": ["null", "long"],
				"default": null
			},
			{
				"name": "data_file",
				"type": {
					"type": "record",
					"name": "data_file",
					"fields": [
						{
							"name": "content",
							"type": {
								"type": "enum",
								"name": "content_type",
								"symbols": ["DATA", "POSITION_DELETES", "EQUALITY_DELETES"]
							},
							"default": "DATA"
						},
						{
							"name": "file_path",
							"type": "string"
						},
						{
							"name": "file_format",
							"type": "string"
						},
						{
							"name": "partition",
							"type": {
								"type": "map",
								"values": "string"
							}
						},
						{
							"name": "record_count",
							"type": "long"
						},
						{
							"name": "file_size_in_bytes",
							"type": "long"
						},
						{
							"name": "column_sizes",
							"type": ["null", {
								"type": "map",
								"values": "long"
							}],
							"default": null
						},
						{
							"name": "value_counts",
							"type": ["null", {
								"type": "map",
								"values": "long"
							}],
							"default": null
						},
						{
							"name": "null_value_counts",
							"type": ["null", {
								"type": "map",
								"values": "long"
							}],
							"default": null
						},
						{
							"name": "nan_value_counts",
							"type": ["null", {
								"type": "map",
								"values": "long"
							}],
							"default": null
						},
						{
							"name": "lower_bounds",
							"type": ["null", {
								"type": "map",
								"values": "bytes"
							}],
							"default": null
						},
						{
							"name": "upper_bounds",
							"type": ["null", {
								"type": "map",
								"values": "bytes"
							}],
							"default": null
						},
						{
							"name": "key_metadata",
							"type": ["null", "bytes"],
							"default": null
						},
						{
							"name": "split_offsets",
							"type": ["null", {
								"type": "array",
								"items": "long"
							}],
							"default": null
						},
						{
							"name": "equality_ids",
							"type": ["null", {
								"type": "array",
								"items": "int"
							}],
							"default": null
						},
						{
							"name": "sort_order_id",
							"type": ["null", "int"],
							"default": null
						}
					]
				}
			}
		]
	}`
)

func main() {
	// Test manifest list schema
	fmt.Println("Testing manifest list schema...")
	_, err := avro.Parse(manifestListSchema)
	if err != nil {
		fmt.Printf("❌ Manifest list schema error: %v\n", err)
		return
	} else {
		fmt.Println("✅ Manifest list schema is valid")
	}

	// Test manifest schema
	fmt.Println("Testing manifest schema...")
	_, err = avro.Parse(manifestSchema)
	if err != nil {
		fmt.Printf("❌ Manifest schema error: %v\n", err)
		return
	} else {
		fmt.Println("✅ Manifest schema is valid")
	}

	fmt.Println("\n🎉 Both schemas are syntactically valid Avro schemas!")
}

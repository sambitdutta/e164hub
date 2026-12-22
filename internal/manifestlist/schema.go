package manifestlist

const (
	manifestListSchema = `{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {
                "name": "manifest_path",
                "type": "string",
                "doc": "Location of the manifest file",
                "field-id": 500
            },
            {
                "name": "manifest_length",
                "type": "long",
                "doc": "Length of the manifest file in bytes",
                "field-id": 501
            },
            {
                "name": "partition_spec_id",
                "type": "int",
                "doc": "ID of a partition spec used to write the manifest",
                "field-id": 502
            },
            {
                "name": "content",
                "type": "int",
                "doc": "Type of content stored by the data files: 0=data, 1=deletes",
                "field-id": 517
            },
            {
                "name": "sequence_number",
                "type": "long",
                "doc": "Sequence number when the manifest was added",
                "field-id": 515
            },
            {
                "name": "min_sequence_number",
                "type": "long",
                "doc": "Lowest data sequence number of any file in the manifest",
                "field-id": 516
            },
            {
                "name": "added_snapshot_id",
                "type": "long",
                "doc": "ID of the snapshot that added the manifest",
                "field-id": 503
            },
            {
                "name": "added_data_files_count",
                "type": ["null", "int"],
                "doc": "Number of entries in the manifest that have status ADDED",
                "default": null,
                "field-id": 504
            },
            {
                "name": "existing_data_files_count",
                "type": ["null", "int"],
                "doc": "Number of entries in the manifest that have status EXISTING",
                "default": null,
                "field-id": 505
            },
            {
                "name": "deleted_data_files_count",
                "type": ["null", "int"],
                "doc": "Number of entries in the manifest that have status DELETED",
                "default": null,
                "field-id": 506
            },
            {
                "name": "added_rows_count",
                "type": ["null", "long"],
                "doc": "Number of rows in all files of the manifest that have status ADDED",
                "default": null,
                "field-id": 512
            },
            {
                "name": "existing_rows_count",
                "type": ["null", "long"],
                "doc": "Number of rows in all files of the manifest that have status EXISTING",
                "default": null,
                "field-id": 513
            },
            {
                "name": "deleted_rows_count",
                "type": ["null", "long"],
                "doc": "Number of rows in all files of the manifest that have status DELETED",
                "default": null,
                "field-id": 514
            },
            {
                "name": "partitions",
                "type": ["null", {
                    "type": "array",
                    "items": {
                        "type": "record",
                        "name": "r508",
                        "fields": [
                            {
                                "name": "contains_null",
                                "type": "boolean",
                                "doc": "True if any file has a null partition value",
                                "field-id": 509
                            },
                            {
                                "name": "contains_nan",
                                "type": ["null", "boolean"],
                                "doc": "True if any file has a nan partition value",
                                "default": null,
                                "field-id": 518
                            },
                            {
                                "name": "lower_bound",
                                "type": ["null", "bytes"],
                                "doc": "Partition lower bound for all files",
                                "default": null,
                                "field-id": 510
                            },
                            {
                                "name": "upper_bound",
                                "type": ["null", "bytes"],
                                "doc": "Partition upper bound for all files",
                                "default": null,
                                "field-id": 511
                            }
                        ]
                    },
                    "element-id": 508
                }],
                "doc": "Summary for each partition",
                "default": null,
                "field-id": 507
            },
            {
                "name": "key_metadata",
                "type": ["null", "bytes"],
                "doc": "Encryption key metadata blob",
                "default": null,
                "field-id": 519
            }
        ]
    }`
)

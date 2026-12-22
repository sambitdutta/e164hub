package manifestfile

const (
	manifestSchema = `{
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {
                "name": "status",
                "type": "int",
                "field-id": 0
            },
            {
                "name": "snapshot_id",
                "type": ["null", "long"],
                "default": null,
                "field-id": 1
            },
            {
                "name": "sequence_number",
                "type": ["null", "long"],
                "default": null,
                "field-id": 3
            },
            {
                "name": "file_sequence_number",
                "type": ["null", "long"],
                "default": null,
                "field-id": 4
            },
            {
                "name": "data_file",
                "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {
                            "name": "content",
                            "type": "int",
                            "field-id": 134
                        },
                        {
                            "name": "file_path",
                            "type": "string",
                            "field-id": 100
                        },
                        {
                            "name": "file_format",
                            "type": "string",
                            "field-id": 101
                        },
                        {
                            "name": "partition",
                            "type": {
                                "type": "record",
                                "name": "r102",
                                "fields": []
                            },
                            "field-id": 102
                        },
                        {
                            "name": "record_count",
                            "type": "long",
                            "field-id": 103
                        },
                        {
                            "name": "file_size_in_bytes",
                            "type": "long",
                            "field-id": 104
                        },
                        {
                            "name": "column_sizes",
                            "type": ["null", {
                                "type": "map",
                                "values": "long",
                                "key-id": 117,
                                "value-id": 118
                            }],
                            "default": null,
                            "field-id": 108
                        },
                        {
                            "name": "value_counts",
                            "type": ["null", {
                                "type": "map",
                                "values": "long",
                                "key-id": 119,
                                "value-id": 120
                            }],
                            "default": null,
                            "field-id": 109
                        },
                        {
                            "name": "null_value_counts",
                            "type": ["null", {
                                "type": "map",
                                "values": "long",
                                "key-id": 121,
                                "value-id": 122
                            }],
                            "default": null,
                            "field-id": 110
                        },
                        {
                            "name": "nan_value_counts",
                            "type": ["null", {
                                "type": "map",
                                "values": "long",
                                "key-id": 138,
                                "value-id": 139
                            }],
                            "default": null,
                            "field-id": 137
                        },
                        {
                            "name": "lower_bounds",
                            "type": ["null", {
                                "type": "map",
                                "values": "bytes",
                                "key-id": 126,
                                "value-id": 127
                            }],
                            "default": null,
                            "field-id": 125
                        },
                        {
                            "name": "upper_bounds",
                            "type": ["null", {
                                "type": "map",
                                "values": "bytes",
                                "key-id": 129,
                                "value-id": 130
                            }],
                            "default": null,
                            "field-id": 128
                        },
                        {
                            "name": "key_metadata",
                            "type": ["null", "bytes"],
                            "default": null,
                            "field-id": 131
                        },
                        {
                            "name": "split_offsets",
                            "type": ["null", {
                                "type": "array",
                                "items": "long",
                                "element-id": 133
                            }],
                            "default": null,
                            "field-id": 132
                        },
                        {
                            "name": "equality_ids",
                            "type": ["null", {
                                "type": "array",
                                "items": "int",
                                "element-id": 136
                            }],
                            "default": null,
                            "field-id": 135
                        },
                        {
                            "name": "sort_order_id",
                            "type": ["null", "int"],
                            "default": null,
                            "field-id": 140
                        }
                    ]
                },
                "field-id": 2
            }
        ]
    }`
)

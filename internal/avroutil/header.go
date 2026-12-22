package avroutil

import (
	"encoding/json"
	"io"

	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"
)

const (
	HeaderMetaSchemaKey = "avro.schema"
	HeaderMetaCodecKey  = "avro.codec"
)

var HeaderMagicBytes = [4]byte{'O', 'b', 'j', 1}

type ocfHeader struct {
	schema           avro.Schema
	syncMarker       [16]byte
	meta             map[string][]byte
	compressionCodec ocf.CodecName
}

func NewOcfHeader(schema avro.Schema, syncMarker [16]byte) (*ocfHeader, error) {
	header := &ocfHeader{
		schema:           schema,
		meta:             make(map[string][]byte),
		syncMarker:       syncMarker,
		compressionCodec: ocf.Deflate,
	}
	schemaBytes, err := json.Marshal(schema)
	if err != nil {
		return nil, err
	}

	header.meta[HeaderMetaSchemaKey] = schemaBytes
	header.meta[HeaderMetaCodecKey] = []byte(ocf.Deflate)

	return header, nil
}

func (h *ocfHeader) WriteTo(w io.Writer) (int64, error) {
	encoder := avro.NewWriter(w, 512)
	encoder.WriteVal(ocf.HeaderSchema, ocf.Header{
		Magic: HeaderMagicBytes,
		Meta:  h.meta,
		Sync:  h.syncMarker,
	})
	bufferedBytes := encoder.Buffered()
	if err := encoder.Flush(); err != nil {
		return 0, err
	}

	return int64(bufferedBytes), nil
}

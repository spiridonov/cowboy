package loki

import (
	"bytes"
	"fmt"
	"io"
	"mime"
	"net/http"
	"unsafe"

	"github.com/golang/snappy"

	"github.com/grafana/loki/v3/pkg/logproto"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

// isProtobufPush says whether a push is in Loki's native format: its Content-Type is application/x-protobuf, or it says it is snappy
// (xk6-loki and some clients send both headers, some only one). Everything else is read as JSON.
func isProtobufPush(r *http.Request) bool {
	if r.Header.Get("Content-Encoding") == "snappy" {
		return true
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/x-protobuf"
}

// decodeProtobufPush reads a push in Loki's native format: a logproto.PushRequest, protobuf encoded, compressed in one block of snappy
// (the raw block format, not the framing one). The structured metadata of an entry is kept, packed (package structmeta).
func decodeProtobufPush(body io.Reader, contentLength int64) ([]distributor.Stream, error) {
	compressed, err := readPushBody(body, contentLength)
	if err != nil {
		return nil, fmt.Errorf("bad push body: %w", err)
	}
	// the block says how big it is when decoded: a small one that claims a huge size is refused before anything is allocated for it
	size, err := snappy.DecodedLen(compressed)
	if err != nil {
		return nil, fmt.Errorf("bad push body: not snappy: %w", err)
	}
	if size > maxPushBody {
		return nil, fmt.Errorf("bad push body: %d bytes once decoded, the limit is %d", size, maxPushBody)
	}
	raw, err := snappy.Decode(nil, compressed)
	if err != nil {
		return nil, fmt.Errorf("bad push body: not snappy: %w", err)
	}
	// the lines and the labels of the streams are views of raw, which stays alive as long as they are used
	return parsePush(raw)
}

// readPushBody reads the whole body, which the caller has limited, into a buffer of the size the request says it has.
func readPushBody(body io.Reader, contentLength int64) ([]byte, error) {
	size := int64(512) // a bit for a body that says nothing about its size
	if contentLength > 0 && contentLength <= maxPushBody {
		size = contentLength + 512
	}
	buf := bytes.NewBuffer(make([]byte, 0, size))
	if _, err := buf.ReadFrom(body); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// The most structured metadata an entry may carry, which are Loki's defaults: 128 pairs, 64 KiB of names and values, a name of at most
// 1024 bytes. The names must not be empty.
const (
	maxMetaPairs     = 128
	maxMetaBytes     = 64 << 10
	maxMetaNameBytes = 1024
)

// A LabelAdapter and a structmeta.Pair must stay the same two strings, or the conversion in decodeProtobufPush reads the wrong memory.
var _ = [1]struct{}{}[unsafe.Sizeof(logproto.LabelAdapter{})-unsafe.Sizeof(structmeta.Pair{})]

// checkMeta refuses the structured metadata of an entry that is over the limits or has a name that is empty.
func checkMeta(ps []structmeta.Pair) error {
	if len(ps) > maxMetaPairs {
		return fmt.Errorf("an entry has %d structured metadata pairs, the limit is %d", len(ps), maxMetaPairs)
	}
	if n := structmeta.Size(ps); n > maxMetaBytes {
		return fmt.Errorf("an entry has %d bytes of structured metadata, the limit is %d", n, maxMetaBytes)
	}
	for _, p := range ps {
		if p.Name == "" || len(p.Name) > maxMetaNameBytes {
			return fmt.Errorf("a structured metadata name must be 1 to %d bytes", maxMetaNameBytes)
		}
	}
	return nil
}

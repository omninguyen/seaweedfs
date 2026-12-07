package putrows

import (
	"bufio"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/golang/snappy"
)

var avroMagic = []byte{'O', 'b', 'j', 1}

// AvroOptions describe the body an Avro payload came in.
type AvroOptions struct {
	// Compressed is a body the HTTP layer unzipped: its file must not use a
	// codec of its own, a payload being compressed once.
	Compressed bool
	// MaxDecodedBytes bounds the data the file's blocks hold once its codec
	// decompressed them; 0 is no limit.
	MaxDecodedBytes int64
}

// ReadAvro reads the rows of body, one Avro object container file, into
// records of the table's columns, one per partition, as Read does JSON rows.
// The file has its writer schema in its header, the codec null, deflate or
// snappy, at least one row and a row in every data block, and nothing after
// it, another file included. Its fields map to the table's columns by
// field-id, else iceberg-field-name, else name; a field that matches no
// column is refused, and a column no field fills takes its write-default, or
// null. A union is "null" and one type; date, time, timestamp, decimal and
// uuid columns take their logical types only. Errors are Read's: a
// *FormatError, *SchemaError or *LimitError, or how reading body failed, as
// it is.
func (v *Validator) ReadAvro(body io.Reader, mem memory.Allocator, limits Limits, opts AvroOptions) ([]Batch, error) {
	r := bufio.NewReaderSize(body, 64<<10)
	header, err := readAvroHeader(r)
	if err != nil {
		return nil, err
	}
	if opts.Compressed && header.codec != "null" {
		return nil, &FormatError{Reason: fmt.Sprintf("the Avro file uses codec %s in a gzip body: compress a payload once, with the codec and an identity body, or with gzip and codec null", header.codec)}
	}
	writer, err := parseAvroSchema(header.schema)
	if err != nil {
		return nil, &FormatError{Reason: err.Error()}
	}
	if writer.kind != avroRecord {
		return nil, &FormatError{Reason: "the writer schema is " + writer.String() + ", not a record of the row's fields"}
	}
	plan, err := compileAvroRecord(writer, v.root, "", 0, false)
	if err != nil {
		return nil, &SchemaError{Reason: "the writer schema does not fit the table: " + err.Error()}
	}
	free := int64(maxFreeAvroItems)
	return v.collect(mem, limits, func(add func(row int, values []any) error) error {
		return eachAvroBlock(r, header, opts.MaxDecodedBytes, func(block []byte, count int64, firstRow int) error {
			ar := &avroReader{buf: block, row: firstRow, free: &free}
			for i := int64(0); i < count; i++ {
				ar.values = 0 // the budget is a row's
				values, err := plan.decode(ar, "")
				if err != nil {
					return err
				}
				if err := add(ar.row, values.([]any)); err != nil {
					return err
				}
				ar.row++
			}
			if ar.pos != len(block) {
				return &FormatError{Row: ar.row - 1, Reason: fmt.Sprintf("the data block holds %d bytes past its %d rows", len(block)-ar.pos, count)}
			}
			return nil
		})
	})
}

type avroHeader struct {
	schema []byte
	codec  string
	sync   [16]byte
}

// errAvroEncoding is a varint or a length of the file header or a block
// frame that no file holds.
var errAvroEncoding = errors.New("invalid Avro encoding")

// cutShort is the error of a read of the file that came short: the payload
// ending early, or how the body failed, which comes back as it is (a gzip
// body that does not unzip, one over the limit).
func cutShort(err error, row int, reason string) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, errAvroEncoding) {
		return &FormatError{Row: row, Reason: reason}
	}
	return err
}

// readAvroHeader reads the magic, the metadata and the sync marker.
func readAvroHeader(r *bufio.Reader) (*avroHeader, error) {
	magic, err := r.Peek(4)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	switch {
	case len(magic) == 0:
		return nil, &FormatError{Reason: "the payload has no rows"}
	case len(magic) >= 2 && magic[0] == 0xC3 && magic[1] == 0x01:
		return nil, &FormatError{Reason: "the payload is Avro single-object encoding: send an object container file"}
	case len(magic) >= 1 && magic[0] == 0:
		return nil, &FormatError{Reason: "the payload looks like the Confluent wire format: send an object container file"}
	case !bytes.Equal(magic, avroMagic):
		return nil, &FormatError{Reason: "the payload is not an Avro object container file"}
	}
	r.Discard(4)
	h := &avroHeader{codec: "null"}
	meta := map[string][]byte{}
	entries := int64(0)
	for {
		n, err := readAvroLong(r)
		if err != nil {
			return nil, cutShort(err, 0, "the file header is cut short")
		}
		if n == 0 {
			break
		}
		if n == math.MinInt64 {
			return nil, &FormatError{Reason: "the file header claims too many metadata entries"}
		}
		if n < 0 {
			if _, err := readAvroLong(r); err != nil { // the block's byte size
				return nil, cutShort(err, 0, "the file header is cut short")
			}
			n = -n
		}
		if entries += n; entries > 1<<16 {
			return nil, &FormatError{Reason: "the file header holds too many metadata entries"}
		}
		for ; n > 0; n-- {
			key, err := readAvroBytes(r, 1<<20)
			if err != nil {
				return nil, cutShort(err, 0, "the file header is cut short")
			}
			value, err := readAvroBytes(r, 1<<20)
			if err != nil {
				return nil, cutShort(err, 0, "the file header is cut short")
			}
			meta[string(key)] = value
		}
	}
	if _, err := io.ReadFull(r, h.sync[:]); err != nil {
		return nil, cutShort(err, 0, "the file header is cut short")
	}
	if h.schema = meta["avro.schema"]; len(h.schema) == 0 {
		return nil, &FormatError{Reason: "the file header has no writer schema"}
	}
	if codec, ok := meta["avro.codec"]; ok && len(codec) > 0 {
		h.codec = string(codec)
	}
	switch h.codec {
	case "null", "deflate", "snappy":
	default:
		return nil, &FormatError{Reason: fmt.Sprintf("the file uses codec %q: use null, deflate or snappy", h.codec)}
	}
	return h, nil
}

// eachAvroBlock calls fn with every data block of the file, decompressed:
// its bytes, its row count and the number of its first row. maxDecoded,
// when positive, bounds the decompressed bytes of all blocks.
func eachAvroBlock(r *bufio.Reader, h *avroHeader, maxDecoded int64, fn func(block []byte, count int64, firstRow int) error) error {
	row, decoded := 1, int64(0)
	for {
		next, err := r.Peek(4)
		if len(next) == 0 {
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			if row == 1 {
				return &FormatError{Reason: "the payload has no rows"}
			}
			return nil
		}
		if bytes.Equal(next, avroMagic) {
			return &FormatError{Row: row, Reason: "the payload holds more than one Avro file: send one per request"}
		}
		count, err := readAvroLong(r)
		if err != nil {
			return cutShort(err, row, "a data block is cut short")
		}
		size, err := readAvroLong(r)
		if err != nil {
			return cutShort(err, row, "a data block is cut short")
		}
		switch {
		case count == 0:
			return &FormatError{Row: row, Reason: "a data block holds no rows"}
		case count < 0 || size < 0 || count > math.MaxInt32:
			return &FormatError{Row: row, Reason: fmt.Sprintf("a data block claims %d rows in %d bytes", count, size)}
		case maxDecoded > 0 && h.codec == "null" && size > maxDecoded-decoded,
			// a codec checks what it decodes; this only bounds what is read
			maxDecoded > 0 && size > maxDecoded+maxDecoded/4+64:
			return &LimitError{Reason: fmt.Sprintf("the data decoded from the payload is larger than %d bytes", maxDecoded)}
		}
		data, err := readFull(r, size)
		if err != nil {
			return cutShort(err, row, "a data block is cut short")
		}
		var sync [16]byte
		if _, err := io.ReadFull(r, sync[:]); err != nil {
			return cutShort(err, row, "a data block does not end with the file's sync marker")
		}
		if sync != h.sync {
			return &FormatError{Row: row, Reason: "a data block does not end with the file's sync marker"}
		}
		block, err := decompressAvroBlock(h.codec, data, maxDecoded-decoded, maxDecoded > 0)
		if err != nil {
			var limitErr *LimitError
			if errors.As(err, &limitErr) {
				return err
			}
			return &FormatError{Row: row, Reason: fmt.Sprintf("a %s data block does not decompress: %v", h.codec, err)}
		}
		decoded += int64(len(block))
		if err := fn(block, count, row); err != nil {
			return err
		}
		row += int(count)
	}
}

// decompressAvroBlock undoes the file's codec on one block, refusing to
// expand past budget when bounded.
func decompressAvroBlock(codec string, data []byte, budget int64, bounded bool) ([]byte, error) {
	tooLarge := func() error {
		return &LimitError{Reason: "the data decoded from the payload is larger than the limit"}
	}
	switch codec {
	case "deflate":
		var reader io.Reader = flate.NewReader(bytes.NewReader(data))
		if bounded {
			reader = io.LimitReader(reader, budget+1)
		}
		out, err := io.ReadAll(reader)
		if err != nil {
			return nil, err
		}
		if bounded && int64(len(out)) > budget {
			return nil, tooLarge()
		}
		return out, nil
	case "snappy":
		if len(data) < 4 {
			return nil, errors.New("no checksum")
		}
		payload, sum := data[:len(data)-4], binary.BigEndian.Uint32(data[len(data)-4:])
		n, err := snappy.DecodedLen(payload)
		if err != nil {
			return nil, err
		}
		if bounded && int64(n) > budget {
			return nil, tooLarge()
		}
		out, err := snappy.Decode(nil, payload)
		if err != nil {
			return nil, err
		}
		if crc32.ChecksumIEEE(out) != sum {
			return nil, errors.New("the checksum does not match")
		}
		return out, nil
	}
	return data, nil
}

func readAvroLong(r *bufio.Reader) (int64, error) {
	var u uint64
	for shift := uint(0); shift < 64; shift += 7 {
		b, err := r.ReadByte()
		if err != nil {
			return 0, err
		}
		if shift == 63 && b > 1 {
			return 0, fmt.Errorf("%w: a varint overflows 64 bits", errAvroEncoding)
		}
		u |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return int64(u>>1) ^ -int64(u&1), nil
		}
	}
	return 0, fmt.Errorf("%w: a varint runs past 10 bytes", errAvroEncoding)
}

func readAvroBytes(r *bufio.Reader, max int64) ([]byte, error) {
	n, err := readAvroLong(r)
	if err != nil {
		return nil, err
	}
	if n < 0 || n > max {
		return nil, fmt.Errorf("%w: a length of %d", errAvroEncoding, n)
	}
	return readFull(r, n)
}

// readFull reads n bytes, growing its buffer as they come rather than
// trusting n, which a short payload can claim to be large.
func readFull(r io.Reader, n int64) ([]byte, error) {
	if n <= 64<<10 {
		b := make([]byte, n)
		_, err := io.ReadFull(r, b)
		return b, err
	}
	var buf bytes.Buffer
	got, err := io.CopyN(&buf, r, n)
	if err == nil && got < n {
		err = io.ErrUnexpectedEOF
	}
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return buf.Bytes(), err
}

package putrows

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"unicode/utf8"
)

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// eachRow calls fn with every row of a PutRows JSON payload, numbered from 1,
// after checking the framing AWS defines: UTF-8 without a byte order mark,
// rows separated by a line feed and never a carriage return, at least one
// row, no blank line, at most one line feed at the end, and no whitespace at
// the start or end of a row, which is a JSON object.
func eachRow(body io.Reader, fn func(row int, line []byte) error) error {
	r := bufio.NewReaderSize(body, 64<<10)
	row := 0
	for {
		line, err := r.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		ended := errors.Is(err, io.EOF)
		if len(line) == 0 {
			if row == 0 {
				return &FormatError{Reason: "the payload has no rows"}
			}
			return nil
		}
		row++
		if line[len(line)-1] == '\n' {
			line = line[:len(line)-1]
		}
		if row == 1 && bytes.HasPrefix(line, utf8BOM) {
			return &FormatError{Row: row, Reason: "the payload starts with a byte order mark"}
		}
		if err := checkRow(line); err != nil {
			err.Row = row
			return err
		}
		if err := fn(row, line); err != nil {
			return err
		}
		if ended {
			return nil
		}
	}
}

// checkRow checks the framing of one row, its line feed removed.
func checkRow(line []byte) *FormatError {
	switch {
	case len(line) == 0:
		return &FormatError{Reason: "blank line"}
	case bytes.IndexByte(line, '\r') >= 0:
		return &FormatError{Reason: "carriage return: rows are separated by a line feed alone"}
	case !utf8.Valid(line):
		return &FormatError{Reason: "the row is not valid UTF-8"}
	case isSpace(line[0]) || isSpace(line[len(line)-1]):
		return &FormatError{Reason: "whitespace at the start or end of the row"}
	case line[0] != '{' || line[len(line)-1] != '}':
		return &FormatError{Reason: "the row is not a JSON object"}
	}
	return nil
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

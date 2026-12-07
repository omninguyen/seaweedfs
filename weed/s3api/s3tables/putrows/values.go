package putrows

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/google/uuid"
)

// maxExactLong is the largest long PutRows takes in a form a JSON parser may
// read as a double, with a fraction or an exponent: 2^53 - 1.
const maxExactLong = 1<<53 - 1

// numberText splits a JSON number (RFC 8259) into its sign, integer digits,
// fraction digits and exponent. A string holding a number is held to the same
// grammar, so it takes no leading zero and no leading '+'.
func numberText(s string) (negative bool, integer, fraction string, exponent int, err error) {
	rest := s
	if strings.HasPrefix(rest, "-") {
		negative, rest = true, rest[1:]
	}
	i := 0
	for i < len(rest) && isDigit(rest[i]) {
		i++
	}
	integer, rest = rest[:i], rest[i:]
	if integer == "" || (len(integer) > 1 && integer[0] == '0') {
		return false, "", "", 0, fmt.Errorf("%q is not a JSON number", s)
	}
	if strings.HasPrefix(rest, ".") {
		j := 1
		for j < len(rest) && isDigit(rest[j]) {
			j++
		}
		if j == 1 {
			return false, "", "", 0, fmt.Errorf("%q is not a JSON number", s)
		}
		fraction, rest = rest[1:j], rest[j:]
	}
	if rest != "" {
		if rest[0] != 'e' && rest[0] != 'E' {
			return false, "", "", 0, fmt.Errorf("%q is not a JSON number", s)
		}
		e, convErr := strconv.Atoi(strings.TrimPrefix(rest[1:], "+"))
		if convErr != nil || rest[1:] == "" || strings.HasPrefix(rest[1:], "+-") {
			return false, "", "", 0, fmt.Errorf("%q is not a JSON number", s)
		}
		exponent = e
	}
	return negative, integer, fraction, exponent, nil
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// exactNumber is the value of a JSON number as an exact fraction.
func exactNumber(s string) (*big.Rat, bool, error) {
	negative, integer, fraction, exponent, err := numberText(s)
	if err != nil {
		return nil, false, err
	}
	if exponent > 400 || exponent < -400 {
		return nil, false, fmt.Errorf("%s is out of range", s)
	}
	digits, ok := new(big.Int).SetString(integer+fraction, 10)
	if !ok {
		return nil, false, fmt.Errorf("%q is not a JSON number", s)
	}
	r := new(big.Rat).SetInt(digits)
	scale := exponent - len(fraction)
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(abs(scale))), nil)
	if scale >= 0 {
		r.Mul(r, new(big.Rat).SetInt(pow))
	} else {
		r.Quo(r, new(big.Rat).SetInt(pow))
	}
	if negative {
		r.Neg(r)
	}
	return r, negative, nil
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

// parseInteger reads an int (bits 32) or long (bits 64) from the text of a
// JSON number or a string. A fraction or an exponent is taken only for a whole
// number, and for a long only up to 2^53 - 1 in magnitude; -0 is refused.
func parseInteger(s string, bits int) (int64, error) {
	if plain := !strings.ContainsAny(s, ".eE"); plain && len(s) < 19 {
		// a plain integer of at most 18 digits fits an int64: skip the exact
		// arithmetic, after the same grammar check
		if _, _, _, _, err := numberText(s); err != nil {
			return 0, err
		}
		if s == "-0" {
			return 0, errors.New("-0 is not an integer value")
		}
		v, _ := strconv.ParseInt(s, 10, 64)
		if bits == 32 && (v < math.MinInt32 || v > math.MaxInt32) {
			return 0, fmt.Errorf("%s is out of range for an int", s)
		}
		return v, nil
	}
	r, negative, err := exactNumber(s)
	if err != nil {
		return 0, err
	}
	if negative && r.Sign() == 0 {
		return 0, errors.New("-0 is not an integer value")
	}
	if !r.IsInt() {
		return 0, fmt.Errorf("%s is not a whole number", s)
	}
	n := r.Num()
	if !n.IsInt64() {
		return 0, fmt.Errorf("%s is out of range", s)
	}
	v := n.Int64()
	plain := !strings.ContainsAny(s, ".eE")
	switch {
	case bits == 32 && (v < math.MinInt32 || v > math.MaxInt32):
		return 0, fmt.Errorf("%s is out of range for an int", s)
	case bits == 64 && !plain && (v > maxExactLong || v < -maxExactLong):
		return 0, fmt.Errorf("%s has a fraction or an exponent and is beyond 2^53 - 1: write it as a plain integer", s)
	}
	return v, nil
}

// parseFloat reads a float (bits 32) or double (bits 64) from the text of a
// JSON number or a string: a number, or "NaN", "Infinity", "-Infinity".
func parseFloat(s string, bits int, fromString bool) (float64, error) {
	if fromString {
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
	}
	if _, _, _, _, err := numberText(s); err != nil {
		return 0, err
	}
	v, err := strconv.ParseFloat(s, bits)
	if err != nil {
		return 0, fmt.Errorf("%s is out of range", s)
	}
	return v, nil
}

// parseDecimal reads a decimal(precision, scale) from the exact text of a JSON
// number or a string; fraction digits past the scale are taken only when they
// are zero.
func parseDecimal(s string, precision, scale int) (decimal128.Num, error) {
	r, _, err := exactNumber(s)
	if err != nil {
		return decimal128.Num{}, err
	}
	unscaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)))
	if !unscaled.IsInt() {
		return decimal128.Num{}, fmt.Errorf("%s has more than %d fraction digits", s, scale)
	}
	n := unscaled.Num()
	if digits := len(new(big.Int).Abs(n).String()); n.Sign() != 0 && digits > precision {
		return decimal128.Num{}, fmt.Errorf("%s has more than %d digits", s, precision)
	}
	return decimal128.FromBigInt(n), nil
}

// parseDate reads "YYYY-MM-DD", a year from 0000 to 9999 and a day that
// exists in the proleptic Gregorian calendar, as days since 1970-01-01.
func parseDate(s string) (arrow.Date32, error) {
	t, err := civilDate(s)
	if err != nil {
		return 0, err
	}
	return arrow.Date32(t.Unix() / 86400), nil
}

func civilDate(s string) (time.Time, error) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' || !allDigits(s[:4]) || !allDigits(s[5:7]) || !allDigits(s[8:]) {
		return time.Time{}, fmt.Errorf("%q is not a date in the form YYYY-MM-DD", s)
	}
	year, _ := strconv.Atoi(s[:4])
	month, _ := strconv.Atoi(s[5:7])
	day, _ := strconv.Atoi(s[8:])
	t := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
	if month < 1 || month > 12 || t.Day() != day {
		return time.Time{}, fmt.Errorf("%q is not a day of the calendar", s)
	}
	return t, nil
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isDigit(s[i]) {
			return false
		}
	}
	return true
}

// parseTime reads "HH:MM:SS" with up to 6 fraction digits as microseconds
// since midnight.
func parseTime(s string) (arrow.Time64, error) {
	us, err := clockMicros(s)
	if err != nil {
		return 0, err
	}
	return arrow.Time64(us), nil
}

func clockMicros(s string) (int64, error) {
	clock, fraction, hasFraction := strings.Cut(s, ".")
	if len(clock) != 8 || clock[2] != ':' || clock[5] != ':' || !allDigits(clock[:2]) || !allDigits(clock[3:5]) || !allDigits(clock[6:]) {
		return 0, fmt.Errorf("%q is not a time in the form HH:MM:SS", s)
	}
	h, _ := strconv.Atoi(clock[:2])
	m, _ := strconv.Atoi(clock[3:5])
	sec, _ := strconv.Atoi(clock[6:])
	if h > 23 || m > 59 || sec > 59 {
		return 0, fmt.Errorf("%q is not a time of day", s)
	}
	us := int64(h*3600+m*60+sec) * 1_000_000
	if hasFraction {
		if fraction == "" || len(fraction) > 6 || !allDigits(fraction) {
			return 0, fmt.Errorf("%q has a fraction of other than 1 to 6 digits", s)
		}
		f, _ := strconv.Atoi(fraction + strings.Repeat("0", 6-len(fraction)))
		us += int64(f)
	}
	return us, nil
}

// parseTimestamp reads "<date>T<time>" as microseconds since the epoch. With
// zone, the time is followed by Z or a UTC offset (+HH:MM or -HH:MM) and is
// converted to UTC; without, it has no zone.
func parseTimestamp(s string, zone bool) (arrow.Timestamp, error) {
	day, clock, ok := strings.Cut(s, "T")
	if !ok {
		return 0, fmt.Errorf("%q is not a timestamp in the form <date>T<time>", s)
	}
	offset := 0
	if zone {
		switch {
		case strings.HasSuffix(clock, "Z"):
			clock = clock[:len(clock)-1]
		case len(clock) > 6 && (clock[len(clock)-6] == '+' || clock[len(clock)-6] == '-'):
			o := clock[len(clock)-6:]
			if o[3] != ':' || !allDigits(o[1:3]) || !allDigits(o[4:]) {
				return 0, fmt.Errorf("%q has an offset not in the form +HH:MM", s)
			}
			h, _ := strconv.Atoi(o[1:3])
			m, _ := strconv.Atoi(o[4:])
			if h > 23 || m > 59 {
				return 0, fmt.Errorf("%q has an offset beyond 23:59", s)
			}
			offset = (h*60 + m) * 60
			if o[0] == '-' {
				offset = -offset
			}
			clock = clock[:len(clock)-6]
		default:
			return 0, fmt.Errorf("%q has no zone: end it with Z or a UTC offset", s)
		}
	} else if strings.ContainsAny(clock, "Z+-") {
		return 0, fmt.Errorf("%q has a zone, which a timestamp without time zone does not take", s)
	}
	t, err := civilDate(day)
	if err != nil {
		return 0, fmt.Errorf("%q: %w", s, err)
	}
	us, err := clockMicros(clock)
	if err != nil {
		return 0, fmt.Errorf("%q: %w", s, err)
	}
	return arrow.Timestamp(t.Unix()*1_000_000 + us - int64(offset)*1_000_000), nil
}

// parseUUID reads the hyphenated form, in either case.
func parseUUID(s string) (uuid.UUID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return uuid.UUID{}, fmt.Errorf("%q is not a UUID in the hyphenated form", s)
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("%q is not a UUID in the hyphenated form", s)
	}
	return u, nil
}

// parseBase64 reads standard base64 with padding; length, when not negative,
// is the number of bytes a fixed column holds.
func parseBase64(s string, length int) ([]byte, error) {
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("%q is not standard base64 with padding", s)
	}
	if length >= 0 && len(b) != length {
		return nil, fmt.Errorf("%q holds %d bytes, the column holds %d", s, len(b), length)
	}
	return b, nil
}

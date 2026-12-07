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
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/google/uuid"
)

// maxExactLong is the largest long PutRows takes in a form a JSON parser may
// read as a double, with a fraction or an exponent: 2^53 - 1.
const maxExactLong = 1<<53 - 1

// maxExponent is where the exponent numberText reads saturates: past it no
// value of any type PutRows writes changes, and the arithmetic on it stays
// within an int on every platform.
const maxExponent = 1 << 30

// numberText splits a JSON number (RFC 8259) into its sign, integer digits,
// fraction digits and exponent, saturated at ±maxExponent. A string holding a
// number is held to the same grammar, so it takes no leading zero and no
// leading '+'.
func numberText(s string) (negative bool, integer, fraction string, exponent int, err error) {
	notNumber := fmt.Errorf("%s is not a JSON number", quoteValue(s))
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
		return false, "", "", 0, notNumber
	}
	if strings.HasPrefix(rest, ".") {
		j := 1
		for j < len(rest) && isDigit(rest[j]) {
			j++
		}
		if j == 1 {
			return false, "", "", 0, notNumber
		}
		fraction, rest = rest[1:j], rest[j:]
	}
	if rest != "" {
		if rest[0] != 'e' && rest[0] != 'E' {
			return false, "", "", 0, notNumber
		}
		digits, expNegative := rest[1:], false
		if digits != "" && (digits[0] == '+' || digits[0] == '-') {
			digits, expNegative = digits[1:], digits[0] == '-'
		}
		if digits == "" || !allDigits(digits) {
			return false, "", "", 0, notNumber
		}
		for k := 0; k < len(digits); k++ {
			exponent = min(exponent*10+int(digits[k]-'0'), maxExponent)
		}
		if expNegative {
			exponent = -exponent
		}
	}
	return negative, integer, fraction, exponent, nil
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// significantDigits is a JSON number as (-1)^negative × digits × 10^exp10,
// digits holding no leading or trailing zero, "" for zero. It takes time
// linear in the text whatever the exponent, so the callers check how many
// digits a value has before they build it.
func significantDigits(s string) (negative bool, digits string, exp10 int, err error) {
	negative, integer, fraction, exponent, err := numberText(s)
	if err != nil {
		return false, "", 0, err
	}
	all := strings.TrimLeft(integer+fraction, "0")
	digits = strings.TrimRight(all, "0")
	if digits == "" {
		return negative, "", 0, nil
	}
	return negative, digits, exponent - len(fraction) + len(all) - len(digits), nil
}

// quoteValue quotes a value for an error message, cut short when long.
func quoteValue(s string) string {
	const max = 64
	if len(s) <= max {
		return strconv.Quote(s)
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strconv.Quote(s[:cut]) + "..."
}

// parseInteger reads an int (bits 32) or long (bits 64) from the text of a
// JSON number or a string. A fraction or an exponent is taken only for a whole
// number, and for a long only up to 2^53 - 1 in magnitude; -0 is refused.
func parseInteger(s string, bits int) (int64, error) {
	negative, digits, exp10, err := significantDigits(s)
	switch {
	case err != nil:
		return 0, err
	case digits == "" && negative:
		return 0, errors.New("-0 is not an integer value")
	case digits == "":
		return 0, nil
	case exp10 < 0:
		return 0, fmt.Errorf("%s is not a whole number", quoteValue(s))
	case len(digits)+exp10 > 19:
		return 0, fmt.Errorf("%s is out of range", quoteValue(s))
	}
	text := digits + strings.Repeat("0", exp10)
	if negative {
		text = "-" + text
	}
	v, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s is out of range", quoteValue(s))
	}
	plain := !strings.ContainsAny(s, ".eE")
	switch {
	case bits == 32 && (v < math.MinInt32 || v > math.MaxInt32):
		return 0, fmt.Errorf("%s is out of range for an int", quoteValue(s))
	case bits == 64 && !plain && (v > maxExactLong || v < -maxExactLong):
		return 0, fmt.Errorf("%s has a fraction or an exponent and is beyond 2^53 - 1: write it as a plain integer", quoteValue(s))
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
		return 0, fmt.Errorf("%s is out of range", quoteValue(s))
	}
	return v, nil
}

// parseDecimal reads a decimal(precision, scale) from the exact text of a JSON
// number or a string; fraction digits past the scale are taken only when they
// are zero.
func parseDecimal(s string, precision, scale int) (decimal128.Num, error) {
	negative, digits, exp10, err := significantDigits(s)
	if err != nil {
		return decimal128.Num{}, err
	}
	if digits == "" {
		return decimal128.Num{}, nil
	}
	// the unscaled value is digits × 10^shift
	shift := exp10 + scale
	if shift < 0 {
		return decimal128.Num{}, fmt.Errorf("%s has more than %d fraction digits", quoteValue(s), scale)
	}
	if len(digits)+shift > precision {
		return decimal128.Num{}, fmt.Errorf("%s has more than %d digits", quoteValue(s), precision)
	}
	text := digits + strings.Repeat("0", shift)
	if negative {
		text = "-" + text
	}
	n, _ := new(big.Int).SetString(text, 10)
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
		return time.Time{}, fmt.Errorf("%s is not a date in the form YYYY-MM-DD", quoteValue(s))
	}
	year, _ := strconv.Atoi(s[:4])
	month, _ := strconv.Atoi(s[5:7])
	day, _ := strconv.Atoi(s[8:])
	t := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
	if month < 1 || month > 12 || t.Day() != day {
		return time.Time{}, fmt.Errorf("%s is not a day of the calendar", quoteValue(s))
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
	ns, err := clockFraction(s, 6)
	return ns / 1000, err
}

// clockFraction reads "HH:MM:SS" and an optional fraction of 1 to digits
// digits as nanoseconds since midnight.
func clockFraction(s string, digits int) (int64, error) {
	clock, fraction, hasFraction := strings.Cut(s, ".")
	if len(clock) != 8 || clock[2] != ':' || clock[5] != ':' || !allDigits(clock[:2]) || !allDigits(clock[3:5]) || !allDigits(clock[6:]) {
		return 0, fmt.Errorf("%s is not a time in the form HH:MM:SS", quoteValue(s))
	}
	h, _ := strconv.Atoi(clock[:2])
	m, _ := strconv.Atoi(clock[3:5])
	sec, _ := strconv.Atoi(clock[6:])
	if h > 23 || m > 59 || sec > 59 {
		return 0, fmt.Errorf("%s is not a time of day", quoteValue(s))
	}
	ns := int64(h*3600+m*60+sec) * 1_000_000_000
	if hasFraction {
		if fraction == "" || len(fraction) > digits || !allDigits(fraction) {
			return 0, fmt.Errorf("%s has a fraction of other than 1 to %d digits", quoteValue(s), digits)
		}
		f, _ := strconv.Atoi(fraction + strings.Repeat("0", 9-len(fraction)))
		ns += int64(f)
	}
	return ns, nil
}

// parseTimestamp reads "<date>T<time>" as microseconds since the epoch. With
// zone, the time is followed by Z or a UTC offset (+HH:MM or -HH:MM) and is
// converted to UTC; without, it has no zone.
func parseTimestamp(s string, zone bool) (arrow.Timestamp, error) {
	secs, ns, err := timestampParts(s, zone, 6)
	if err != nil {
		return 0, err
	}
	return arrow.Timestamp(secs*1_000_000 + ns/1000), nil
}

// parseTimestampNs reads a timestamp as parseTimestamp does, with up to 9
// fraction digits, as nanoseconds since the epoch, which hold the years 1677
// to 2262.
func parseTimestampNs(s string, zone bool) (arrow.Timestamp, error) {
	secs, ns, err := timestampParts(s, zone, 9)
	if err != nil {
		return 0, err
	}
	v, ok := epochNanos(secs, ns)
	if !ok {
		return 0, fmt.Errorf("%s is out of the range of nanosecond timestamps, 1677-09-21 to 2262-04-11", quoteValue(s))
	}
	return arrow.Timestamp(v), nil
}

// epochNanos is secs seconds and ns nanoseconds since the epoch in
// nanoseconds, and whether that fits an int64.
func epochNanos(secs, ns int64) (int64, bool) {
	n := new(big.Int).Mul(big.NewInt(secs), big.NewInt(1_000_000_000))
	n.Add(n, big.NewInt(ns))
	return n.Int64(), n.IsInt64()
}

// timestampParts reads "<date>T<time>", the time's fraction of up to digits
// digits, as the seconds since the epoch, in UTC for a zone, and the
// nanoseconds past them.
func timestampParts(s string, zone bool, digits int) (int64, int64, error) {
	day, clock, ok := strings.Cut(s, "T")
	if !ok {
		return 0, 0, fmt.Errorf("%s is not a timestamp in the form <date>T<time>", quoteValue(s))
	}
	offset := 0
	if zone {
		switch {
		case strings.HasSuffix(clock, "Z"):
			clock = clock[:len(clock)-1]
		case len(clock) > 6 && (clock[len(clock)-6] == '+' || clock[len(clock)-6] == '-'):
			o := clock[len(clock)-6:]
			if o[3] != ':' || !allDigits(o[1:3]) || !allDigits(o[4:]) {
				return 0, 0, fmt.Errorf("%s has an offset not in the form +HH:MM", quoteValue(s))
			}
			h, _ := strconv.Atoi(o[1:3])
			m, _ := strconv.Atoi(o[4:])
			if h > 23 || m > 59 {
				return 0, 0, fmt.Errorf("%s has an offset beyond 23:59", quoteValue(s))
			}
			offset = (h*60 + m) * 60
			if o[0] == '-' {
				offset = -offset
			}
			clock = clock[:len(clock)-6]
		default:
			return 0, 0, fmt.Errorf("%s has no zone: end it with Z or a UTC offset", quoteValue(s))
		}
	} else if strings.ContainsAny(clock, "Z+-") {
		return 0, 0, fmt.Errorf("%s has a zone, which a timestamp without time zone does not take", quoteValue(s))
	}
	t, err := civilDate(day)
	if err != nil {
		return 0, 0, fmt.Errorf("%s: %w", quoteValue(s), err)
	}
	ns, err := clockFraction(clock, digits)
	if err != nil {
		return 0, 0, fmt.Errorf("%s: %w", quoteValue(s), err)
	}
	return t.Unix() + ns/1_000_000_000 - int64(offset), ns % 1_000_000_000, nil
}

// parseUUID reads the hyphenated form, in either case.
func parseUUID(s string) (uuid.UUID, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return uuid.UUID{}, fmt.Errorf("%s is not a UUID in the hyphenated form", quoteValue(s))
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("%s is not a UUID in the hyphenated form", quoteValue(s))
	}
	return u, nil
}

// parseBase64 reads standard base64 with padding; length, when not negative,
// is the number of bytes a fixed column holds.
func parseBase64(s string, length int) ([]byte, error) {
	// the decoder skips line breaks, which base64 in JSON does not hold
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil || strings.ContainsAny(s, "\r\n") {
		return nil, fmt.Errorf("%s is not standard base64 with padding", quoteValue(s))
	}
	if length >= 0 && len(b) != length {
		return nil, fmt.Errorf("%s holds %d bytes, the column holds %d", quoteValue(s), len(b), length)
	}
	return b, nil
}

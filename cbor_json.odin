package rivet

import "core:encoding/base64"
import "core:encoding/cbor"
import "core:encoding/endian"
import "core:fmt"
import "core:math"
import "core:strconv"
import "core:strings"

// CBOR client payloads (action arguments, outputs, event arguments, error metadata) as JSON for
// JSON clients, following RivetKit 3.1.2's `decode_client_payload_json`.
//
// The first pass is the plain conversion serde does when it reads CBOR into JSON. It fails on
// byte strings, map keys that are not text, integers outside 64 bits, simple values and every
// tag except a bignum that fits in 64 bits. Only then does the second pass apply the JS-compatible forms: `["$Uint8Array",
// base64]`, `["$BigInt", decimal]`, ISO dates for tag 1, `{}` for sets, maps and generic objects,
// and typed arrays as index-keyed objects. Any other tag fails.
@(private)
client_json_from_cbor :: proc(data: []byte, allocator := context.allocator) -> (text: string, ok: bool) {
	if len(data) == 0 {
		return "null", true
	}
	value, decode_err := cbor.decode(string(data), allocator = context.temp_allocator)
	if decode_err != nil {
		return "", false
	}
	builder := strings.builder_make(allocator)
	if write_client_json(&builder, value, tagged = false) {
		return strings.to_string(builder), true
	}
	strings.builder_reset(&builder)
	if write_client_json(&builder, value, tagged = true) {
		return strings.to_string(builder), true
	}
	strings.builder_destroy(&builder)
	return "", false
}

@(private = "file")
write_client_json :: proc(builder: ^strings.Builder, value: cbor.Value, tagged: bool) -> bool {
	switch variant in value {
	case u8:
		strings.write_u64(builder, u64(variant))
	case u16:
		strings.write_u64(builder, u64(variant))
	case u32:
		strings.write_u64(builder, u64(variant))
	case u64:
		strings.write_u64(builder, variant)
	case cbor.Negative_U8:
		strings.write_i64(builder, -1 - i64(variant))
	case cbor.Negative_U16:
		strings.write_i64(builder, -1 - i64(variant))
	case cbor.Negative_U32:
		strings.write_i64(builder, -1 - i64(variant))
	case cbor.Negative_U64:
		if u64(variant) <= u64(max(i64)) {
			strings.write_i64(builder, -1 - i64(variant))
		} else if tagged {
			write_compat_bigint(builder, fmt.tprint(-1 - i128(variant)))
		} else {
			return false
		}
	case ^cbor.Text:
		write_json_string(builder, variant^)
	case ^cbor.Bytes:
		if !tagged {
			return false
		}
		write_compat_bytes(builder, variant^)
	case ^cbor.Array:
		strings.write_byte(builder, '[')
		for item, index in variant {
			if index > 0 {
				strings.write_byte(builder, ',')
			}
			write_client_json(builder, item, tagged) or_return
		}
		strings.write_byte(builder, ']')
	case ^cbor.Map:
		strings.write_byte(builder, '{')
		for entry, index in variant {
			if index > 0 {
				strings.write_byte(builder, ',')
			}
			write_client_json_key(builder, entry.key, tagged) or_return
			strings.write_byte(builder, ':')
			write_client_json(builder, entry.value, tagged) or_return
		}
		strings.write_byte(builder, '}')
	case ^cbor.Tag:
		if !tagged {
			// serde reads a bignum that fits in 64 bits as a number; every other tag fails.
			return write_plain_bignum(builder, variant^)
		}
		return write_client_json_tag(builder, variant^)
	case f16:
		inspector_write_json_float(builder, f64(variant))
	case f32:
		inspector_write_json_float(builder, f64(variant))
	case f64:
		inspector_write_json_float(builder, variant)
	case bool:
		strings.write_string(builder, "true" if variant else "false")
	case cbor.Nil, cbor.Undefined:
		strings.write_string(builder, "null")
	case cbor.Simple:
		return false
	case:
		return false
	}
	return true
}

@(private = "file")
write_client_json_key :: proc(builder: ^strings.Builder, key: cbor.Value, tagged: bool) -> bool {
	if text, is_text := key.(^cbor.Text); is_text {
		write_json_string(builder, text^)
		return true
	}
	if !tagged {
		return false
	}
	decimal: string
	#partial switch variant in key {
	case u8:
		decimal = fmt.tprint(variant)
	case u16:
		decimal = fmt.tprint(variant)
	case u32:
		decimal = fmt.tprint(variant)
	case u64:
		decimal = fmt.tprint(variant)
	case cbor.Negative_U8:
		decimal = fmt.tprint(-1 - i64(variant))
	case cbor.Negative_U16:
		decimal = fmt.tprint(-1 - i64(variant))
	case cbor.Negative_U32:
		decimal = fmt.tprint(-1 - i64(variant))
	case cbor.Negative_U64:
		decimal = fmt.tprint(-1 - i128(variant))
	case:
		return false
	}
	write_json_string(builder, decimal)
	return true
}

@(private = "file")
TAG_DATE_EPOCH :: 1
@(private = "file")
TAG_BIGNUM_POSITIVE :: 2
@(private = "file")
TAG_BIGNUM_NEGATIVE :: 3
@(private = "file")
TAG_GENERIC_OBJECT :: 27
@(private = "file")
TAG_UINT8_ARRAY :: 64
@(private = "file")
TAG_SET :: 258
@(private = "file")
TAG_MAP :: 259

@(private = "file")
write_client_json_tag :: proc(builder: ^strings.Builder, tag: cbor.Tag) -> bool {
	switch tag.number {
	case TAG_DATE_EPOCH:
		write_epoch_date(builder, tag.value)
		return true
	case TAG_MAP, TAG_SET, TAG_GENERIC_OBJECT:
		strings.write_string(builder, "{}")
		return true
	}
	bytes, is_bytes := tag.value.(^cbor.Bytes)
	if !is_bytes {
		return false
	}
	switch tag.number {
	case TAG_UINT8_ARRAY:
		write_compat_bytes(builder, bytes^)
		return true
	case TAG_BIGNUM_POSITIVE, TAG_BIGNUM_NEGATIVE:
		return write_bignum(builder, tag.number == TAG_BIGNUM_NEGATIVE, bytes^)
	}
	return write_typed_array(builder, tag.number, bytes^)
}

@(private = "file")
write_plain_bignum :: proc(builder: ^strings.Builder, tag: cbor.Tag) -> bool {
	if tag.number != TAG_BIGNUM_POSITIVE && tag.number != TAG_BIGNUM_NEGATIVE {
		return false
	}
	bytes, is_bytes := tag.value.(^cbor.Bytes)
	if !is_bytes {
		return false
	}
	significant := bytes^
	for len(significant) > 0 && significant[0] == 0 {
		significant = significant[1:]
	}
	if len(significant) > 8 {
		return false
	}
	magnitude: u64
	for byte in significant {
		magnitude = magnitude << 8 | u64(byte)
	}
	if tag.number == TAG_BIGNUM_POSITIVE {
		strings.write_u64(builder, magnitude)
		return true
	}
	if magnitude > u64(max(i64)) {
		return false
	}
	strings.write_i64(builder, -1 - i64(magnitude))
	return true
}

@(private = "file")
write_compat_bigint :: proc(builder: ^strings.Builder, decimal: string) {
	strings.write_string(builder, `["$BigInt","`)
	strings.write_string(builder, decimal)
	strings.write_string(builder, `"]`)
}

@(private = "file")
write_compat_bytes :: proc(builder: ^strings.Builder, bytes: []byte) {
	strings.write_string(builder, `["$Uint8Array","`)
	strings.write_string(builder, base64.encode(bytes, allocator = context.temp_allocator))
	strings.write_string(builder, `"]`)
}

@(private = "file")
write_bignum :: proc(builder: ^strings.Builder, negative: bool, bytes: []byte) -> bool {
	significant := bytes
	for len(significant) > 0 && significant[0] == 0 {
		significant = significant[1:]
	}
	if len(significant) > 16 {
		return false
	}
	magnitude: u128
	for byte in significant {
		magnitude = magnitude << 8 | u128(byte)
	}
	if !negative {
		write_compat_bigint(builder, fmt.tprint(magnitude))
		return true
	}
	if magnitude == max(u128) {
		return false
	}
	write_compat_bigint(builder, fmt.tprintf("-%v", magnitude + 1))
	return true
}

@(private = "file")
write_typed_array :: proc(builder: ^strings.Builder, number: u64, bytes: []byte) -> bool {
	size: int
	switch number {
	case 68, 72:
		size = 1
	case 69, 77:
		size = 2
	case 70, 78, 85:
		size = 4
	case 71, 79, 86:
		size = 8
	case:
		return false
	}
	if len(bytes) % size != 0 {
		return false
	}
	strings.write_byte(builder, '{')
	for index in 0 ..< len(bytes) / size {
		if index > 0 {
			strings.write_byte(builder, ',')
		}
		strings.write_byte(builder, '"')
		strings.write_int(builder, index)
		strings.write_string(builder, `":`)
		chunk := bytes[index * size:][:size]
		switch number {
		case 68:
			strings.write_u64(builder, u64(chunk[0]))
		case 72:
			strings.write_i64(builder, i64(i8(chunk[0])))
		case 69:
			value, _ := endian.get_u16(chunk, .Little)
			strings.write_u64(builder, u64(value))
		case 77:
			value, _ := endian.get_i16(chunk, .Little)
			strings.write_i64(builder, i64(value))
		case 70:
			value, _ := endian.get_u32(chunk, .Little)
			strings.write_u64(builder, u64(value))
		case 78:
			value, _ := endian.get_i32(chunk, .Little)
			strings.write_i64(builder, i64(value))
		case 71:
			value, _ := endian.get_u64(chunk, .Little)
			write_compat_bigint(builder, fmt.tprint(value))
		case 79:
			value, _ := endian.get_i64(chunk, .Little)
			write_compat_bigint(builder, fmt.tprint(value))
		case 85:
			value, _ := endian.get_f32(chunk, .Little)
			inspector_write_json_float(builder, f64(value))
		case 86:
			value, _ := endian.get_f64(chunk, .Little)
			inspector_write_json_float(builder, value)
		}
	}
	strings.write_byte(builder, '}')
	return true
}

@(private = "file")
JS_DATE_MAX_EPOCH_MS :: 8.64e15
@(private = "file")
MS_PER_DAY :: 86_400_000

// Tag 1 as JavaScript's Date#toISOString would print it, or null outside a Date's range.
@(private = "file")
write_epoch_date :: proc(builder: ^strings.Builder, content: cbor.Value) {
	seconds: f64
	#partial switch variant in content {
	case u8:
		seconds = f64(variant)
	case u16:
		seconds = f64(variant)
	case u32:
		seconds = f64(variant)
	case u64:
		seconds = f64(variant)
	case cbor.Negative_U8:
		seconds = -1 - f64(variant)
	case cbor.Negative_U16:
		seconds = -1 - f64(variant)
	case cbor.Negative_U32:
		seconds = -1 - f64(variant)
	case cbor.Negative_U64:
		seconds = -1 - f64(variant)
	case f16:
		seconds = f64(variant)
	case f32:
		seconds = f64(variant)
	case f64:
		seconds = variant
	case:
		strings.write_string(builder, "null")
		return
	}
	scaled := seconds * 1000
	epoch_ms := math.floor(scaled)
	if scaled - epoch_ms >= 0.5 {
		epoch_ms += 1
	}
	if math.is_nan(epoch_ms) || math.is_inf(epoch_ms) || abs(epoch_ms) > JS_DATE_MAX_EPOCH_MS {
		strings.write_string(builder, "null")
		return
	}
	strings.write_byte(builder, '"')
	write_iso_date(builder, i64(epoch_ms))
	strings.write_byte(builder, '"')
}

@(private = "file")
floor_div :: proc(a, b: i64) -> i64 {
	quotient := a / b
	if (a % b != 0) && ((a < 0) != (b < 0)) {
		quotient -= 1
	}
	return quotient
}

@(private)
write_iso_date :: proc(builder: ^strings.Builder, epoch_ms: i64) {
	days := floor_div(epoch_ms, MS_PER_DAY)
	ms_of_day := epoch_ms - days * MS_PER_DAY
	// Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
	shifted := days + 719_468
	era := floor_div(shifted, 146_097)
	day_of_era := shifted - era * 146_097
	year_of_era := (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365
	day_of_year := day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100)
	month_from_march := (5 * day_of_year + 2) / 153
	day := day_of_year - (153 * month_from_march + 2) / 5 + 1
	month := month_from_march + 3 if month_from_march < 10 else month_from_march - 9
	year := year_of_era + era * 400 + (1 if month <= 2 else 0)

	switch {
	case year >= 0 && year <= 9999:
		pad(builder, year, 4)
	case year < 0:
		strings.write_byte(builder, '-')
		pad(builder, -year, 6)
	case:
		strings.write_byte(builder, '+')
		pad(builder, year, 6)
	}
	strings.write_byte(builder, '-')
	pad(builder, month, 2)
	strings.write_byte(builder, '-')
	pad(builder, day, 2)
	strings.write_byte(builder, 'T')
	pad(builder, ms_of_day / 3_600_000, 2)
	strings.write_byte(builder, ':')
	pad(builder, ms_of_day / 60_000 % 60, 2)
	strings.write_byte(builder, ':')
	pad(builder, ms_of_day / 1000 % 60, 2)
	strings.write_byte(builder, '.')
	pad(builder, ms_of_day % 1000, 3)
	strings.write_byte(builder, 'Z')

	pad :: proc(builder: ^strings.Builder, value: i64, width: int) {
		buffer: [24]byte
		digits := strconv.write_int(buffer[:], value, 10)
		for _ in len(digits) ..< width {
			strings.write_byte(builder, '0')
		}
		strings.write_string(builder, digits)
	}
}

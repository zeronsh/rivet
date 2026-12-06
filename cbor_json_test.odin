package rivet

import "core:encoding/hex"
import "core:testing"

// Expected outputs come from RivetKit 3.1.2's own `decode_client_payload_json`, run on the
// same bytes. Two harmless differences are written as the port produces them: the port keeps
// map keys in CBOR order (serde_json sorts them), and prints whole floats without ".0".
@(test)
client_json_matches_rivetkit :: proc(t: ^testing.T) {
	Case :: struct {
		cbor: string,
		json: string,
	}
	cases := []Case {
		{"a2616101616202", `{"a":1,"b":2}`},
		{"43010203", `["$Uint8Array","AQID"]`},
		{"c249010000000000000000", `["$BigInt","18446744073709551616"]`},
		{"c34100", `-1`},
		{"c2420001", `1`},
		{"c2490000000000000000ff", `255`},
		{"c3490000000000000000ff", `-256`},
		{"c3487fffffffffffffff", `-9223372036854775808`},
		{"3bffffffffffffffff", `["$BigInt","-18446744073709551616"]`},
		{"1bffffffffffffffff", `18446744073709551615`},
		{"82c11a6553f10040", `["2023-11-14T22:13:20.000Z",["$Uint8Array",""]]`},
		{"c10a", `"1970-01-01T00:00:10.000Z"`},
		{"a10102", `{"1":2}`},
		{"d846480100000002000000", `{"0":1,"1":2}`},
		{"82d90102810140", `[{},["$Uint8Array",""]]`},
		{"d901028101", `{}`},
		{"82c1fb41d954fc4020000040", `["2023-11-14T22:13:20.500Z",["$Uint8Array",""]]`},
		{"82c1390e0f40", `["1969-12-31T23:00:00.000Z",["$Uint8Array",""]]`},
		{"f7", `null`},
		{"f97e00", `null`},
		{"82d84f48fbffffffffffffff40", `[{"0":["$BigInt","-5"]},["$Uint8Array",""]]`},
		{"82d855480000c03f000000c040", `[{"0":1.5,"1":-2},["$Uint8Array",""]]`},
		{"82c1fb433ff973cafa800040", `[null,["$Uint8Array",""]]`},
	}
	for item in cases {
		data, _ := hex.decode(transmute([]byte)item.cbor, context.temp_allocator)
		text, ok := client_json_from_cbor(data, context.temp_allocator)
		testing.expectf(t, ok, "%s: conversion failed", item.cbor)
		testing.expectf(t, text == item.json, "%s: got %s, want %s", item.cbor, text, item.json)
	}
	failures := []string{"82d8634040", "c06474657874", "a1c10a01", "a1f501", "81f0", "d82a40", "d86e4400000000"}
	for item in failures {
		data, _ := hex.decode(transmute([]byte)item, context.temp_allocator)
		_, ok := client_json_from_cbor(data, context.temp_allocator)
		testing.expectf(t, !ok, "%s: converted, but RivetKit rejects it", item)
	}
}

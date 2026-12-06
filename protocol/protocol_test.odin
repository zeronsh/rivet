package protocol

import "core:bytes"
import "core:encoding/hex"
import "core:strings"
import "core:testing"
import "pkg:github.com/zeronsh/odinlibs/bare"

FIXTURES :: #load("testdata/fixtures.txt", string)

@(test)
fixtures_round_trip :: proc(t: ^testing.T) {
	lines := FIXTURES
	count := 0
	for line in strings.split_lines_iterator(&lines) {
		if line == "" {
			continue
		}
		direction, _, rest := strings.partition(line, " ")
		name, _, encoded := strings.partition(rest, " ")
		data, decode_err := hex.decode(transmute([]byte)encoded, context.temp_allocator)
		testing.expect(t, decode_err == nil, name)
		switch direction {
		case "rivet":
			expect_round_trip(t, To_Rivet, name, data)
		case "envoy":
			expect_round_trip(t, To_Envoy, name, data)
		}
		count += 1
	}
	testing.expect_value(t, count, 32)
}

expect_round_trip :: proc(t: ^testing.T, $T: typeid, name: string, data: []byte) {
	message: T
	err := bare.unmarshal(data, &message, context.temp_allocator)
	testing.expectf(t, err == nil, "%s: decode failed: %v", name, err)
	encoded, encode_err := bare.marshal(message, context.temp_allocator)
	testing.expectf(t, encode_err == nil, "%s: encode failed: %v", name, encode_err)
	testing.expectf(t, bytes.equal(encoded, data), "%s: round trip differs", name)
}

@(test)
decodes_fields :: proc(t: ^testing.T) {
	lines := FIXTURES
	for line in strings.split_lines_iterator(&lines) {
		direction, _, rest := strings.partition(line, " ")
		name, _, encoded := strings.partition(rest, " ")
		if direction != "envoy" {
			continue
		}
		data, _ := hex.decode(transmute([]byte)encoded, context.temp_allocator)
		message: To_Envoy
		testing.expect(t, bare.unmarshal(data, &message, context.temp_allocator) == nil, name)
		#partial switch value in message {
		case To_Envoy_Init:
			testing.expect_value(t, value.metadata.envoy_lost_threshold, 40000)
			testing.expect_value(t, value.metadata.max_response_payload_size, 33554432)
			testing.expect_value(t, value.metadata.envoy_drain_period, 120000)
			testing.expect_value(t, value.metadata.alarm_ack_timeout, 300000)
		case To_Envoy_Pre_Connect:
			testing.expect_value(t, value.worker_id[0], 0x10)
			testing.expect_value(t, value.worker_id[15], 0x1f)
			testing.expect_value(t, value.envoy_connections, 3)
		case To_Envoy_Commands:
			start := value[0].inner.(Command_Start_Actor)
			testing.expect_value(t, start.config.name, "counter")
			testing.expect_value(t, start.config.key.?, `a\/b/\0`)
			testing.expect_value(t, value[0].checkpoint.generation, 7)
			testing.expect_value(t, value[0].checkpoint.index, 42)
			testing.expect_value(t, len(start.preloaded_kv.?.requested_prefixes), 1)
			testing.expect_value(t, value[1].inner.(Command_Stop_Actor).reason, Stop_Actor_Reason.Destroy)
		case To_Envoy_Tunnel_Message:
			testing.expect_value(t, value.message_id.gateway_id, Gateway_Id{1, 2, 3, 4})
			testing.expect_value(t, value.message_id.message_index, 3)
			if start, ok := value.message_kind.(To_Envoy_Request_Start); ok {
				testing.expect_value(t, start.path, "/action/increment?x=1")
				testing.expect_value(t, start.headers["x-rivet-encoding"], "bare")
				testing.expect_value(t, start.actor_generation.?, 7)
			}
		case To_Envoy_Sqlite_Execute_Response:
			result := value.data.(Sqlite_Execute_Ok).result
			testing.expect_value(t, result.columns[1], "y")
			testing.expect_value(t, result.rows[0][1].(Sqlite_Value_Text).value, "a")
			testing.expect_value(t, result.last_insert_row_id.?, 5)
		}
	}
}

@(test)
decodes_alarm_events :: proc(t: ^testing.T) {
	lines := FIXTURES
	found := false
	for line in strings.split_lines_iterator(&lines) {
		direction, _, rest := strings.partition(line, " ")
		name, _, encoded := strings.partition(rest, " ")
		if direction != "rivet" || name != "ToRivetEvents" {
			continue
		}
		data, _ := hex.decode(transmute([]byte)encoded, context.temp_allocator)
		message: To_Rivet
		testing.expect(t, bare.unmarshal(data, &message, context.temp_allocator) == nil, name)
		events := message.(To_Rivet_Events)
		if len(events) != 2 {
			continue
		}
		ack, is_ack := events[0].inner.(Event_Actor_Ack_Alarm)
		if !is_ack {
			continue
		}
		testing.expect_value(t, ack.through_ts, 1765000000123)
		_, is_progress := events[1].inner.(Event_Actor_Alarm_Progress)
		testing.expect(t, is_progress)
		found = true
	}
	testing.expect(t, found)
}

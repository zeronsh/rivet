package rivet

import "base:runtime"
import "core:bytes"
import "core:crypto"
import "core:crypto/legacy/sha1"
import "core:encoding/base64"
import "core:fmt"
import "core:log"
import "core:net"
import "core:os"
import "core:strings"
import "core:sync"
import "core:sys/posix"
import "core:testing"
import "core:thread"
import "core:time"
import "pkg:github.com/zeronsh/odinlibs/async"
import "pkg:github.com/zeronsh/odinlibs/bare"
import "protocol"

// A fake engine on the loopback, on a thread of its own, for an envoy to connect to: it answers the handshake, says Init
// with the metadata it is given, starts one actor on the first connection, answers every SQLite request with no rows,
// acknowledges every event, and pings. A test changes how it behaves as it goes, and reads what it saw.
@(private = "file")
Fake_Mode :: enum {
	Normal,
	Silent, // the connection open stays open, but nothing more is sent on it, and what comes is read and dropped; the
	// next is served as Normal
	Refuse, // the connection open is closed, and those that come are closed as they come
	Hold, // the connection open is closed, and those that come are taken and held open without a word
	Close, // the connection open is closed as the engine closes one whose pool is gone, which ends the envoy (and so
	// are those that come)
	Stall, // the connection open stays open, but nothing more is sent on it, nor read from it, as by a peer gone
}

@(private = "file")
Fake_Engine :: struct {
	listener:        net.TCP_Socket,
	port:            int,
	metadata:        protocol.Protocol_Metadata,
	actor_id:        string,
	actor_name:      string,
	ping_ms:         i64,
	stop_on_sleep:   bool, // an actor's sleep intent is answered with a stop
	no_ack:          bool, // events are not acknowledged
	no_start:        bool, // no actor is started
	open_socket:     bool, // once the actor runs, a raw websocket is opened to it
	refuse_id:       string, // an event naming this actor has the fake end the connection, as an engine does one it cannot read
	reports:         int, // events naming refuse_id

	thread:          ^thread.Thread,
	mutex:           sync.Mutex,
	mode:            Fake_Mode,
	quit:            bool,
	held:            [dynamic]net.TCP_Socket,
	// What it saw, by mono_ms (the clock the envoy keeps its deadlines by): 0 if not.
	keys:            [dynamic]string, // each connection's envoy key, in order
	connected_at:    i64, // the last connection's Init
	running_at:      i64,
	alarm_acked_at:  i64, // the actor's alarm pass acknowledged, by an Ack_Alarm event
	stopping_at:     i64, // the first Stopping on the last connection
	sleep_intent_at: i64,
	stopped_at:      i64,
	closed_at:       i64, // the envoy ended a connection
	last_ping_at:    i64,
	socket_open_at:  i64, // the envoy said the raw websocket open
}

@(private = "file")
fake_start :: proc(t: ^testing.T, metadata: protocol.Protocol_Metadata) -> ^Fake_Engine {
	heap := runtime.heap_allocator()
	f := new(Fake_Engine, heap)
	f.metadata = metadata
	f.actor_id = test_actor_id(1)
	f.actor_name = "drainer"
	f.ping_ms = 200
	f.held = make([dynamic]net.TCP_Socket, heap)
	f.keys = make([dynamic]string, heap)
	listener, listen_err := net.listen_tcp({net.IP4_Loopback, 0})
	testing.expect(t, listen_err == nil, "the fake engine listens")
	bound, _ := net.bound_endpoint(listener)
	f.listener, f.port = listener, bound.port
	f.thread = thread.create_and_start_with_poly_data(f, fake_run, context)
	return f
}

@(private = "file")
fake_destroy :: proc(f: ^Fake_Engine) {
	heap := runtime.heap_allocator()
	sync.mutex_lock(&f.mutex)
	f.quit = true
	sync.mutex_unlock(&f.mutex)
	thread.destroy(f.thread) // joins it
	net.close(f.listener)
	for socket in f.held {
		net.close(socket)
	}
	delete(f.held)
	for key in f.keys {
		delete(key, heap)
	}
	delete(f.keys)
	delete(f.actor_id, heap)
	free(f, heap)
}

@(private = "file")
fake_set_mode :: proc(f: ^Fake_Engine, mode: Fake_Mode) {
	sync.mutex_lock(&f.mutex)
	f.mode = mode
	sync.mutex_unlock(&f.mutex)
}

// The actor runs, and the schedule pass its start runs is done (its alarm acknowledged): nothing of the start still
// waits on the engine. A test that cuts the connection waits for this first, or races the pass, whose SQLite request
// would fail with the connection, and say so as an error, which fails the test.
@(private = "file")
fake_settled :: proc(f: ^Fake_Engine) -> i64 {
	return f.alarm_acked_at if f.running_at != 0 else 0
}

// Reads what the fake saw, under its lock.
@(private = "file")
fake_seen :: proc(f: ^Fake_Engine, look: proc(f: ^Fake_Engine) -> i64) -> i64 {
	sync.mutex_lock(&f.mutex)
	defer sync.mutex_unlock(&f.mutex)
	return look(f)
}

// Waits for what the fake saw to be set, for as long as `within_ms`: what it is, 0 if it was not.
@(private = "file")
fake_wait :: proc(f: ^Fake_Engine, look: proc(f: ^Fake_Engine) -> i64, within_ms: i64) -> i64 {
	until := mono_ms() + within_ms
	for {
		if seen := fake_seen(f, look); seen != 0 || mono_ms() >= until {
			return seen
		}
		time.sleep(5 * time.Millisecond)
	}
}

@(private = "file")
fake_ready :: proc(socket: net.TCP_Socket, timeout_ms: i32) -> bool {
	fds := [1]posix.pollfd{{fd = posix.FD(socket), events = {.IN}}}
	return posix.poll(raw_data(fds[:]), 1, timeout_ms) > 0
}

@(private = "file")
fake_run :: proc(f: ^Fake_Engine) {
	started := false
	for {
		sync.mutex_lock(&f.mutex)
		quit, mode := f.quit, f.mode
		sync.mutex_unlock(&f.mutex)
		if quit {
			return
		}
		if !fake_ready(f.listener, 20) {
			continue
		}
		peer, _, accept_err := net.accept_tcp(f.listener)
		if accept_err != nil {
			continue
		}
		switch mode {
		case .Refuse, .Close, .Stall:
			net.close(peer)
		case .Hold:
			sync.mutex_lock(&f.mutex)
			append(&f.held, peer)
			sync.mutex_unlock(&f.mutex)
		case .Normal, .Silent:
			fake_set_mode(f, .Normal)
			fake_serve(f, peer, &started)
			net.close(peer)
		}
		free_all(context.temp_allocator)
	}
}

// One connection, until the envoy ends it, or the test has the fake end it.
@(private = "file")
fake_serve :: proc(f: ^Fake_Engine, peer: net.TCP_Socket, started: ^bool) {
	buffer := make([dynamic]byte, context.temp_allocator)
	receive :: proc(peer: net.TCP_Socket, buffer: ^[dynamic]byte, timeout_ms: i32) -> (open: bool) {
		if !fake_ready(peer, timeout_ms) {
			return true
		}
		chunk: [16 * 1024]byte
		n, err := net.recv_tcp(peer, chunk[:])
		if err != nil || n == 0 {
			return false
		}
		append(buffer, ..chunk[:n])
		return true
	}

	// The handshake.
	head_end := -1
	for tries := 0; head_end < 0; tries += 1 {
		if tries > 100 || !receive(peer, &buffer, 20) {
			return
		}
		head_end = bytes.index(buffer[:], {'\r', '\n', '\r', '\n'})
	}
	head := string(buffer[:head_end])
	remove_range(&buffer, 0, head_end + 4)
	key, ws_key: string
	lines := head
	for line in strings.split_lines_iterator(&lines) {
		if strings.has_prefix(line, "GET ") {
			_, _, query := strings.partition(line, "envoy_key=")
			key, _, _ = strings.partition(query, "&")
		}
		name, _, value := strings.partition(line, ":")
		if strings.equal_fold(strings.trim_space(name), "sec-websocket-key") {
			ws_key = strings.trim_space(value)
		}
	}
	if key == "" {
		return // not the envoy: something else on the host trying the port (a HEAD /, say)
	}
	hash: sha1.Context
	sha1.init(&hash)
	sha1.update(&hash, transmute([]byte)ws_key)
	sha1.update(&hash, transmute([]byte)string("258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	digest: [sha1.DIGEST_SIZE]byte
	sha1.final(&hash, digest[:])
	accept := base64.encode(digest[:], allocator = context.temp_allocator)
	response := fmt.tprintf("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: rivet\r\n\r\n", accept)
	if _, err := net.send_tcp(peer, transmute([]byte)response); err != nil {
		return
	}
	sync.mutex_lock(&f.mutex)
	append(&f.keys, strings.clone(key, runtime.heap_allocator()))
	f.stopping_at = 0
	sync.mutex_unlock(&f.mutex)

	next_ping := mono_ms()
	next_command: i64 = 1
	for {
		sync.mutex_lock(&f.mutex)
		quit, mode := f.quit, f.mode
		sync.mutex_unlock(&f.mutex)
		if quit || mode == .Refuse || mode == .Hold {
			return
		}
		if mode == .Stall {
			time.sleep(10 * time.Millisecond)
			continue
		}
		if mode == .Close {
			reason := "pool.not_found"
			frame := make([dynamic]byte, 0, 4 + len(reason), context.temp_allocator)
			append(&frame, 0x88, u8(2 + len(reason)), 0x03, 0xF3) // 1011
			append(&frame, ..transmute([]byte)reason)
			net.send_tcp(peer, frame[:])
			return
		}
		if mode == .Normal && mono_ms() >= next_ping {
			// Taken before the ping is sent: the envoy hears it no sooner, and what is measured from it is no shorter
			// than what the envoy counts from it.
			sync.mutex_lock(&f.mutex)
			f.last_ping_at = mono_ms()
			sync.mutex_unlock(&f.mutex)
			fake_send(peer, protocol.To_Envoy_Ping{ts = now_ms()})
			next_ping = mono_ms() + f.ping_ms
		}
		if !receive(peer, &buffer, 10) {
			sync.mutex_lock(&f.mutex)
			f.closed_at = mono_ms()
			sync.mutex_unlock(&f.mutex)
			return
		}
		for {
			opcode, payload, size, complete := fake_frame(buffer[:])
			if !complete {
				break
			}
			defer remove_range(&buffer, 0, size)
			if opcode == 0x8 {
				sync.mutex_lock(&f.mutex)
				f.closed_at = mono_ms()
				sync.mutex_unlock(&f.mutex)
				return
			}
			if opcode != 0x2 || mode == .Silent {
				continue
			}
			message: protocol.To_Rivet
			if bare.unmarshal(payload, &message, context.temp_allocator) != nil {
				continue
			}
			if fake_handle(f, peer, message, started, &next_command) {
				return
			}
		}
	}
}

// Handles a message from the envoy: true if the fake ends the connection over it.
@(private = "file")
fake_handle :: proc(f: ^Fake_Engine, peer: net.TCP_Socket, message: protocol.To_Rivet, started: ^bool, next_command: ^i64) -> (end: bool) {
	now := mono_ms()
	#partial switch value in message {
	case protocol.To_Rivet_Metadata:
		fake_send(peer, protocol.To_Envoy_Init{metadata = f.metadata})
		sync.mutex_lock(&f.mutex)
		f.connected_at = now
		sync.mutex_unlock(&f.mutex)
		if !started^ && !f.no_start {
			started^ = true
			start := protocol.Command_Wrapper {
				checkpoint = {actor_id = f.actor_id, generation = 1, index = 0},
				inner = protocol.Command_Start_Actor{config = {name = f.actor_name, create_ts = now}},
			}
			fake_send(peer, protocol.To_Envoy_Commands([]protocol.Command_Wrapper{start}))
		}
	case protocol.To_Rivet_Stopping:
		sync.mutex_lock(&f.mutex)
		if f.stopping_at == 0 {
			f.stopping_at = now
		}
		sync.mutex_unlock(&f.mutex)
	case protocol.To_Rivet_Events:
		acked := make([dynamic]protocol.Actor_Checkpoint, context.temp_allocator)
		stop := false
		for event in value {
			if f.refuse_id != "" && event.checkpoint.actor_id == f.refuse_id {
				sync.mutex_lock(&f.mutex)
				f.reports += 1
				sync.mutex_unlock(&f.mutex)
				return true
			}
			append(&acked, event.checkpoint)
			sync.mutex_lock(&f.mutex)
			#partial switch inner in event.inner {
			case protocol.Event_Actor_State_Update:
				switch _ in inner.state {
				case protocol.Actor_State_Running:
					f.running_at = now
					if f.open_socket {
						open := protocol.To_Envoy_Tunnel_Message {
							message_id = {gateway_id = {1, 2, 3, 4}, request_id = {5, 6, 7, 8}},
							message_kind = protocol.To_Envoy_Web_Socket_Open{actor_id = f.actor_id, actor_generation = 1, path = "/websocket"},
						}
						fake_send(peer, open)
					}
				case protocol.Actor_State_Stopped:
					f.stopped_at = now
				}
			case protocol.Event_Actor_Ack_Alarm:
				f.alarm_acked_at = now
			case protocol.Event_Actor_Intent:
				if _, sleep := inner.intent.(protocol.Actor_Intent_Sleep); sleep && f.sleep_intent_at == 0 {
					f.sleep_intent_at = now
					stop = f.stop_on_sleep
				}
			}
			sync.mutex_unlock(&f.mutex)
		}
		if !f.no_ack {
			fake_send(peer, protocol.To_Envoy_Ack_Events{last_event_checkpoints = acked[:]})
		}
		if stop {
			command := protocol.Command_Wrapper {
				checkpoint = {actor_id = f.actor_id, generation = 1, index = next_command^},
				inner = protocol.Command_Stop_Actor{reason = .Sleep_Intent},
			}
			next_command^ += 1
			fake_send(peer, protocol.To_Envoy_Commands([]protocol.Command_Wrapper{command}))
		}
	case protocol.To_Rivet_Tunnel_Message:
		if _, open := value.message_kind.(protocol.To_Rivet_Web_Socket_Open); open {
			sync.mutex_lock(&f.mutex)
			f.socket_open_at = now
			sync.mutex_unlock(&f.mutex)
		}
	case protocol.To_Rivet_Kv_Request:
		data: protocol.Kv_Response_Data
		switch _ in value.data {
		case protocol.Kv_Get_Request:
			data = protocol.Kv_Get_Response{}
		case protocol.Kv_List_Request:
			data = protocol.Kv_List_Response{}
		case protocol.Kv_Put_Request:
			data = protocol.Kv_Put_Response{}
		case protocol.Kv_Delete_Request, protocol.Kv_Delete_Range_Request:
			data = protocol.Kv_Delete_Response{}
		case protocol.Kv_Drop_Request:
			data = protocol.Kv_Drop_Response{}
		}
		fake_send(peer, protocol.To_Envoy_Kv_Response{request_id = value.request_id, data = data})
	case protocol.To_Rivet_Sqlite_Exec_Request:
		fake_send(peer, protocol.To_Envoy_Sqlite_Exec_Response{request_id = value.request_id, data = protocol.Sqlite_Exec_Ok{}})
	case protocol.To_Rivet_Sqlite_Execute_Request:
		fake_send(peer, protocol.To_Envoy_Sqlite_Execute_Response{request_id = value.request_id, data = protocol.Sqlite_Execute_Ok{}})
	case protocol.To_Rivet_Sqlite_Execute_Batch_Request:
		results := make([]protocol.Sqlite_Execute_Result, len(value.data.statements), context.temp_allocator)
		fake_send(peer, protocol.To_Envoy_Sqlite_Execute_Batch_Response{request_id = value.request_id, data = protocol.Sqlite_Execute_Batch_Ok{results = results}})
	}
	return false
}

@(private = "file")
fake_send :: proc(peer: net.TCP_Socket, message: protocol.To_Envoy) {
	payload, err := bare.marshal(message, context.temp_allocator)
	if err != nil {
		return
	}
	frame := make([dynamic]byte, 0, len(payload) + 10, context.temp_allocator)
	append(&frame, 0x82)
	switch {
	case len(payload) < 126:
		append(&frame, u8(len(payload)))
	case len(payload) < 65536:
		append(&frame, 126, u8(len(payload) >> 8), u8(len(payload)))
	case:
		append(&frame, 127)
		for shift := uint(56); ; shift -= 8 {
			append(&frame, u8(len(payload) >> shift))
			if shift == 0 {
				break
			}
		}
	}
	append(&frame, ..payload)
	net.send_tcp(peer, frame[:])
}

// A client's frame at the start of `data`, unmasked in place: whether it is all there yet, and its size.
@(private = "file")
fake_frame :: proc(data: []byte) -> (opcode: u8, payload: []byte, size: int, complete: bool) {
	if len(data) < 2 {
		return
	}
	opcode = data[0] & 0x0F
	masked := data[1] & 0x80 != 0
	length := int(data[1] & 0x7F)
	at := 2
	switch length {
	case 126:
		if len(data) < 4 {
			return
		}
		length = int(data[2]) << 8 | int(data[3])
		at = 4
	case 127:
		if len(data) < 10 {
			return
		}
		length = 0
		for i in 2 ..< 10 {
			length = length << 8 | int(data[i])
		}
		at = 10
	}
	mask: [4]byte
	if masked {
		if len(data) < at + 4 {
			return
		}
		copy(mask[:], data[at:at + 4])
		at += 4
	}
	if len(data) < at + length {
		return
	}
	payload = data[at:at + length]
	if masked {
		for &b, i in payload {
			b ~= mask[i % 4]
		}
	}
	return opcode, payload, at + length, true
}

// An actor id as the engine makes one (rivet_util_id's Id::V1, as text): 19 bytes, a version (1), 16 of a UUID and a
// label of 2, in 30 base36 digits, least significant first. Its bytes are made from `seed`. On the heap.
@(private)
test_actor_id :: proc(seed: u64, version: u8 = 1) -> string {
	value: [19]byte
	value[0] = version
	for i in 1 ..< 19 {
		value[i] = u8((seed * 0x9E3779B97F4A7C15) >> (uint(i % 8) * 8)) ~ u8(i * 37)
	}
	return strings.clone(test_id_text(value), runtime.heap_allocator())
}

// 19 bytes, least significant first, as the engine writes an id: 30 base36 digits, least significant first. In the
// temp allocator.
@(private)
test_id_text :: proc(bytes: [19]byte) -> string {
	value := bytes
	digits := make([]byte, 30, context.temp_allocator)
	for i in 0 ..< len(digits) {
		rem: u32
		#reverse for &b in value {
			v := rem << 8 | u32(b)
			b = u8(v / 36)
			rem = v % 36
		}
		digits[i] = u8('0' + rem) if rem < 10 else u8('a' + rem - 10)
	}
	return string(digits)
}

// An envoy served on a runtime of its own, on a thread, until the test has it drain (as its task is cancelled).
@(private = "file")
Served :: struct {
	registry:    ^Registry,
	config:      Config,
	log:         ^Captured_Log, // what the envoy says, if not nil
	quiet:       bool, // what it says goes to log only, not on to the test's logger (where an error fails the test)
	drain:       bool,
	result:      Error,
	returned_at: i64,
	thread:      ^thread.Thread,
}

@(private = "file")
served_start :: proc(s: ^Served) {
	logger := context.logger
	if s.log != nil {
		s.log.next = {} if s.quiet else context.logger
		s.log.text = make([dynamic]byte, runtime.heap_allocator())
		logger = {procedure = captured_log_proc, data = s.log, lowest_level = .Debug}
	}
	context.logger = logger
	// The test runner's generator is seeded, not cryptographic, which what makes ids (a connection's) refuses.
	context.random_generator = crypto.random_generator()
	s.thread = thread.create_and_start_with_poly_data(s, proc(s: ^Served) {
		_ = async.run(proc(s: ^Served) {
			task := async.go(serve, s.registry, s.config)
			for !sync.atomic_load(&s.drain) {
				async.sleep(5 * time.Millisecond)
			}
			async.cancel(task)
			s.result, _ = async.await(task)
			sync.atomic_store(&s.returned_at, mono_ms())
		}, s)
		async.thread_end()
	}, context)
}

// Has the envoy drain, and waits for serve to return, as long as `within_ms`: when it did, 0 if it has not.
@(private = "file")
served_drain :: proc(s: ^Served, within_ms: i64) -> (returned_at: i64) {
	sync.atomic_store(&s.drain, true)
	until := mono_ms() + within_ms
	for mono_ms() < until {
		if at := sync.atomic_load(&s.returned_at); at != 0 {
			return at
		}
		time.sleep(5 * time.Millisecond)
	}
	return sync.atomic_load(&s.returned_at)
}

// Has the envoy drain, if the test has not, and joins its thread once serve has returned: a serve that has not within
// `within_ms` fails the test, rather than hang the run (its thread is left, as it cannot be stopped).
@(private = "file")
served_join :: proc(t: ^testing.T, s: ^Served, within_ms: i64 = 15_000) {
	sync.atomic_store(&s.drain, true)
	until := mono_ms() + within_ms
	for !thread.is_done(s.thread) && mono_ms() < until {
		time.sleep(5 * time.Millisecond)
	}
	if !thread.is_done(s.thread) {
		testing.fail_now(t, "serve has not returned")
	}
	thread.destroy(s.thread)
	if s.log != nil {
		delete(s.log.text)
	}
}

// Keeps what is logged through it, and passes it on.
@(private = "file")
Captured_Log :: struct {
	mutex: sync.Mutex,
	text:  [dynamic]byte,
	next:  runtime.Logger,
}

@(private = "file")
captured_log_proc :: proc(data: rawptr, level: runtime.Logger_Level, text: string, options: runtime.Logger_Options, location := #caller_location) {
	c := (^Captured_Log)(data)
	sync.mutex_lock(&c.mutex)
	append(&c.text, ..transmute([]byte)text)
	append(&c.text, '\n')
	sync.mutex_unlock(&c.mutex)
	if c.next.procedure != nil && level >= c.next.lowest_level {
		c.next.procedure(c.next.data, level, text, options, location)
	}
}

@(private = "file")
captured_has :: proc(c: ^Captured_Log, what: string) -> bool {
	sync.mutex_lock(&c.mutex)
	defer sync.mutex_unlock(&c.mutex)
	return strings.contains(string(c.text[:]), what)
}

@(private = "file")
drainer_actor :: Actor(Drainer, None, None){name = "drainer"}

@(private = "file")
Drainer :: struct {}

@(private = "file")
Drainer_Vars :: struct {}

@(private = "file")
test_registry :: proc(registry: ^Registry, hooks: Hooks(Drainer_Vars, None, None), options: Options) {
	register(registry, drainer_actor, Drainer_Vars, hooks, options)
}

@(private = "file")
test_registry_destroy :: proc(registry: ^Registry) {
	heap := runtime.heap_allocator()
	for _, definition in registry.definitions {
		free(definition.hooks.data, heap)
		delete(definition.actions)
		delete(definition.guards)
		delete(definition.action_list)
		free(definition, heap)
	}
	delete(registry.definitions)
}

@(private = "file")
test_config :: proc(f: ^Fake_Engine) -> Config {
	return {endpoint = fmt.tprintf("http://127.0.0.1:%d", f.port), namespace = "default", pool = "default", version = 1}
}

// A drain begun while the engine is out of reach keeps the engine's drain period once it is reached again: the sweep
// that asks the actors to sleep waits for the period, from when the drain began, rather than running as the connection
// comes back.
@(test)
drain_keeps_its_pacing_across_a_reconnect :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 8_000, envoy_drain_period = 4_000})
	defer fake_destroy(f)
	f.stop_on_sleep = true
	registry: Registry
	test_registry(&registry, {}, {sleep_grace_period_ms = 200})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")

	fake_set_mode(f, .Refuse) // the engine is out of reach
	time.sleep(100 * time.Millisecond)
	drain_at := mono_ms()
	sync.atomic_store(&s.drain, true)
	time.sleep(300 * time.Millisecond)
	fake_set_mode(f, .Normal) // and back

	stopping := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.stopping_at }, 6_000)
	testing.expect(t, stopping != 0, "the envoy says it is stopping once the engine is reached again")
	intent := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.sleep_intent_at }, 12_000)
	// The sweep is due the drain period and its grace (half the stop threshold here) after the drain began: 8 s.
	testing.expectf(t, intent != 0 && intent - drain_at >= 7_900, "the sweep waits for the engine's drain period: %d ms after the drain began, reconnected after %d ms", intent - drain_at, stopping - drain_at)
	testing.expectf(t, stopping != 0 && stopping < intent - 1_000, "reconnected well before the sweep: %d ms, sweep %d ms", stopping - drain_at, intent - drain_at)
	returned := served_drain(&s, 12_000)
	testing.expectf(t, returned != 0 && returned - drain_at <= 12_000 + 1_000, "the drain ends by its deadline: %d ms", returned - drain_at)
	testing.expectf(t, s.result == nil, "serve returns no error: %v", s.result)
}

@(private = "file")
long_run_ended: bool

// A drain that reaches its deadline with an actor not stopped (the engine never stopped it) ends its tasks, and waits for
// them, before serve returns and frees what they use: here its run handler, waiting through async.
@(test)
drain_at_its_deadline_ends_the_actors_tasks_before_serve_returns :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		async.sleep(60 * time.Second) // until the actor is aborted
		sync.atomic_store(&long_run_ended, true)
	}}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	drain_at := mono_ms()
	returned := served_drain(&s, 5_000)
	testing.expectf(t, returned != 0 && returned - drain_at <= 1_000 + 500, "the drain ends by its deadline, 1000 ms: %d ms", returned - drain_at if returned != 0 else -1)
	testing.expect(t, sync.atomic_load(&long_run_ended), "the actor's run handler ended before serve returned")
}

// Told to stop while the engine takes connections and never answers them, the envoy ends by the drain's deadline,
// counted from when it was told to stop: an attempt to connect under way then is not waited for past it (it was, for as
// long as an attempt may take, 30 s).
@(test)
drain_ends_by_its_deadline_while_an_attempt_to_connect_hangs :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_500})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	fake_set_mode(f, .Hold)
	held := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return i64(len(f.held)) }, 5_000)
	testing.expect(t, held != 0, "the envoy's next attempt to connect is held")

	drain_at := mono_ms()
	returned := served_drain(&s, 10_000)
	testing.expectf(t, returned != 0 && returned - drain_at <= 1_500 + 500, "the drain ends by its deadline, 1500 ms: %d ms", returned - drain_at if returned != 0 else -1)
	testing.expectf(t, s.result == nil, "serve returns no error: %v", s.result)
}

@(private = "file")
silent_run_ended_at: i64

// A connection that goes silent without closing (the engine no longer pings, nor answers) is left once the engine's lost
// threshold has passed since it was last heard from, and the actors are stopped then: the engine holds the envoy lost,
// and gives them to others. The envoy comes back under a new key. It kept them running for as long as the connection
// stayed open before.
@(test)
silent_connection_loses_the_actors_at_the_lost_threshold :: proc(t: ^testing.T) {
	sync.atomic_store(&silent_run_ended_at, 0)
	f := fake_start(t, {envoy_lost_threshold = 1_500, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		async.sleep(60 * time.Second) // until the actor is aborted
		sync.atomic_store(&silent_run_ended_at, mono_ms())
	}}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	time.sleep(500 * time.Millisecond) // a few pings
	fake_set_mode(f, .Silent)
	last_ping := fake_seen(f, proc(f: ^Fake_Engine) -> i64 { return f.last_ping_at })

	closed := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.closed_at }, 4_000)
	testing.expectf(t, closed != 0 && closed - last_ping >= 1_500 && closed - last_ping <= 1_500 + 500, "the envoy leaves the silent connection at the lost threshold, 1500 ms after the last ping: %d ms", closed - last_ping if closed != 0 else -1)
	ended: i64
	for until := last_ping + 1_500 + 500; ended == 0 && mono_ms() <= until; {
		ended = sync.atomic_load(&silent_run_ended_at)
		time.sleep(5 * time.Millisecond)
	}
	ended = sync.atomic_load(&silent_run_ended_at)
	testing.expectf(t, ended != 0 && ended - last_ping <= 1_500 + 500, "the actor is stopped then: %d ms", ended - last_ping if ended != 0 else -1)
	again := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.connected_at if len(f.keys) >= 2 else 0 }, 4_000)
	testing.expect(t, again != 0, "the envoy connects again")
	sync.mutex_lock(&f.mutex)
	testing.expect(t, len(f.keys) >= 2 && f.keys[0] != f.keys[1], "under a new key")
	sync.mutex_unlock(&f.mutex)

	returned := served_drain(&s, 3_000)
	testing.expect(t, returned != 0, "serve returns")
}

@(private = "file")
hanging_run_ended_at: i64

// The engine holds the envoy lost its threshold after it last heard from it, whether the envoy is connected then or not:
// its actors stop then even while an attempt to connect hangs, rather than once the attempt has ended (30 s).
@(test)
lost_threshold_passes_while_an_attempt_to_connect_hangs :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 1_500, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		async.sleep(60 * time.Second) // until the actor is aborted
		sync.atomic_store(&hanging_run_ended_at, mono_ms())
	}}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	fake_set_mode(f, .Hold)
	last_ping := fake_seen(f, proc(f: ^Fake_Engine) -> i64 { return f.last_ping_at })
	held := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return i64(len(f.held)) }, 3_000)
	testing.expect(t, held != 0, "the envoy's next attempt to connect is held")

	for mono_ms() - last_ping < 1_500 + 500 && sync.atomic_load(&hanging_run_ended_at) == 0 {
		time.sleep(5 * time.Millisecond)
	}
	ended := sync.atomic_load(&hanging_run_ended_at)
	testing.expectf(t, ended != 0 && ended - last_ping >= 1_500 && ended - last_ping <= 1_500 + 500, "the actor is stopped at the lost threshold, 1500 ms after the last ping: %d ms", ended - last_ping if ended != 0 else -1)

	drain_at := mono_ms()
	returned := served_drain(&s, 3_000)
	testing.expectf(t, returned != 0 && returned - drain_at <= 500, "with nothing left to stop, the drain ends at once: %d ms", returned - drain_at if returned != 0 else -1)
}

// A drain that ends without the engine says how many actors it leaves not stopped: those running, and those stopped here
// whose stop the engine has not acknowledged (it counted the running ones only).
@(test)
drain_without_engine_counts_the_actors_stopping_too :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 2_000})
	defer fake_destroy(f)
	f.stop_on_sleep, f.no_ack = true, true
	registry: Registry
	test_registry(&registry, {}, {sleep_grace_period_ms = 100})
	defer test_registry_destroy(&registry)
	captured: Captured_Log
	s := Served{registry = &registry, config = test_config(f), log = &captured}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	sync.atomic_store(&s.drain, true)
	// Swept (after 1 s here), and stopped by the engine; its stop is not acknowledged, and then the engine is gone.
	stopped := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.stopped_at }, 5_000)
	testing.expect(t, stopped != 0, "the actor stops")
	fake_set_mode(f, .Refuse)
	returned := served_drain(&s, 5_000)
	testing.expect(t, returned != 0, "serve returns")
	testing.expect(t, captured_has(&captured, "the engine was out of reach for the whole drain: ending with 1 actors not stopped (0 running, 1 stopping"), "the stopping actor is counted")
}

// A report of an actor the last process hosted that the engine ends the connection over, every time (as it does one
// naming an id it cannot read), is made on ORPHAN_LOST_CONNECTIONS connections, and then let go of, and the state file
// no longer has it: the envoy is not kept from the engine for ever, across restarts too. Hosting nothing else, it then
// takes a new key, so that the engine holds the old one lost, as without a file.
@(test)
orphan_report_the_engine_refuses_is_let_go_of :: proc(t: ^testing.T) {
	heap := runtime.heap_allocator()
	temp := os.get_env("TMPDIR", context.temp_allocator)
	template := strings.clone_to_cstring(fmt.tprintf("%s/rivet-envoy-test-XXXXXX", temp if temp != "" else "/tmp"), context.temp_allocator)
	made := posix.mkdtemp(([^]u8)(template))
	testing.expect(t, made != nil, "a temporary directory")
	dir := string(made)
	defer os.remove_all(dir)
	path := fmt.tprintf("%s/envoy", dir)

	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	refused := test_actor_id(9)
	defer delete(refused, heap)
	f.no_start, f.refuse_id = true, refused
	config := test_config(f)
	config.state_path = path
	identity := state_identity(config)
	defer for value in identity {
		delete(value, heap)
	}
	text := fmt.tprintf(
		"rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\nhost %s\nboot %s\nendpoint %s\nnamespace %s\npool %s\nactor %s 5\n",
		identity[.Host],
		identity[.Boot],
		identity[.Endpoint],
		identity[.Namespace],
		identity[.Pool],
		refused,
	)
	testing.expect(t, os.write_entire_file(path, transmute([]byte)text) == nil)

	registry: Registry
	test_registry(&registry, {}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = config}
	served_start(&s)
	defer served_join(t, &s)

	fourth := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.connected_at if len(f.keys) > ORPHAN_LOST_CONNECTIONS else 0 }, 20_000)
	testing.expect(t, fourth != 0, "the envoy connects again after the connections the report ended")
	time.sleep(300 * time.Millisecond)
	sync.mutex_lock(&f.mutex)
	testing.expectf(t, f.reports == ORPHAN_LOST_CONNECTIONS, "the report is made on %d connections, then no more: %d", ORPHAN_LOST_CONNECTIONS, f.reports)
	testing.expect(t, len(f.keys) > ORPHAN_LOST_CONNECTIONS && f.keys[0] == "0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f", "under the key the file kept")
	testing.expect(t, len(f.keys) > ORPHAN_LOST_CONNECTIONS && f.keys[ORPHAN_LOST_CONNECTIONS] != f.keys[0], "and then, nothing else hosted, under a new one")
	sync.mutex_unlock(&f.mutex)

	returned := served_drain(&s, 3_000)
	testing.expect(t, returned != 0, "serve returns")
	written, read_err := os.read_entire_file(path, context.temp_allocator)
	testing.expect(t, read_err == nil && !strings.contains(string(written), refused), "the state file no longer has it")
}

@(private = "file")
blocked_run_ended: i64
@(private = "file")
blocked_run_config_intact: bool

// A handler that blocks its thread as its actor is aborted (here for 4 s), and goes on past the end of serve: serve,
// called off a task, aborts the actors as it ends, waits ACTOR_TASKS_GRACE_MS for their tasks, and then returns without
// that one, with .Timed_Out, rather than wait for it for as long as it blocks (for ever, it may be). What the handler
// still uses is serve's, not the caller's, who may let go of what it has once serve returns: the config serve was given
// (the test overwrites its strings), and the logger (it no longer gets what the handler logs).
@(test)
serve_returns_without_a_handler_that_blocks_its_thread :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		async.sleep(60 * time.Second) // until the actor is aborted
		time.sleep(4 * time.Second) // and then blocks its thread
		config := task.ctx.instance.envoy.config
		sync.atomic_store(&blocked_run_config_intact, config.namespace == "default" && strings.has_prefix(config.endpoint, "http://127.0.0.1:"))
		log.info("rivet test: the handler serve left logs once serve has returned")
		sync.atomic_store(&blocked_run_ended, mono_ms())
	}}, {})
	defer test_registry_destroy(&registry)
	// What serve says goes here only: that it leaves a task behind is said as an error, which would fail the test.
	captured := Captured_Log{text = make([dynamic]byte, runtime.heap_allocator())}
	defer delete(captured.text)
	Off_Task :: struct {
		registry:    ^Registry,
		config:      Config,
		result:      Error,
		returned_at: i64,
	}
	off := Off_Task{registry = &registry, config = test_config(f)}
	// The caller's strings, which it overwrites once serve has returned.
	off.config.endpoint = strings.clone(off.config.endpoint)
	defer delete(off.config.endpoint)
	off.config.namespace = strings.clone(off.config.namespace)
	defer delete(off.config.namespace)
	runner: ^thread.Thread
	{
		context.logger = {procedure = captured_log_proc, data = &captured, lowest_level = .Debug}
		runner = thread.create_and_start_with_poly_data(&off, proc(off: ^Off_Task) {
			off.result = serve(off.registry, off.config) // off a task
			for &b in transmute([]byte)off.config.endpoint {
				b = 'X'
			}
			for &b in transmute([]byte)off.config.namespace {
				b = 'X'
			}
			sync.atomic_store(&off.returned_at, mono_ms())
		}, context)
	}

	running := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.running_at }, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	time.sleep(300 * time.Millisecond) // into the handler, and past the start's schedule pass
	closed := mono_ms()
	fake_set_mode(f, .Close) // the engine ends the envoy, and serve with it
	until := closed + 3_500
	for sync.atomic_load(&off.returned_at) == 0 && mono_ms() < until {
		time.sleep(5 * time.Millisecond)
	}
	returned := sync.atomic_load(&off.returned_at)
	testing.expectf(t, returned != 0 && returned - closed <= ACTOR_TASKS_GRACE_MS + 1_000, "serve returns once the handler has had its grace: %d ms", returned - closed if returned != 0 else -1)
	testing.expect(t, returned != 0 && sync.atomic_load(&blocked_run_ended) == 0, "without the handler, still blocking")
	result, is_transport := off.result.(Transport_Error)
	testing.expectf(t, is_transport && result == .Timed_Out, "saying so: %v", off.result)
	testing.expect(t, captured_has(&captured, "serve returns with the actors' tasks still running"), "and saying so")

	// The handler ends after the test's asserts; the registry it uses is the test's, so the test waits for it.
	ended := false
	for start := mono_ms(); !ended && mono_ms() - start < 10_000; {
		ended = sync.atomic_load(&blocked_run_ended) != 0
		time.sleep(10 * time.Millisecond)
	}
	testing.expect(t, ended && sync.atomic_load(&blocked_run_config_intact), "the handler left reads serve's copy of the config, not the caller's strings")
	testing.expect(t, ended && !captured_has(&captured, "the handler serve left logs"), "and logs no longer through the caller's logger")
	time.sleep(500 * time.Millisecond) // and for its runtime to wind down
	thread.destroy(runner)
}

@(private = "file")
unwatched_envoy: ^Envoy
@(private = "file")
unwatched_run_ended: i64

// As serve_returns_without_a_handler_that_blocks_its_thread, with the handler on the very thread serve's task is on (its
// runtime has one loop), which holds serve's task up as well: serve returns all the same, and SIGTERM and SIGINT are put
// back as it does, rather than left to a drain no envoy will do, as the session put them back as it ended.
@(test)
serve_puts_the_signals_back_without_a_handler_that_blocks_its_thread :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		sync.atomic_store(&unwatched_envoy, task.ctx.instance.envoy)
		async.sleep(60 * time.Second) // until the actor is aborted
		time.sleep(4 * time.Second) // and then blocks its thread, serve's task's too
		sync.atomic_store(&unwatched_run_ended, mono_ms())
	}}, {})
	defer test_registry_destroy(&registry)
	captured := Captured_Log{text = make([dynamic]byte, runtime.heap_allocator())}
	defer delete(captured.text)
	Off_Task :: struct {
		registry:    ^Registry,
		config:      Config,
		result:      Error,
		returned_at: i64,
	}
	off := Off_Task{registry = &registry, config = test_config(f)}
	sync.atomic_add(&serve_one_loop, 1)
	runner: ^thread.Thread
	{
		context.logger = {procedure = captured_log_proc, data = &captured, lowest_level = .Debug}
		runner = thread.create_and_start_with_poly_data(&off, proc(off: ^Off_Task) {
			off.result = serve(off.registry, off.config) // off a task
			sync.atomic_store(&off.returned_at, mono_ms())
		}, context)
	}

	running := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.running_at }, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	time.sleep(300 * time.Millisecond) // into the handler
	sync.atomic_sub(&serve_one_loop, 1) // its runtime has started
	envoy := sync.atomic_load(&unwatched_envoy)
	watching, _, _ := signals_watching(envoy)
	testing.expect(t, envoy != nil && watching, "a signal has the envoy drain while it serves")
	closed := mono_ms()
	fake_set_mode(f, .Close) // the engine ends the envoy, and serve with it
	for until := closed + 3_500; sync.atomic_load(&off.returned_at) == 0 && mono_ms() < until; {
		time.sleep(5 * time.Millisecond)
	}
	returned := sync.atomic_load(&off.returned_at)
	testing.expectf(t, returned != 0 && returned - closed <= ACTOR_TASKS_GRACE_MS + 1_000, "serve returns: %d ms", returned - closed if returned != 0 else -1)
	testing.expect(t, returned != 0 && sync.atomic_load(&unwatched_run_ended) == 0, "without the handler, still blocking")
	result, is_transport := off.result.(Transport_Error)
	testing.expectf(t, is_transport && result == .Timed_Out, "saying so: %v", off.result)
	still_watching, installed, others := signals_watching(envoy)
	testing.expect(t, !still_watching, "no signal has the envoy drain once serve has returned")
	// Other tests serve at the same time, in this process: serve's handler is put back only once none does.
	testing.expect(t, others > 0 || !installed, "SIGTERM is put back as it was before serve")

	ended := false
	for start := mono_ms(); !ended && mono_ms() - start < 10_000; {
		ended = sync.atomic_load(&unwatched_run_ended) != 0
		time.sleep(10 * time.Millisecond)
	}
	time.sleep(500 * time.Millisecond) // and for its runtime to wind down
	thread.destroy(runner)
}

@(private = "file")
late_blocking_since: i64
@(private = "file")
late_run_ended: i64

// serve's task held up past the session's end (here by a handler blocking serve's own thread for 1.4 s, from as the
// engine ends the envoy), and then the actors' tasks ending in their grace (the handler's cleanup, 600 ms through
// async): serve waits for them, and returns what the session ended with, rather than give up on them as though the grace
// had been counted from the session's end.
@(test)
serve_gives_the_actors_their_grace_from_when_it_stops_them :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 60_000, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		for !aborted(&task.ctx) {
			sync.atomic_store(&late_blocking_since, mono_ms())
			time.sleep(1_400 * time.Millisecond) // blocks serve's thread too
			async.sleep(10 * time.Millisecond)
		}
		async.shield()
		async.sleep(600 * time.Millisecond) // a cleanup, through async
		sync.atomic_store(&late_run_ended, mono_ms())
	}}, {})
	defer test_registry_destroy(&registry)
	captured := Captured_Log{text = make([dynamic]byte, runtime.heap_allocator())}
	defer delete(captured.text)
	Off_Task :: struct {
		registry:    ^Registry,
		config:      Config,
		result:      Error,
		returned_at: i64,
	}
	off := Off_Task{registry = &registry, config = test_config(f)}
	sync.atomic_add(&serve_one_loop, 1)
	runner: ^thread.Thread
	{
		context.logger = {procedure = captured_log_proc, data = &captured, lowest_level = .Debug}
		runner = thread.create_and_start_with_poly_data(&off, proc(off: ^Off_Task) {
			off.result = serve(off.registry, off.config) // off a task
			sync.atomic_store(&off.returned_at, mono_ms())
		}, context)
	}

	running := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.running_at }, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	sync.atomic_sub(&serve_one_loop, 1) // its runtime has started
	// As the handler begins to block its thread (again), the engine ends the envoy.
	time.sleep(100 * time.Millisecond)
	for since := sync.atomic_load(&late_blocking_since); sync.atomic_load(&late_blocking_since) == since; {
		time.sleep(time.Millisecond)
	}
	fake_set_mode(f, .Close)
	for until := mono_ms() + 6_000; sync.atomic_load(&off.returned_at) == 0 && mono_ms() < until; {
		time.sleep(5 * time.Millisecond)
	}
	returned := sync.atomic_load(&off.returned_at)
	ended := sync.atomic_load(&late_run_ended)
	testing.expect(t, returned != 0, "serve returns")
	testing.expectf(t, returned != 0 && ended != 0 && ended <= returned, "once the handler has ended, in its grace: ended %d ms before serve returned (-1: not by then)", returned - ended if ended != 0 && returned != 0 else -1)
	result, is_transport := off.result.(Transport_Error)
	testing.expectf(t, !(is_transport && result == .Timed_Out), "not giving up on it: %v", off.result)
	testing.expect(t, !captured_has(&captured, "left behind"), "nor saying so")
	thread.destroy(runner)
}

@(private = "file")
lost_socket_hooks: int

// A raw websocket open to an actor when the engine holds the envoy lost: the connection's end has the actor let the
// websocket go, but the actor is lost (the engine has given it to another envoy), and none of its user's code runs any
// more: not on_socket_close, nor on_disconnect. The close was queued before the actor was aborted, and ran the hooks.
@(test)
lost_actor_runs_no_socket_hooks :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 1_500, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	f.open_socket = true
	sync.atomic_store(&lost_socket_hooks, 0)
	registry: Registry
	test_registry(&registry, {
		on_websocket = proc(ctx: ^Context, vars: ^Drainer_Vars, conn: ^Conn) -> Error { return nil },
		on_socket_close = proc(ctx: ^Context, vars: ^Drainer_Vars, conn: ^Conn, code: u16, reason: string) {
			sync.atomic_add(&lost_socket_hooks, 1)
		},
		on_disconnect = proc(ctx: ^Context, vars: ^Drainer_Vars, conn: ^Conn) {
			sync.atomic_add(&lost_socket_hooks, 1)
		},
	}, {})
	defer test_registry_destroy(&registry)
	s := Served{registry = &registry, config = test_config(f)}
	served_start(&s)
	defer served_join(t, &s)

	opened := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.socket_open_at if f.alarm_acked_at != 0 else 0 }, 10_000)
	testing.expect(t, opened != 0, "the actor runs, and takes a raw websocket")
	fake_set_mode(f, .Silent)
	closed := fake_wait(f, proc(f: ^Fake_Engine) -> i64 { return f.closed_at }, 4_000)
	testing.expect(t, closed != 0, "the envoy leaves the silent connection, and loses the actor")
	time.sleep(500 * time.Millisecond)
	testing.expectf(t, sync.atomic_load(&lost_socket_hooks) == 0, "no socket hook runs on the lost actor: %d did", sync.atomic_load(&lost_socket_hooks))

	returned := served_drain(&s, 3_000)
	testing.expect(t, returned != 0, "serve returns")
}

@(private = "file")
stalled_send: bool

// A connection whose peer takes nothing more (a network that drops everything) while the envoy writes to it: a write
// waits no longer than the engine is held to be there, and the envoy loses its actors at the lost threshold, rather
// than once the write has waited its 30 s.
@(test)
write_to_a_stalled_peer_waits_no_longer_than_the_lost_threshold :: proc(t: ^testing.T) {
	f := fake_start(t, {envoy_lost_threshold = 1_500, actor_stop_threshold = 1_000})
	defer fake_destroy(f)
	sync.atomic_store(&stalled_send, false)
	registry: Registry
	test_registry(&registry, {run = proc(task: ^Task) {
		for !sync.atomic_load(&stalled_send) {
			if async.sleep(10 * time.Millisecond) != nil {
				return
			}
		}
		// A request larger than the socket's buffers, which the peer does not read: its write waits.
		big := strings.repeat("x", 8 << 20, runtime.heap_allocator())
		defer delete(big, runtime.heap_allocator())
		_, _ = sql_execute(&task.ctx, "SELECT length(?)", big)
	}}, {})
	defer test_registry_destroy(&registry)
	captured: Captured_Log
	s := Served{registry = &registry, config = test_config(f), log = &captured, quiet = true}
	served_start(&s)
	defer served_join(t, &s)

	running := fake_wait(f, fake_settled, 10_000)
	testing.expect(t, running != 0, "the actor runs")
	fake_set_mode(f, .Stall)
	last_ping := fake_seen(f, proc(f: ^Fake_Engine) -> i64 { return f.last_ping_at })
	sync.atomic_store(&stalled_send, true)
	lost_at: i64
	for until := mono_ms() + 6_000; lost_at == 0 && mono_ms() < until; {
		if captured_has(&captured, "the engine holds this envoy lost") {
			lost_at = mono_ms()
		}
		time.sleep(5 * time.Millisecond)
	}
	testing.expectf(t, lost_at != 0 && lost_at - last_ping <= 1_500 + 700, "the envoy loses its actors at the lost threshold, 1500 ms after the last ping: %d ms", lost_at - last_ping if lost_at != 0 else -1)

	returned := served_drain(&s, 3_000)
	testing.expect(t, returned != 0, "serve returns")
}

// With no engine in the environment, start serves nothing and says so, as RivetKit's start fails without an endpoint.
@(test)
start_without_an_engine_serves_nothing :: proc(t: ^testing.T) {
	before, had := os.lookup_env("RIVET_ENDPOINT", context.temp_allocator)
	testing.expect(t, os.unset_env("RIVET_ENDPOINT"))
	defer if had {
		testing.expect(t, os.set_env("RIVET_ENDPOINT", before) == nil)
	}
	registry: Registry
	missing, is_config := start(&registry).(Config_Error)
	testing.expect(t, is_config && missing == .Not_Configured)
	testing.expect_value(t, error_string(Config_Error.Not_Configured), "config: Not_Configured")
}

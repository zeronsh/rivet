package rivet

import "base:runtime"
import "core:fmt"
import "core:log"
import "core:strconv"
import "core:strings"
import "core:sys/posix"
import "pkg:github.com/zeronsh/odinlibs/async"
import "protocol"

/*
What an envoy keeps in its state file (Config.state_path, RIVET_ENVOY_STATE), so that a process started after one that
was killed takes the actors that one hosted back at once, rather than once the engine holds it lost.

The engine keeps a disconnected envoy's actors for its lost threshold (`pegboard.node_lost_threshold`, 40 s unless set),
since the envoy may come back with them. An envoy under a new key never does: RivetKit 3.1.2's takes a new random key
every time it starts, as this one does without a state file, so its actors are given to another envoy only once that
threshold has passed, and every request for them waits until then. With a state file, the envoy keeps its key from one
process to the next, with the actors it hosts, by generation. Once the engine has said Init to the next process, under
that key, the envoy reports each generation the last one hosted stopped. The engine ends each of those epochs at once
(it applies an envoy's report to the epoch it names only, and while it expects one), and starts the actor again as the
next request for it comes, here or on another envoy.

The file is held locked (fcntl) while the process runs: a second process given the same file refuses to start, since
two envoys under one key would each be taken for the other. It is written in place as what it says changes, at most once
for each turn of the engine's connection; nothing is synced, as it is for a process killed, not a machine (whose page
cache dies with it, and then the actors are taken back as without a file).

	rivet envoy state 1
	key <envoy key>
	actor <actor id> <generation>
*/

@(private)
Envoy_State :: struct {
	fd:      posix.FD, // -1 without a file
	orphans: [dynamic]Hosted, // what the process before this one hosted, to report stopped
	written: [dynamic]byte, // what the file says
	failed:  bool, // a write failed, which is said once
	seen:    State_Seen, // what the hosted set was judged by when last written
}

// Changes whenever what the file says may: an instance made raises next_serial, one stopped leaves `instances`, one
// freed leaves `retired`, and the orphans are only ever cleared. A new key clears it (keep_session).
@(private)
State_Seen :: struct {
	next_serial: u64,
	instances:   int,
	retired:     int,
	orphans:     int,
}

@(private)
Hosted :: struct {
	actor_id:   string,
	generation: u32,
}

@(private)
STATE_HEADER :: "rivet envoy state 1"

// Opens the state file, if there is one, and takes the envoy's key from it, or a new one: false, and said, if the file
// cannot be opened, or another process holds it.
@(private)
state_open :: proc(envoy: ^Envoy) -> bool {
	heap := runtime.heap_allocator()
	state := &envoy.state
	state.fd = -1
	state.orphans = make([dynamic]Hosted, heap)
	state.written = make([dynamic]byte, heap)
	path := envoy.config.state_path
	if path == "" {
		envoy.key = new_envoy_key()
		return true
	}
	fd := posix.open(strings.clone_to_cstring(path, context.temp_allocator), {.RDWR, .CREAT, .CLOEXEC}, posix.mode_t{.IRUSR, .IWUSR})
	if fd < 0 {
		log.errorf("rivet: cannot open the envoy state file %s: %s", path, posix.strerror(posix.errno()))
		return false
	}
	lock := posix.flock {
		l_type = .WRLCK,
	}
	if posix.fcntl(fd, .SETLK, &lock) == -1 {
		log.errorf("rivet: another process holds the envoy state file %s: %s", path, posix.strerror(posix.errno()))
		posix.close(fd)
		return false
	}
	state.fd = fd
	text := state_read(fd)
	lines := text
	first := true
	for line in strings.split_lines_iterator(&lines) {
		if first {
			first = false
			if line != STATE_HEADER {
				log.warnf("rivet: the envoy state file %s is not one: starting it anew", path)
				break
			}
			continue
		}
		fields := strings.fields(line, context.temp_allocator)
		switch {
		case len(fields) == 2 && fields[0] == "key" && envoy.key == "":
			envoy.key = strings.clone(fields[1], heap)
		case len(fields) == 3 && fields[0] == "actor":
			if generation, ok := strconv.parse_u64(fields[2]); ok && generation <= u64(max(u32)) {
				append(&state.orphans, Hosted{actor_id = strings.clone(fields[1], heap), generation = u32(generation)})
			}
		}
	}
	if envoy.key == "" {
		envoy.key = new_envoy_key()
		clear(&state.orphans) // hosted under no key this envoy has
	}
	if len(state.orphans) > 0 {
		log.infof("rivet: the process before this one hosted %d actors; they are reported stopped once the engine is reached", len(state.orphans))
	}
	state_save(envoy)
	return true
}

@(private = "file")
state_read :: proc(fd: posix.FD) -> string {
	buf := make([dynamic]byte, context.temp_allocator)
	chunk: [4096]byte
	for {
		n := posix.read(fd, raw_data(chunk[:]), len(chunk))
		if n <= 0 {
			break
		}
		append(&buf, ..chunk[:n])
	}
	return string(buf[:])
}

// Reports the generations the process before this one hosted stopped, now that the engine has said Init: called with
// the envoy's mutex held.
@(private)
state_report_orphans_locked :: proc(envoy: ^Envoy) {
	state := &envoy.state
	if len(state.orphans) == 0 {
		return
	}
	events := make([]protocol.Event_Wrapper, len(state.orphans), context.temp_allocator)
	for orphan, i in state.orphans {
		events[i] = {
			checkpoint = {actor_id = orphan.actor_id, generation = orphan.generation, index = 0},
			inner = protocol.Event_Actor_State_Update{state = protocol.Actor_State_Stopped{code = .Ok}},
		}
	}
	enqueue_locked(envoy, protocol.To_Rivet_Events(events))
	log.infof("rivet: reported %d actors the process before this one hosted stopped", len(state.orphans))
	for orphan in state.orphans {
		delete(orphan.actor_id, runtime.heap_allocator())
	}
	clear(&state.orphans)
}

// Writes the state file, if what it says has changed: the envoy's key, and every generation the engine may yet take
// for running here, which is every instance not freed (a stopped one is kept until its stop is acknowledged).
@(private)
state_save :: proc(envoy: ^Envoy) {
	state := &envoy.state
	if state.fd < 0 {
		return
	}
	write_hosted :: proc(b: ^strings.Builder, actor_id: string, generation: u32) {
		fmt.sbprintf(b, "actor %s %d\n", actor_id, generation)
	}
	async.mutex_lock(&envoy.mutex)
	seen := State_Seen{envoy.next_serial, len(envoy.instances), len(envoy.retired), len(state.orphans)}
	if seen == state.seen && !state.failed && len(state.written) > 0 {
		async.mutex_unlock(&envoy.mutex)
		return
	}
	state.seen = seen
	b := strings.builder_make(context.temp_allocator)
	strings.write_string(&b, STATE_HEADER)
	strings.write_string(&b, "\nkey ")
	strings.write_string(&b, envoy.key)
	strings.write_byte(&b, '\n')
	for orphan in state.orphans {
		write_hosted(&b, orphan.actor_id, orphan.generation)
	}
	for _, instance in envoy.instances {
		write_hosted(&b, instance.ctx.actor_id, instance.ctx.generation)
	}
	for instance in envoy.retired {
		write_hosted(&b, instance.ctx.actor_id, instance.ctx.generation)
	}
	async.mutex_unlock(&envoy.mutex)
	text := strings.to_string(b)
	if text == string(state.written[:]) {
		return
	}
	ok := posix.pwrite(state.fd, raw_data(text), len(text), 0) == len(text) && posix.ftruncate(state.fd, posix.off_t(len(text))) == .OK
	if !ok {
		if !state.failed {
			log.warnf("rivet: cannot write the envoy state file %s: %s", envoy.config.state_path, posix.strerror(posix.errno()))
		}
		state.failed = true
		clear(&state.written) // and written again next time
		return
	}
	state.failed = false
	clear(&state.written)
	append(&state.written, ..transmute([]byte)text)
}

@(private)
state_close :: proc(envoy: ^Envoy) {
	state := &envoy.state
	if state.fd >= 0 {
		posix.close(state.fd) // and the lock with it
		state.fd = -1
	}
	for orphan in state.orphans {
		delete(orphan.actor_id, runtime.heap_allocator())
	}
	delete(state.orphans)
	delete(state.written)
}

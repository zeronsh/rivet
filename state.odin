package rivet

import "base:runtime"
import "core:encoding/uuid"
import "core:log"
import "core:net"
import "core:path/filepath"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:sync"
import "core:sys/posix"
import "core:thread"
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
that key, the envoy reports each generation the last one hosted stopped. The engine ends each of those epochs at once,
if it is still the actor's (it applies an envoy's report to the epoch it names only, and while it expects one), and
starts the actor again as the next request for it comes, here or on another envoy. It acknowledges every report it
reads, applied or not (an epoch already ended, an actor since destroyed or never known): an acknowledgement says only
that the report arrived, which is all the envoy waits for. Until then the report is kept, in the file too, and made
again on the next connection; a report made on ORPHAN_LOST_CONNECTIONS connections that each ended before it was
acknowledged (the engine ends a connection over a report it cannot read) is let go of. A start the engine replays for a
generation reported stopped, or an older one, is dropped: that generation has ended.

The file is for one host and the processes on it, one at a time: it is on local disk and never copied. Two processes
under one key would each be taken for the other. So a process holds `<file>.lock` locked (flock) while it runs, and a
second one given the same file, in this process or another, refuses to start. The lock file is never deleted, by the
envoy or anyone: a process holds its lock on the file it opened, and one deleted or replaced while it is held leaves
the next process to lock another file at the path and start too. A process takes the lock only on the file still at
the path once it has locked it, so that one deleted or replaced as it is locked is not taken for held. A lock holds only within one kernel, so
the file also says which host and which boot of it wrote it, and for which engine, namespace and pool: a file written
elsewhere (a restored snapshot, a volume attached to another machine, a copy) or before the machine last started is not
taken back, and the process starts under a new key, as without a file. So is a file that is not one, or is damaged.

It is written whole, to `<file>.tmp`, synced, and renamed over the file, and the directory synced, so that a crash at any
point leaves the last file or the next: on a thread of its own, so that the engine's connection never waits for the disk,
and at most once for each turn of that connection. Values are percent-encoded, as in a URL.

	rivet envoy state 1
	key <envoy key, a UUID>
	host <host name>
	boot <boot id>
	endpoint <engine endpoint>
	namespace <namespace>
	pool <pool>
	actor <actor id> <generation>
*/

when ODIN_OS == .Darwin {
	foreign import libc "system:System"
} else {
	foreign import libc "system:c"
}

@(private, default_calling_convention = "c")
foreign libc {
	flock :: proc(fd: posix.FD, operation: i32) -> i32 ---
}

@(private)
LOCK_EX :: 2
@(private)
LOCK_NB :: 4

@(private)
STATE_HEADER :: "rivet envoy state 1"

// How long after a write that failed the file is written again, if nothing it says has changed.
@(private = "file")
STATE_RETRY_MS :: 1_000

@(private)
Envoy_State :: struct {
	path:        string, // "" without a file
	lock_fd:     posix.FD, // <path>.lock, held locked while the process runs; -1 without
	lock_id:     State_Lock_Id,
	dir_fd:      posix.FD, // the file's directory, synced as the file is renamed into it
	identity:    [State_Field]string, // this process's, percent-encoded: what a file must say to be taken back
	orphans:     [dynamic]Orphan, // what the process before this one hosted, until the engine acknowledges its stop
	floors:      map[string]u32, // by actor: the highest generation reported stopped, whose starts are dropped
	submitted:   [dynamic]byte, // what was last given the writer
	seen:        State_Seen, // what the hosted set was judged by when last written
	retry_at_ms: i64, // mono_ms
	writer:      ^thread.Thread,
	writing:     State_Writing,
}

// Between state_save and the writer's thread.
@(private)
State_Writing :: struct {
	mutex:    sync.Mutex,
	cond:     sync.Cond,
	next:     [dynamic]byte,
	has_next: bool,
	stop:     bool,
	failed:   bool, // the last write failed: said once, until one succeeds
}

// Changes whenever what the file says may: an instance made raises next_serial, one stopped leaves `instances`, one
// freed leaves `retired`, and orphans are only ever let go. A new key clears it (state_new_key_locked).
@(private)
State_Seen :: struct {
	next_serial: u64,
	instances:   int,
	retired:     int,
	orphans:     int,
}

// What nothing hosted is not, so that the file is written the first time it is looked at, and after a new key.
@(private = "file")
STATE_UNSEEN :: State_Seen{orphans = -1}

@(private)
Orphan :: struct {
	actor_id:       string,
	generation:     u32,
	reported:       bool, // on this connection, and not yet acknowledged
	unacknowledged: int, // connections that ended with the report made on them and not acknowledged
}

// How many connections may end with an orphan's report made on them and not acknowledged before it is let go of. The
// engine acknowledges every report it reads, within milliseconds; one it cannot read instead ends the connection (an id
// it cannot parse, say), and would on every connection, for ever, were the report made again on each.
@(private)
ORPHAN_LOST_CONNECTIONS :: 3

@(private)
State_Field :: enum {
	Host,
	Boot,
	Endpoint,
	Namespace,
	Pool,
}

@(private = "file")
STATE_FIELD_NAMES := [State_Field]string {
	.Host      = "host",
	.Boot      = "boot",
	.Endpoint  = "endpoint",
	.Namespace = "namespace",
	.Pool      = "pool",
}

@(private = "file")
STATE_FIELD_MISMATCH := [State_Field]string {
	.Host      = "it was written on another host",
	.Boot      = "it was written before this machine last started, or on another one",
	.Endpoint  = "it was written for another engine endpoint",
	.Namespace = "it was written for another namespace",
	.Pool      = "it was written for another pool",
}

@(private)
State_Lock_Id :: struct {
	dev, ino: u64,
}

// The lock files this process holds: flock holds between two descriptions of one file in one process too, but this
// says so whatever the file system does.
@(private = "file")
held_locks: [dynamic]State_Lock_Id
@(private = "file")
held_locks_mutex: sync.Mutex

// Opens the state file, if there is one, and takes the envoy's key from it, or a new one: false, and said, if it cannot
// be opened or locked. state_close undoes it, either way.
@(private)
state_open :: proc(envoy: ^Envoy) -> bool {
	heap := runtime.heap_allocator()
	state := &envoy.state
	state.lock_fd, state.dir_fd = -1, -1
	state.orphans = make([dynamic]Orphan, heap)
	state.floors = make(map[string]u32, heap)
	state.submitted = make([dynamic]byte, heap)
	state.writing.next = make([dynamic]byte, heap)
	path := envoy.config.state_path
	if path == "" {
		envoy.key = new_envoy_key()
		return true
	}
	state.path = strings.clone(path, heap)
	if !state_lock(state) {
		return false
	}
	dir := filepath.dir(path)
	if dir == "" {
		dir = "."
	}
	state.dir_fd = posix.open(strings.clone_to_cstring(dir, context.temp_allocator), {.CLOEXEC, .DIRECTORY})
	if state.dir_fd < 0 {
		log.errorf("rivet: cannot open the envoy state file's directory %s: %s", dir, posix.strerror(posix.errno()))
		return false
	}
	text, read_ok := state_read(path)
	if !read_ok {
		log.errorf("rivet: cannot read the envoy state file %s: %s", path, posix.strerror(posix.errno()))
		return false
	}
	state.identity = state_identity(envoy.config)
	key, orphans, why := state_parse(text, state.identity)
	switch {
	case why == "" && state.identity[.Boot] == "":
		log.warnf("rivet: not taking the envoy state file %s back: this machine's boot cannot be told from another; starting it anew under a new key", path)
		envoy.key = new_envoy_key()
	case why == "":
		envoy.key = strings.clone(key, heap)
		for orphan in orphans {
			append(&state.orphans, Orphan{actor_id = strings.clone(orphan.actor_id, heap), generation = orphan.generation})
			state_raise_floor(state, orphan.actor_id, orphan.generation)
		}
		if len(state.orphans) > 0 {
			log.infof("rivet: the process before this one hosted %d actors; they are reported stopped once the engine is reached", len(state.orphans))
		}
	case:
		if text != "" {
			log.warnf("rivet: not taking the envoy state file %s back: %s; starting it anew under a new key", path, why)
		}
		envoy.key = new_envoy_key()
	}
	state.seen = STATE_UNSEEN
	state.writer = thread.create_and_start_with_poly_data(state, state_writer, context)
	if state.writer == nil {
		log.errorf("rivet: cannot start the envoy state file's writer")
		return false
	}
	state_save(envoy)
	return true
}

// How many times the lock file is opened and locked before giving up on its being deleted or replaced each time.
@(private = "file")
STATE_LOCK_TRIES :: 8

// Called between the lock file's open and its flock, on this thread: for a test to delete or replace the file there.
@(private, thread_local)
state_lock_between: proc(lock_path: string)

// Locks `<file>.lock`, which is never deleted: a lock on a file deleted or replaced while it is held is no lock on the
// file at the path, which the next process opens, and locks too. The file at the path is locked, then, and only if it
// is still the one at the path once locked, as it may not be if it was deleted or replaced between the open and the
// flock (the file locked is then let go of, and the path opened again).
@(private = "file")
state_lock :: proc(state: ^Envoy_State) -> bool {
	lock_path := strings.concatenate({state.path, ".lock"}, context.temp_allocator)
	lock_cpath := strings.clone_to_cstring(lock_path, context.temp_allocator)
	for _ in 0 ..< STATE_LOCK_TRIES {
		fd := posix.open(lock_cpath, {.RDWR, .CREAT, .CLOEXEC}, {.IRUSR, .IWUSR})
		if fd < 0 {
			log.errorf("rivet: cannot open the envoy state file's lock %s: %s", lock_path, posix.strerror(posix.errno()))
			return false
		}
		if between := state_lock_between; between != nil {
			between(lock_path)
		}
		stat: posix.stat_t
		if posix.fstat(fd, &stat) != .OK {
			log.errorf("rivet: cannot open the envoy state file's lock %s: %s", lock_path, posix.strerror(posix.errno()))
			posix.close(fd)
			return false
		}
		id := State_Lock_Id{u64(stat.st_dev), u64(stat.st_ino)}
		sync.mutex_lock(&held_locks_mutex)
		if slice.contains(held_locks[:], id) {
			sync.mutex_unlock(&held_locks_mutex)
			log.errorf("rivet: another envoy in this process holds the envoy state file %s", state.path)
			posix.close(fd)
			return false
		}
		if flock(fd, LOCK_EX | LOCK_NB) != 0 {
			errno := posix.errno()
			sync.mutex_unlock(&held_locks_mutex)
			if errno == .EWOULDBLOCK || errno == .EAGAIN {
				log.errorf("rivet: another process holds the envoy state file %s", state.path)
			} else {
				log.errorf("rivet: cannot lock the envoy state file's lock %s: %s", lock_path, posix.strerror(errno))
			}
			posix.close(fd)
			return false
		}
		at_path: posix.stat_t
		if posix.stat(lock_cpath, &at_path) == .OK {
			if (State_Lock_Id{u64(at_path.st_dev), u64(at_path.st_ino)}) == id {
				if held_locks == nil {
					held_locks = make([dynamic]State_Lock_Id, runtime.heap_allocator())
				}
				append(&held_locks, id)
				sync.mutex_unlock(&held_locks_mutex)
				state.lock_fd, state.lock_id = fd, id
				return true
			}
		} else if posix.errno() != .ENOENT {
			sync.mutex_unlock(&held_locks_mutex)
			log.errorf("rivet: cannot look at the envoy state file's lock %s: %s", lock_path, posix.strerror(posix.errno()))
			posix.close(fd)
			return false
		}
		sync.mutex_unlock(&held_locks_mutex)
		posix.close(fd) // the file locked is no longer the one at the path: let go of it, and open the path again
	}
	log.errorf("rivet: cannot lock the envoy state file's lock %s: it was deleted or replaced each time it was locked (it must not be deleted)", lock_path)
	return false
}

// The whole file, "" if there is none: false if it cannot be read.
@(private = "file")
state_read :: proc(path: string) -> (text: string, ok: bool) {
	fd := posix.open(strings.clone_to_cstring(path, context.temp_allocator), {.CLOEXEC})
	if fd < 0 {
		return "", posix.errno() == .ENOENT
	}
	defer posix.close(fd)
	buf := make([dynamic]byte, context.temp_allocator)
	chunk: [4096]byte
	for {
		n := posix.read(fd, raw_data(chunk[:]), len(chunk))
		if n < 0 {
			if posix.errno() == .EINTR {
				continue
			}
			return "", false
		}
		if n == 0 {
			break
		}
		append(&buf, ..chunk[:n])
	}
	return string(buf[:]), true
}

// What this process writes, percent-encoded, and what a file must say to be taken back. The boot is "" where it cannot
// be told, and then no file is.
@(private)
state_identity :: proc(config: Config) -> (identity: [State_Field]string) {
	heap := runtime.heap_allocator()
	uts: posix.utsname
	host := ""
	if posix.uname(&uts) >= 0 {
		host = strings.clone_from_cstring(cstring(raw_data(uts.nodename[:])), context.temp_allocator)
	}
	identity[.Host] = state_encode(host, heap)
	identity[.Boot] = state_encode(boot_id(), heap)
	identity[.Endpoint] = state_encode(config.endpoint, heap)
	identity[.Namespace] = state_encode(config.namespace, heap)
	identity[.Pool] = state_encode(config.pool, heap)
	return
}

// What tells this boot of the machine from every other, in the temp allocator: "" if nothing can.
@(private)
boot_id :: proc() -> string {
	when ODIN_OS == .Linux {
		text, ok := state_read("/proc/sys/kernel/random/boot_id")
		return strings.trim_space(text) if ok else ""
	} else when ODIN_OS == .Darwin {
		id: [64]byte
		size := uint(len(id))
		if sysctlbyname("kern.bootsessionuuid", raw_data(id[:]), &size, nil, 0) == 0 {
			return strings.clone_from_cstring(cstring(raw_data(id[:])), context.temp_allocator)
		}
		return ""
	} else {
		return ""
	}
}

when ODIN_OS == .Darwin {
	@(private = "file", default_calling_convention = "c")
	foreign libc {
		sysctlbyname :: proc(name: cstring, oldp: rawptr, oldlenp: ^uint, newp: rawptr, newlen: uint) -> i32 ---
	}
}

// Takes a state file back: its key and the generations hosted under it, in the temp allocator, or why not.
@(private)
state_parse :: proc(text: string, identity: [State_Field]string) -> (key: string, orphans: []Orphan, why: string) {
	if text == "" {
		return "", nil, "it is empty"
	}
	if !strings.has_suffix(text, "\n") {
		return "", nil, "it is damaged"
	}
	hosted := make([dynamic]Orphan, context.temp_allocator)
	found: [State_Field]Maybe(string)
	lines := text
	first := true
	line_loop: for line in strings.split_lines_iterator(&lines) {
		if first {
			first = false
			if line != STATE_HEADER {
				return "", nil, "it is not one"
			}
			continue
		}
		name, _, value := strings.partition(line, " ")
		switch name {
		case "key":
			if key != "" {
				return "", nil, "it is damaged"
			}
			if _, err := uuid.read(value); err != nil {
				return "", nil, "its key is not a UUID"
			}
			key = value
			continue line_loop
		case "actor":
			encoded, _, generation_text := strings.partition(value, " ")
			actor_id, decoded := net.percent_decode(encoded, context.temp_allocator)
			generation, parsed := strconv.parse_u64_of_base(generation_text, 10)
			if !decoded || actor_id == "" || !parsed || generation > u64(max(u32)) {
				return "", nil, "it is damaged"
			}
			if !actor_id_valid(actor_id) {
				return "", nil, "an actor id in it is not one the engine makes"
			}
			// As the engine writes it, which is how its commands name the actor.
			append(&hosted, Orphan{actor_id = strings.to_lower(actor_id, context.temp_allocator), generation = u32(generation)})
			continue line_loop
		}
		for field_name, field in STATE_FIELD_NAMES {
			if name == field_name {
				if _, has := found[field].?; has {
					return "", nil, "it is damaged"
				}
				found[field] = value
				continue line_loop
			}
		}
		return "", nil, "it is damaged"
	}
	if key == "" {
		return "", nil, "it is damaged"
	}
	for value, field in found {
		said, has := value.?
		if !has {
			return "", nil, "it is damaged"
		}
		if said != identity[field] {
			return "", nil, STATE_FIELD_MISMATCH[field]
		}
	}
	return key, hosted[:], ""
}

// Whether `id` is an actor id as the engine makes one, and reads one (rivet_util_id's Id::from_str): 30 base36 digits,
// least significant first, either case, of a number of 19 bytes, of which the first, the least significant, is the
// version, 1. The engine ends the connection an event naming anything else comes on ("unsupported ID version: 255",
// say), every time it comes.
@(private)
actor_id_valid :: proc(id: string) -> bool {
	if len(id) != 30 {
		return false
	}
	value: [19]byte // least significant first
	for i := len(id) - 1; i >= 0; i -= 1 {
		digit: u32
		switch c := id[i]; c {
		case '0' ..= '9':
			digit = u32(c - '0')
		case 'a' ..= 'z':
			digit = u32(c - 'a') + 10
		case 'A' ..= 'Z':
			digit = u32(c - 'A') + 10
		case:
			return false
		}
		carry := digit
		for &b in value {
			v := u32(b) * 36 + carry
			b = u8(v & 0xFF)
			carry = v >> 8
		}
		if carry != 0 {
			return false // more than 19 bytes
		}
	}
	return value[0] == 1
}

@(private)
state_raise_floor :: proc(state: ^Envoy_State, actor_id: string, generation: u32) {
	if floor, has := state.floors[actor_id]; has {
		state.floors[actor_id] = max(floor, generation)
	} else {
		state.floors[strings.clone(actor_id, runtime.heap_allocator())] = generation
	}
}

// Whether a start for this generation is for one the envoy reported stopped, or an older one: called with the envoy's
// mutex held.
@(private)
state_below_floor_locked :: proc(envoy: ^Envoy, actor_id: string, generation: u32) -> bool {
	floor, has := envoy.state.floors[actor_id]
	return has && generation <= floor
}

// Reports the generations the process before this one hosted stopped, now that the engine has said Init: called with
// the envoy's mutex held. They are kept until the engine acknowledges them.
@(private)
state_report_orphans_locked :: proc(envoy: ^Envoy) {
	state := &envoy.state
	if len(state.orphans) == 0 {
		return
	}
	events := make([]protocol.Event_Wrapper, len(state.orphans), context.temp_allocator)
	for &orphan, i in state.orphans {
		orphan.reported = true
		events[i] = {
			checkpoint = {actor_id = orphan.actor_id, generation = orphan.generation, index = 0},
			inner = protocol.Event_Actor_State_Update{state = protocol.Actor_State_Stopped{code = .Ok}},
		}
	}
	enqueue_locked(envoy, protocol.To_Rivet_Events(events))
	log.infof("rivet: reported %d actors the process before this one hosted stopped", len(state.orphans))
}

// The engine has acknowledged events up to a checkpoint: an orphan's stop among them has arrived, and is let go. The
// engine acknowledges a report whether or not it applied it, so this says nothing of whether the actor's epoch ended
// here. Called with the envoy's mutex held.
@(private)
state_acknowledged_locked :: proc(envoy: ^Envoy, checkpoint: protocol.Actor_Checkpoint) {
	state := &envoy.state
	#reverse for orphan, i in state.orphans {
		if orphan.reported && orphan.actor_id == checkpoint.actor_id && orphan.generation == checkpoint.generation {
			log.infof("rivet: the engine acknowledged the report that actor %s generation %d stopped", orphan.actor_id, orphan.generation)
			delete(orphan.actor_id, runtime.heap_allocator())
			ordered_remove(&state.orphans, i)
		}
	}
}

// The connection the orphans were reported on is gone: they are reported again on the next, unless this is the
// ORPHAN_LOST_CONNECTIONS-th connection that ended with an orphan's report on it and not acknowledged, which lets go
// of it (its floor stays). Called with the envoy's mutex held.
//
// A report let go of leaves the engine holding that generation on this envoy's key, which it is never told has ended:
// worse than no state file, under which the old key is held lost after the lost threshold, and its actors moved on. So
// if nothing else is hosted here, the envoy takes a new key, and the engine holds the old one lost, as without a file.
// If actors are hosted under the key, it is kept, as they would be lost with it: the generation let go of is left to
// the engine, as it was before the report was made, and to the next key the envoy takes (when it is held lost, or the
// next process starts without the file).
@(private)
state_session_lost_locked :: proc(envoy: ^Envoy) {
	state := &envoy.state
	let_go := false
	for i := len(state.orphans) - 1; i >= 0; i -= 1 {
		orphan := &state.orphans[i]
		if !orphan.reported {
			continue
		}
		orphan.reported = false
		orphan.unacknowledged += 1
		if orphan.unacknowledged >= ORPHAN_LOST_CONNECTIONS {
			log.warnf("rivet: letting go of the report that actor %s generation %d stopped: %d connections ended with it made and not acknowledged", orphan.actor_id, orphan.generation, orphan.unacknowledged)
			delete(orphan.actor_id, runtime.heap_allocator())
			ordered_remove(&state.orphans, i)
			let_go = true
		}
	}
	if let_go && len(envoy.instances) == 0 && len(envoy.retired) == 0 {
		log.warn("rivet: taking a new key, so that the engine holds the old one lost, and moves on what it holds there")
		take_new_key_locked(envoy)
	}
}

// The envoy has taken a new key: what it hosted under the old one the engine has given up on. Called with the envoy's
// mutex held.
@(private)
state_new_key_locked :: proc(envoy: ^Envoy) {
	state := &envoy.state
	for orphan in state.orphans {
		delete(orphan.actor_id, runtime.heap_allocator())
	}
	clear(&state.orphans)
	state.seen = STATE_UNSEEN // written again, with the new key
}

// Has the state file written, if what it says has changed: the envoy's key, and every generation the engine may yet
// take for running here, which is every instance not freed (a stopped one is kept until its stop is acknowledged), and
// every orphan whose stop it has not acknowledged. The text is made under the envoy's mutex, as the instances' ids are
// theirs, and freed with them; that is a copy of each id, no more. The writer's thread writes it.
@(private)
state_save :: proc(envoy: ^Envoy) {
	state := &envoy.state
	if state.writer == nil {
		return
	}
	sync.mutex_lock(&state.writing.mutex)
	failed := state.writing.failed
	sync.mutex_unlock(&state.writing.mutex)
	now := mono_ms()
	b: strings.Builder
	{
		async.mutex_lock(&envoy.mutex)
		defer async.mutex_unlock(&envoy.mutex)
		seen := State_Seen{envoy.next_serial, len(envoy.instances), len(envoy.retired), len(state.orphans)}
		if seen == state.seen && (!failed || now < state.retry_at_ms) {
			return
		}
		state.seen = seen
		b = strings.builder_make(0, len(state.submitted) + 64, context.temp_allocator)
		strings.write_string(&b, STATE_HEADER)
		strings.write_string(&b, "\nkey ")
		strings.write_string(&b, envoy.key)
		strings.write_byte(&b, '\n')
		for value, field in state.identity {
			strings.write_string(&b, STATE_FIELD_NAMES[field])
			strings.write_byte(&b, ' ')
			strings.write_string(&b, value)
			strings.write_byte(&b, '\n')
		}
		for orphan in state.orphans {
			write_hosted(&b, orphan.actor_id, orphan.generation)
		}
		for _, instance in envoy.instances {
			write_hosted(&b, instance.ctx.actor_id, instance.ctx.generation)
		}
		for instance in envoy.retired {
			write_hosted(&b, instance.ctx.actor_id, instance.ctx.generation)
		}
	}
	text := b.buf[:]
	if !failed && slice.equal(text, state.submitted[:]) {
		return
	}
	if failed {
		state.retry_at_ms = now + STATE_RETRY_MS
	}
	clear(&state.submitted)
	append(&state.submitted, ..text)
	sync.mutex_lock(&state.writing.mutex)
	clear(&state.writing.next)
	append(&state.writing.next, ..text)
	state.writing.has_next = true
	sync.cond_signal(&state.writing.cond)
	sync.mutex_unlock(&state.writing.mutex)

	write_hosted :: proc(b: ^strings.Builder, actor_id: string, generation: u32) {
		strings.write_string(b, "actor ")
		write_encoded(b, actor_id)
		strings.write_byte(b, ' ')
		strings.write_u64(b, u64(generation))
		strings.write_byte(b, '\n')
	}
}

// Percent-encodes all but what a URL leaves as is, as net.percent_decode reads it.
@(private = "file")
write_encoded :: proc(b: ^strings.Builder, value: string) {
	HEX := "0123456789ABCDEF"
	for i in 0 ..< len(value) {
		c := value[i]
		switch c {
		case 'A' ..= 'Z', 'a' ..= 'z', '0' ..= '9', '-', '.', '_', '~':
			strings.write_byte(b, c)
		case:
			strings.write_byte(b, '%')
			strings.write_byte(b, HEX[c >> 4])
			strings.write_byte(b, HEX[c & 15])
		}
	}
}

@(private)
state_encode :: proc(value: string, allocator: runtime.Allocator) -> string {
	b := strings.builder_make(allocator)
	write_encoded(&b, value)
	return strings.to_string(b)
}

// The writer's thread: writes the latest text it is given, until told to stop, and then what it was given last.
@(private = "file")
state_writer :: proc(state: ^Envoy_State) {
	w := &state.writing
	text := make([dynamic]byte, runtime.heap_allocator())
	defer delete(text)
	for {
		sync.mutex_lock(&w.mutex)
		for !w.has_next && !w.stop {
			sync.cond_wait(&w.cond, &w.mutex)
		}
		if !w.has_next {
			sync.mutex_unlock(&w.mutex)
			break
		}
		text, w.next = w.next, text
		clear(&w.next)
		w.has_next = false
		sync.mutex_unlock(&w.mutex)

		errno := state_write(state, string(text[:]))
		sync.mutex_lock(&w.mutex)
		switch {
		case errno != nil && !w.failed:
			log.warnf("rivet: cannot write the envoy state file %s: %s", state.path, posix.strerror(errno))
		case errno == nil && w.failed:
			log.infof("rivet: the envoy state file %s is written again", state.path)
		}
		w.failed = errno != nil
		sync.mutex_unlock(&w.mutex)
		free_all(context.temp_allocator)
	}
	free_all(context.temp_allocator)
}

// Writes the file whole: to <path>.tmp, synced, renamed over it, and the directory synced.
@(private = "file")
state_write :: proc(state: ^Envoy_State, text: string) -> posix.Errno {
	temp := strings.clone_to_cstring(strings.concatenate({state.path, ".tmp"}, context.temp_allocator), context.temp_allocator)
	fd := posix.open(temp, {.WRONLY, .CREAT, .TRUNC, .CLOEXEC}, {.IRUSR, .IWUSR})
	if fd < 0 {
		return posix.errno()
	}
	rest := text
	for len(rest) > 0 {
		n := posix.write(fd, raw_data(rest), uint(len(rest)))
		if n < 0 {
			if posix.errno() == .EINTR {
				continue
			}
			errno := posix.errno()
			posix.close(fd)
			posix.unlink(temp)
			return errno
		}
		rest = rest[n:]
	}
	if posix.fsync(fd) != .OK {
		errno := posix.errno()
		posix.close(fd)
		posix.unlink(temp)
		return errno
	}
	posix.close(fd)
	if posix.rename(temp, strings.clone_to_cstring(state.path, context.temp_allocator)) != 0 {
		errno := posix.errno()
		posix.unlink(temp)
		return errno
	}
	if posix.fsync(state.dir_fd) != .OK {
		return posix.errno()
	}
	return nil
}

// Has what was last given the writer written, stops it, and lets go of the file and its lock. Undoes state_open, which
// may have stopped anywhere.
@(private)
state_close :: proc(envoy: ^Envoy) {
	heap := runtime.heap_allocator()
	state := &envoy.state
	if state.writer != nil {
		sync.mutex_lock(&state.writing.mutex)
		state.writing.stop = true
		sync.cond_signal(&state.writing.cond)
		sync.mutex_unlock(&state.writing.mutex)
		thread.destroy(state.writer) // joins it
		state.writer = nil
	}
	if state.dir_fd >= 0 {
		posix.close(state.dir_fd)
		state.dir_fd = -1
	}
	if state.lock_fd >= 0 {
		sync.mutex_lock(&held_locks_mutex)
		if i, found := slice.linear_search(held_locks[:], state.lock_id); found {
			unordered_remove(&held_locks, i)
		}
		posix.close(state.lock_fd) // and the lock with it
		state.lock_fd = -1
		sync.mutex_unlock(&held_locks_mutex)
	}
	for orphan in state.orphans {
		delete(orphan.actor_id, heap)
	}
	delete(state.orphans)
	for actor_id in state.floors {
		delete(actor_id, heap)
	}
	delete(state.floors)
	delete(state.submitted)
	delete(state.writing.next)
	for value in state.identity {
		delete(value, heap)
	}
	delete(state.path, heap)
	delete(envoy.key, heap)
	envoy.key = ""
}

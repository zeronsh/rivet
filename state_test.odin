package rivet

import "base:runtime"
import "core:fmt"
import "core:log"
import "core:os"
import "core:strings"
import "core:sys/posix"
import "core:testing"

@(private = "file")
State_Dir :: struct {
	path: string,
}

@(private = "file")
state_dir_make :: proc(t: ^testing.T) -> State_Dir {
	temp := os.get_env("TMPDIR", context.temp_allocator)
	template := strings.clone_to_cstring(fmt.tprintf("%s/rivet-state-test-XXXXXX", temp if temp != "" else "/tmp"), context.temp_allocator)
	made := posix.mkdtemp(([^]u8)(template))
	testing.expect(t, made != nil, "a temporary directory")
	return {path = strings.clone_from_cstring(made)}
}

@(private = "file")
state_dir_remove :: proc(dir: State_Dir) {
	_ = os.remove_all(dir.path)
	delete(dir.path)
}

@(private = "file")
state_envoy :: proc(path: string) -> ^Envoy {
	envoy := new(Envoy, runtime.heap_allocator())
	envoy.config = {endpoint = "http://127.0.0.1:6420", namespace = "default", pool = "default", state_path = path}
	return envoy
}

@(private = "file")
state_envoy_close :: proc(envoy: ^Envoy) {
	state_close(envoy)
	free(envoy, runtime.heap_allocator())
}

@(private = "file")
add_orphan :: proc(envoy: ^Envoy, actor_id: string, generation: u32) {
	append(&envoy.state.orphans, Orphan{actor_id = strings.clone(actor_id, runtime.heap_allocator()), generation = generation})
}

@(test)
state_file_keeps_the_key_and_what_was_hosted :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	a, b := test_actor_id(1), test_actor_id(2)
	defer delete(a, runtime.heap_allocator())
	defer delete(b, runtime.heap_allocator())
	first := state_envoy(path)
	testing.expect(t, state_open(first))
	key := strings.clone(first.key, context.temp_allocator)
	add_orphan(first, a, 4)
	add_orphan(first, b, 7)
	state_save(first)
	state_envoy_close(first) // the writer writes what it was given last

	_, tmp_err := os.stat(fmt.tprintf("%s.tmp", path), context.temp_allocator)
	testing.expect(t, tmp_err != nil, "no temporary file is left")

	second := state_envoy(path)
	defer state_envoy_close(second)
	testing.expect(t, state_open(second))
	testing.expect_value(t, second.key, key)
	testing.expect_value(t, len(second.state.orphans), 2)
	if len(second.state.orphans) == 2 {
		testing.expect_value(t, second.state.orphans[0].actor_id, a)
		testing.expect_value(t, second.state.orphans[0].generation, 4)
		testing.expect_value(t, second.state.orphans[1].actor_id, b)
		testing.expect_value(t, second.state.orphans[1].generation, 7)
	}
	testing.expect(t, state_below_floor_locked(second, a, 4), "a start of a generation reported stopped is dropped")
	testing.expect(t, state_below_floor_locked(second, a, 3), "and of an older one")
	testing.expect(t, !state_below_floor_locked(second, a, 5), "not of a newer one")
	testing.expect(t, !state_below_floor_locked(second, "other", 0), "nor of another actor")
}

@(test)
state_file_is_held_by_one_envoy :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	first := state_envoy(path)
	testing.expect(t, state_open(first))
	// Another description of each file, closed: an fcntl lock would be dropped with it; flock's is not.
	for name in ([]string{path, fmt.tprintf("%s.lock", path)}) {
		fd := posix.open(strings.clone_to_cstring(name, context.temp_allocator), {.CREAT, .CLOEXEC}, {.IRUSR, .IWUSR})
		testing.expect(t, fd >= 0, name)
		posix.close(fd)
	}
	lock_fd := posix.open(strings.clone_to_cstring(fmt.tprintf("%s.lock", path), context.temp_allocator), {.RDWR, .CLOEXEC})
	testing.expect(t, flock(lock_fd, LOCK_EX | LOCK_NB) != 0, "the lock is held, as another process would find it")
	posix.close(lock_fd)

	{
		context.logger = log.nil_logger() // the refusal is said as an error, which would fail the test
		second := state_envoy(path)
		testing.expect(t, !state_open(second), "a second envoy in this process refuses the file")
		state_envoy_close(second)
	}
	key := strings.clone(first.key, context.temp_allocator)
	state_envoy_close(first)

	third := state_envoy(path)
	defer state_envoy_close(third)
	testing.expect(t, state_open(third), "the file is taken once let go")
	testing.expect_value(t, third.key, key)
}

// What a test does between an envoy's open of its lock file and its flock (state_lock_between).
@(private = "file", thread_local)
lock_between: struct {
	second: ^Envoy, // opened with the file there, if set
	opened: bool,
}

@(private = "file")
lock_is_held_at :: proc(path: string) -> bool {
	fd := posix.open(strings.clone_to_cstring(fmt.tprintf("%s.lock", path), context.temp_allocator), {.RDWR, .CLOEXEC})
	if fd < 0 {
		return false
	}
	defer posix.close(fd)
	return flock(fd, LOCK_EX | LOCK_NB) != 0
}

// The lock file is deleted, and another envoy makes and locks a new one at its path, between an envoy's open of the
// lock file and its flock: the envoy locks the file it opened, no longer the one at the path, and refuses the state
// file rather than take that for holding it while the other holds the lock at the path.
@(test)
state_file_lock_replaced_as_it_is_taken_is_not_held :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	lock_between = {second = state_envoy(path)}
	state_lock_between = proc(lock_path: string) {
		state_lock_between = nil
		posix.unlink(strings.clone_to_cstring(lock_path, context.temp_allocator))
		lock_between.opened = state_open(lock_between.second)
	}
	defer state_lock_between = nil
	first := state_envoy(path)
	first_opened: bool
	{
		context.logger = log.nil_logger() // the refusal is said as an error, which would fail the test
		first_opened = state_open(first)
	}
	testing.expect(t, lock_between.opened, "the envoy that made the new lock file takes the state file")
	testing.expect(t, !first_opened, "the envoy whose lock file was replaced as it locked it refuses the state file")
	testing.expect(t, lock_is_held_at(path), "the lock at the path is held, as another process would find it")
	state_envoy_close(first)
	state_envoy_close(lock_between.second)
	lock_between = {}
}

// The lock file is deleted between an envoy's open of it and its flock: the envoy locks the file that then takes its
// path, and holds the lock there, rather than one on a file no other process can open.
@(test)
state_file_lock_deleted_as_it_is_taken_is_taken_at_its_path :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	state_lock_between = proc(lock_path: string) {
		state_lock_between = nil
		posix.unlink(strings.clone_to_cstring(lock_path, context.temp_allocator))
	}
	defer state_lock_between = nil
	envoy := state_envoy(path)
	defer state_envoy_close(envoy)
	testing.expect(t, state_open(envoy), "the envoy takes the state file")
	testing.expect(t, lock_is_held_at(path), "the lock at the path is held, as another process would find it")
}

@(test)
state_file_written_elsewhere_is_not_taken_back :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	id := test_actor_id(1)
	defer delete(id, runtime.heap_allocator())
	first := state_envoy(path)
	testing.expect(t, state_open(first))
	add_orphan(first, id, 4)
	state_save(first)
	key := strings.clone(first.key, context.temp_allocator)
	state_envoy_close(first)

	text, read_err := os.read_entire_file(path, context.temp_allocator)
	testing.expect(t, read_err == nil)
	written := string(text)

	// As another host, boot, engine, namespace or pool wrote it: the process starts under a new key, hosting nothing.
	for field_name in ([]string{"host", "boot", "endpoint", "namespace", "pool"}) {
		lines := strings.split_lines(written, context.temp_allocator)
		for &line in lines {
			if strings.has_prefix(line, fmt.tprintf("%s ", field_name)) {
				line = fmt.tprintf("%s elsewhere", field_name)
			}
		}
		testing.expect(t, os.write_entire_file(path, transmute([]byte)strings.join(lines, "\n", context.temp_allocator)) == nil)
		envoy := state_envoy(path)
		testing.expect(t, state_open(envoy), field_name)
		testing.expectf(t, envoy.key != key && len(envoy.state.orphans) == 0, "%s: a new key, nothing hosted", field_name)
		state_envoy_close(envoy)
	}
}

@(test)
state_file_damaged_is_not_taken_back :: proc(t: ^testing.T) {
	identity: [State_Field]string
	for &value, field in identity {
		value = fmt.tprintf("v%d", int(field))
	}
	head := "rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\nhost v0\nboot v1\nendpoint v2\nnamespace v3\npool v4\n"
	// Two ids an engine made, the second in capitals (as the engine reads one too, and as no file is written).
	key, orphans, why := state_parse(fmt.tprintf("%sactor p69u98n8ct141bhhpt8pjf8iepbl00 3\nactor XOGIHM3PEK2PXJBC73EVNB1LUXBL00 4\n", head), identity)
	testing.expect_value(t, why, "")
	testing.expect_value(t, key, "0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f")
	testing.expect_value(t, len(orphans), 2)
	if len(orphans) == 2 {
		testing.expect_value(t, orphans[0].actor_id, "p69u98n8ct141bhhpt8pjf8iepbl00")
		testing.expect_value(t, orphans[1].actor_id, "xogihm3pek2pxjbc73evnb1luxbl00")
	}
	bad_version := test_actor_id(1, version = 255)
	defer delete(bad_version, runtime.heap_allocator())

	Case :: struct {
		text, why: string,
	}
	cases := []Case {
		{"", "it is empty"},
		{"something else\n", "it is not one"},
		{head[:len(head) - 1], "it is damaged"}, // torn
		{fmt.tprintf("%sactor abc\n", head), "it is damaged"},
		{fmt.tprintf("%sactor abc 99999999999\n", head), "it is damaged"},
		{fmt.tprintf("%sactor  3\n", head), "it is damaged"},
		{fmt.tprintf("%sactor a%%zz 3\n", head), "it is damaged"},
		{fmt.tprintf("%sactor abc 3\n", head), "an actor id in it is not one the engine makes"},
		{fmt.tprintf("%sactor %s 3\n", head, bad_version), "an actor id in it is not one the engine makes"},
		{fmt.tprintf("%skey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\n", head), "it is damaged"},
		{fmt.tprintf("%shost v0\n", head), "it is damaged"},
		{fmt.tprintf("%swhat 1\n", head), "it is damaged"},
		{strings.concatenate({"rivet envoy state 1\nkey not-a-uuid\n", head[len("rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\n"):]}, context.temp_allocator), "its key is not a UUID"},
		{"rivet envoy state 1\nhost v0\nboot v1\nendpoint v2\nnamespace v3\npool v4\n", "it is damaged"}, // no key
		{"rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\nhost v0\nboot v1\nendpoint v2\nnamespace v3\n", "it is damaged"}, // no pool
		{"rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\nhost v0\nboot other\nendpoint v2\nnamespace v3\npool v4\n", "it was written before this machine last started, or on another one"},
	}
	for c in cases {
		_, _, got := state_parse(c.text, identity)
		testing.expectf(t, got == c.why, "%q: %q, not %q", c.text, got, c.why)
	}

	// A damaged file is started anew, under a new key.
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)
	testing.expect(t, os.write_entire_file(path, transmute([]byte)string("rivet envoy state 1\nkey 0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f\nact")) == nil)
	envoy := state_envoy(path)
	defer state_envoy_close(envoy)
	testing.expect(t, state_open(envoy))
	testing.expect(t, envoy.key != "0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f" && envoy.key != "")
}

// An actor id is read as the engine reads one (rivet_util_id's Id::from_str): what it would not read, a report naming it
// would have the engine end the connection, on every connection.
@(test)
actor_ids_are_read_as_the_engine_reads_them :: proc(t: ^testing.T) {
	heap := runtime.heap_allocator()
	for id in ([]string{"p69u98n8ct141bhhpt8pjf8iepbl00", "xogihm3pek2pxjbc73evnb1luxbl00", "XOGIHM3PEK2PXJBC73EVNB1LUXBL00"}) {
		testing.expectf(t, actor_id_valid(id), "%s, an engine's", id)
	}
	for seed in u64(0) ..< 64 {
		id := test_actor_id(seed)
		testing.expectf(t, actor_id_valid(id), "%s, made as the engine makes one", id)
		delete(id, heap)
	}
	everything: [19]byte = 0xFF
	everything[0] = 1
	largest := test_id_text(everything)
	testing.expectf(t, actor_id_valid(largest), "%s, the largest", largest)
	for version in ([]u8{0, 2, 255}) {
		id := test_actor_id(7, version)
		testing.expectf(t, !actor_id_valid(id), "%s, of version %d", id, version)
		delete(id, heap)
	}
	for id in ([]string{
		"",
		"abc123",
		"p69u98n8ct141bhhpt8pjf8iepbl0", // 29 digits
		"p69u98n8ct141bhhpt8pjf8iepbl000", // 31
		"p69u98n8ct141bhhpt8pjf8iep-l00", // not base36
		"p69u98n8ct141bhhpt8pjf8iep l00",
		"1zzzzzzzzzzzzzzzzzzzzzzzzzzzzz", // more than 19 bytes
	}) {
		testing.expectf(t, !actor_id_valid(id), "%q", id)
	}
}

// A report the engine has not acknowledged by the end of a connection is made again on the next, but only on so many:
// one the engine ends every connection over would otherwise have it made for ever.
@(test)
orphan_report_let_go_of_after_so_many_lost_connections :: proc(t: ^testing.T) {
	heap := runtime.heap_allocator()
	envoy := state_envoy("")
	defer state_envoy_close(envoy)
	testing.expect(t, state_open(envoy))
	envoy.outbox = make([dynamic][]byte, heap)
	defer {
		for frame in envoy.outbox {
			delete(frame, heap)
		}
		delete(envoy.outbox)
	}
	kept, refused := test_actor_id(1), test_actor_id(2)
	defer delete(kept, heap)
	defer delete(refused, heap)
	add_orphan(envoy, kept, 3)
	add_orphan(envoy, refused, 5)
	state_raise_floor(&envoy.state, refused, 5)

	key := strings.clone(envoy.key, context.temp_allocator)
	for connection in 1 ..= ORPHAN_LOST_CONNECTIONS {
		testing.expect_value(t, envoy.key, key) // until the report is let go of
		testing.expectf(t, len(envoy.state.orphans) >= 1 && envoy.state.orphans[len(envoy.state.orphans) - 1].actor_id == refused, "connection %d: the report is made", connection)
		state_report_orphans_locked(envoy)
		if connection == 1 {
			state_acknowledged_locked(envoy, {actor_id = kept, generation = 3})
			testing.expect_value(t, len(envoy.state.orphans), 1)
		}
		state_session_lost_locked(envoy)
	}
	testing.expect_value(t, len(envoy.state.orphans), 0)
	testing.expect(t, envoy.key != key, "nothing else hosted, the envoy takes a new key, which the engine has not seen")
	testing.expect(t, state_below_floor_locked(envoy, refused, 5), "a start replayed for its generation is still dropped")

	// Lost connections it was not reported on (the engine never said Init) do not count.
	add_orphan(envoy, kept, 4)
	for _ in 0 ..< 2 * ORPHAN_LOST_CONNECTIONS {
		state_session_lost_locked(envoy)
	}
	testing.expect_value(t, len(envoy.state.orphans), 1)
}

@(test)
boot_is_told_apart :: proc(t: ^testing.T) {
	when ODIN_OS == .Linux || ODIN_OS == .Darwin {
		id := boot_id()
		testing.expectf(t, len(id) >= 32, "a boot id: %q", id)
	}
}

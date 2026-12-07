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

	first := state_envoy(path)
	testing.expect(t, state_open(first))
	key := strings.clone(first.key, context.temp_allocator)
	add_orphan(first, "abc123", 4)
	add_orphan(first, "with space/and%percent\n", 7)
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
		testing.expect_value(t, second.state.orphans[0].actor_id, "abc123")
		testing.expect_value(t, second.state.orphans[0].generation, 4)
		testing.expect_value(t, second.state.orphans[1].actor_id, "with space/and%percent\n")
		testing.expect_value(t, second.state.orphans[1].generation, 7)
	}
	testing.expect(t, state_below_floor_locked(second, "abc123", 4), "a start of a generation reported stopped is dropped")
	testing.expect(t, state_below_floor_locked(second, "abc123", 3), "and of an older one")
	testing.expect(t, !state_below_floor_locked(second, "abc123", 5), "not of a newer one")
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

@(test)
state_file_written_elsewhere_is_not_taken_back :: proc(t: ^testing.T) {
	dir := state_dir_make(t)
	defer state_dir_remove(dir)
	path := fmt.tprintf("%s/envoy", dir.path)

	first := state_envoy(path)
	testing.expect(t, state_open(first))
	add_orphan(first, "abc123", 4)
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
	key, orphans, why := state_parse(fmt.tprintf("%sactor abc 3\n", head), identity)
	testing.expect_value(t, why, "")
	testing.expect_value(t, key, "0b6a5bd8-4d2d-4b8a-9d51-6f0f6c1d2e3f")
	testing.expect_value(t, len(orphans), 1)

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

@(test)
boot_is_told_apart :: proc(t: ^testing.T) {
	when ODIN_OS == .Linux || ODIN_OS == .Darwin {
		id := boot_id()
		testing.expectf(t, len(id) >= 32, "a boot id: %q", id)
	}
}

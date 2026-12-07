package rivet

import "base:runtime"
import "core:sync"
import "core:sys/posix"
import "core:thread"
import "core:time"

/*
How serve hears SIGTERM and SIGINT. While any envoy serves, a handler of its own is installed for both (sigaction), and
the actions there before are put back as the last one returns, as they were: flags, mask, a three-argument handler
(SA_SIGINFO). A signal ignored as the first began to serve (nohup, a job started in the background) stays ignored. The
first signal has every envoy serving drain; a second one while they still serve is passed on to the action there before
serve, for whoever will not wait for the drain: the default ends the process at once, as the signal would without
serve, and a handler of the process's own runs. One that comes within SAME_SIGNAL_MS of the first is taken for the same
one: under a wrapper that passes Ctrl-C on to its child (npm, concurrently, honcho), the child gets it twice,
microseconds apart, from the terminal and from the wrapper.

A handler may run at any moment, on any thread, serve returned or not: so it touches nothing an envoy owns, only
atomics, the actions there before (written only while serve's handler is not installed), and a pipe made once and never
closed. A thread of its own, for the life of the process, waits on the pipe and has the envoys serving drain, under a
lock each envoy is taken off under, as its session ends and before it is freed.
*/

// A signal this soon after the first is taken for the same one.
@(private)
SAME_SIGNAL_MS :: 250

@(private = "file")
Signal_Watch :: struct {
	mutex:     sync.Mutex,
	envoys:    [dynamic]^Envoy, // serving
	pipe:      [2]posix.FD, // written to by the handler; never closed
	watcher:   ^thread.Thread, // waits on the pipe, from the first serve on
	previous:  [2]posix.sigaction_t, // SIGTERM's and SIGINT's actions before serve's
	installed: [2]bool, // serve's handler is SIGTERM's, SIGINT's
}

@(private = "file")
WATCHED := [2]posix.Signal{.SIGTERM, .SIGINT}

@(private = "file")
signal_watch: Signal_Watch

// Atomic, as the handler reads and writes them.
@(private = "file")
signal_write_fd: i32 = -1 // the pipe's write end, once made
@(private = "file")
signals_seen: int // SIGTERM and SIGINT, as the handler counts them
@(private = "file")
signals_base: int // signals_seen as the first envoy of those serving began to
@(private = "file")
first_signal_ns: i64 // CLOCK_MONOTONIC as the first signal since then came: 0 until it has
@(private = "file")
serving: int // envoys serving

@(private = "file")
on_terminate :: proc "c" (signal: posix.Signal) {
	// What it calls may set errno, which the code it interrupted may be about to read.
	saved := posix.errno()
	defer posix.errno(saved)
	seen := sync.atomic_add(&signals_seen, 1)
	if sync.atomic_load(&serving) == 0 {
		// The last envoy serving has been taken off, and the actions before serve are being put back: the signal is
		// theirs, not a drain's no envoy would do.
		pass_on(signal)
		return
	}
	now: posix.timespec
	posix.clock_gettime(.MONOTONIC, &now)
	now_ns := i64(now.tv_sec) * 1e9 + i64(now.tv_nsec)
	if seen > sync.atomic_load(&signals_base) {
		first := sync.atomic_load(&first_signal_ns)
		if first == 0 || now_ns - first < SAME_SIGNAL_MS * 1e6 {
			return // the first again (or one that came with it, on another thread, before it was timed)
		}
		pass_on(signal) // a second signal
		return
	}
	sync.atomic_store(&first_signal_ns, now_ns)
	if fd := posix.FD(sync.atomic_load(&signal_write_fd)); fd >= 0 {
		byte_value := u8(1)
		posix.write(fd, &byte_value, 1)
	}
}

// Has the action there before serve take the signal: it is put back, and the signal raised again, which it gets as the
// handler returns (the signal is blocked while it runs). The default ends the process. The actions before serve are
// written only while serve's handler is not installed.
@(private = "file")
pass_on :: proc "contextless" (signal: posix.Signal) {
	w := &signal_watch
	index := 0 if signal == .SIGTERM else 1
	posix.sigaction(signal, &w.previous[index], nil)
	posix.raise(signal)
}

// Has the envoy drain on the next SIGTERM or SIGINT, until signals_unwatch: false, and said, if it cannot.
@(private)
signals_watch :: proc(envoy: ^Envoy) -> bool {
	w := &signal_watch
	sync.mutex_lock(&w.mutex)
	defer sync.mutex_unlock(&w.mutex)
	if w.watcher == nil {
		if posix.pipe(&w.pipe) != .OK {
			return false
		}
		for fd in w.pipe {
			posix.fcntl(fd, .SETFL, posix.O_NONBLOCK)
			posix.fcntl(fd, .SETFD, posix.FD_CLOEXEC)
		}
		// The thread is the process's, not the caller's: nothing of the caller's context is its.
		context = runtime.default_context()
		w.watcher = thread.create_and_start(watch_signals, context)
		if w.watcher == nil {
			posix.close(w.pipe[0])
			posix.close(w.pipe[1])
			return false
		}
		w.envoys = make([dynamic]^Envoy, runtime.heap_allocator())
		sync.atomic_store(&signal_write_fd, i32(w.pipe[1]))
	}
	envoy.signal_base = sync.atomic_load(&signals_seen)
	first := len(w.envoys) == 0
	if first {
		sync.atomic_store(&signals_base, envoy.signal_base)
		sync.atomic_store(&first_signal_ns, 0)
	}
	append(&w.envoys, envoy)
	// Counted before serve's handler is installed, which passes a signal on to the action before serve with none serving.
	sync.atomic_add(&serving, 1)
	if first {
		ours := posix.sigaction_t{sa_handler = on_terminate, sa_flags = {.RESTART}}
		posix.sigemptyset(&ours.sa_mask)
		for signal in WATCHED {
			posix.sigaddset(&ours.sa_mask, signal) // one at a time: a second is judged once the first was
		}
		for signal, index in WATCHED {
			w.installed[index] = false
			if posix.sigaction(signal, nil, &w.previous[index]) != .OK {
				continue
			}
			if transmute(rawptr)w.previous[index].sa_handler == posix.SIG_IGN {
				continue // ignored, as whoever started the process meant it to be
			}
			w.installed[index] = posix.sigaction(signal, &ours, &w.previous[index]) == .OK
		}
	}
	return true
}

// No signal has the envoy drain any more, and nothing of it is touched for one: as its session ends, and before it is
// freed. The last one serving puts back the actions there were before, once it is no longer counted: a signal between
// the two is passed on to them by serve's handler, rather than taken for a drain no envoy will do.
@(private)
signals_unwatch :: proc(envoy: ^Envoy) {
	w := &signal_watch
	sync.mutex_lock(&w.mutex)
	defer sync.mutex_unlock(&w.mutex)
	removed := false
	for e, i in w.envoys {
		if e == envoy {
			unordered_remove(&w.envoys, i)
			sync.atomic_sub(&serving, 1)
			removed = true
			break
		}
	}
	if removed && len(w.envoys) == 0 {
		for signal, index in WATCHED {
			if w.installed[index] {
				posix.sigaction(signal, &w.previous[index], nil)
				w.installed[index] = false
			}
		}
	}
}

// Whether the envoy is among those a signal has drain, and whether serve's handler is SIGTERM's: for tests.
@(private)
signals_watching :: proc(envoy: ^Envoy) -> (watching: bool, handler_installed: bool, serving_now: int) {
	w := &signal_watch
	sync.mutex_lock(&w.mutex)
	defer sync.mutex_unlock(&w.mutex)
	for e in w.envoys {
		watching ||= e == envoy
	}
	action: posix.sigaction_t
	posix.sigaction(.SIGTERM, nil, &action)
	return watching, action.sa_handler == on_terminate, len(w.envoys)
}

@(private = "file")
watch_signals :: proc() {
	w := &signal_watch
	for {
		fds := [1]posix.pollfd{{fd = w.pipe[0], events = {.IN}}}
		if posix.poll(raw_data(fds[:]), 1, -1) < 0 {
			if posix.errno() != .EINTR {
				// Not for a signal (out of memory for the poll, say): tried again a little later, rather than at once and
				// for as long as it fails. The pipe is read below either way, should a signal have come.
				time.sleep(100 * time.Millisecond)
			}
		}
		buffer: [64]byte
		for posix.read(w.pipe[0], raw_data(buffer[:]), len(buffer)) > 0 {
		}
		seen := sync.atomic_load(&signals_seen)
		sync.mutex_lock(&w.mutex)
		for envoy in w.envoys {
			if seen > envoy.signal_base {
				sync.atomic_store(&envoy.draining, true)
				wake(envoy)
			}
		}
		sync.mutex_unlock(&w.mutex)
	}
}

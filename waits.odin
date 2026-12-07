package rivet

import "base:runtime"
import "core:net"
import "core:thread"
import "core:time"

import "pkg:github.com/zeronsh/odinlibs/async"

// Timed waits on async's primitives: for at most `d` (none if not positive), and no later than the caller's own
// deadline, nor past its cancellation. Each says why it stopped waiting early. A Cond's mutex is held again on return
// either way.

@(private)
cond_wait_for :: proc(cond: ^async.Cond, mutex: ^async.Mutex, d: time.Duration) -> async.Error {
	if d > 0 {
		async.timeout(d)
		return async.cond_wait(cond, mutex)
	}
	return async.cond_wait(cond, mutex)
}

@(private)
sema_wait_for :: proc(sema: ^async.Sema, d: time.Duration) -> async.Error {
	if d > 0 {
		async.timeout(d)
		return async.sema_wait(sema)
	}
	return async.sema_wait(sema)
}

// Why a wait ended early, as a transport error: a timeout (its own, or the caller's deadline), or the caller's
// cancellation.
@(private)
transport_error_of :: proc(why: async.Error) -> Transport_Error {
	return .Cancelled if why == .Cancelled else .Timed_Out
}

// What a session's task waits on: its websocket readable, a wake from any task or thread (wakes posted meanwhile
// coalesce into one), or a timeout. A poller watches the socket, so that only the session reads and writes the
// connection; it is a task beside the session's task, or, beside a session on a thread, a thread.
@(private)
Session_Wait :: struct {
	wakes:    async.Chan(bool), // capacity 1: for the life of what owns it, across connections
	ready:    async.Chan(bool), // from the poller: true readable, false the socket failed
	again:    async.Chan(bool), // to the poller: watch once more
	socket:   net.TCP_Socket,
	poller:   async.Task(async.Nothing),
	thread:   ^thread.Thread, // the poller, off a runtime
	watching: bool,
}

@(private)
Wait_Result :: enum {
	Readable,
	Woken,
	Timed_Out,
	Failed, // the socket failed, or the waiting task was cancelled
}

@(private)
session_wait_init :: proc(w: ^Session_Wait) -> bool {
	wakes, err := async.chan_make(bool, 1, runtime.heap_allocator())
	w.wakes = wakes
	return err == nil
}

@(private)
session_wait_destroy :: proc(w: ^Session_Wait) {
	async.chan_destroy(w.wakes)
}

// Posts a wake. Never waits: from a task, a thread, anywhere but a signal handler.
@(private)
session_wake :: proc(w: ^Session_Wait) {
	async.chan_try_send(w.wakes, true)
}

// Starts watching a connection's socket.
@(private)
session_wait_attach :: proc(w: ^Session_Wait, socket: net.TCP_Socket) -> bool {
	heap := runtime.heap_allocator()
	ready, rerr := async.chan_make(bool, 1, heap)
	again, aerr := async.chan_make(bool, 1, heap)
	if rerr != nil || aerr != nil {
		async.chan_destroy(ready)
		async.chan_destroy(again)
		return false
	}
	w.ready, w.again, w.socket, w.watching = ready, again, socket, false
	if async.in_task() {
		w.poller = async.go(session_poll, socket, ready, again)
	}
	if w.poller == {} {
		Poller :: struct {
			socket:       net.TCP_Socket,
			ready, again: async.Chan(bool),
		}
		w.thread = thread.create_and_start_with_poly_data(Poller{socket, ready, again}, proc(p: Poller) {
			session_poll(p.socket, p.ready, p.again)
			async.thread_end()
		}, context)
		if w.thread == nil {
			async.chan_destroy(ready)
			async.chan_destroy(again)
			return false
		}
	}
	return true
}

// Stops watching, once the poller has stopped: before the socket is closed.
@(private)
session_wait_detach :: proc(w: ^Session_Wait) {
	async.chan_close(w.again) // a poller waiting to be asked stops
	if w.poller != {} {
		async.cancel(w.poller) // one watching stops
		async.shield()
		async.await(w.poller)
	} else if w.thread != nil {
		// A thread cannot be cancelled: one watching is ended by shutting the socket down for reading, which it sees as
		// readable (and, asking again, finds the channel closed). The socket is about to be closed anyway.
		if w.watching {
			net.shutdown(w.socket, .Receive)
		}
		thread.join(w.thread)
		thread.destroy(w.thread)
	}
	async.chan_destroy(w.ready)
	async.chan_destroy(w.again)
	w.poller, w.thread = {}, nil
}

@(private)
session_poll :: proc(socket: net.TCP_Socket, ready, again: async.Chan(bool)) {
	for {
		if _, err := async.chan_recv(again); err != nil {
			return
		}
		r := async.poll(socket, .Receive)
		if async.chan_send(ready, r == .Ready) != nil || r != .Ready {
			return
		}
	}
}

// Waits, with no connection, for a wake or timeout_ms (none if negative): false once that has passed (or the waiting task
// is cancelled).
@(private)
session_sleep :: proc(w: ^Session_Wait, timeout_ms: int) -> bool {
	if timeout_ms < 0 {
		_, err := async.chan_recv(w.wakes)
		return err == nil
	}
	async.timeout(time.Duration(timeout_ms) * time.Millisecond)
	_, err := async.chan_recv(w.wakes)
	return err == nil
}

// Waits for the socket, a wake, or timeout_ms (none if negative).
@(private)
session_wait :: proc(w: ^Session_Wait, timeout_ms: int) -> Wait_Result {
	if !w.watching {
		async.chan_send(w.again, true) // room for one, and only one is ever asked for
		w.watching = true
	}
	readable: bool
	index: int
	err: async.Error
	if timeout_ms >= 0 {
		async.timeout(time.Duration(timeout_ms) * time.Millisecond)
		index, err = async.select(async.recv_case(w.ready, &readable), async.recv_case(w.wakes, nil))
	} else {
		index, err = async.select(async.recv_case(w.ready, &readable), async.recv_case(w.wakes, nil))
	}
	switch {
	case err == .Timeout && async.check() == nil:
		return .Timed_Out
	case err != nil:
		return .Failed
	case index == 1:
		return .Woken
	}
	w.watching = false
	return .Readable if readable else .Failed
}

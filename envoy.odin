package rivet

import "base:runtime"
import "core:container/queue"
import "core:encoding/uuid"
import "core:crypto"
import "core:fmt"
import "core:log"
import "core:math/rand"
import "core:mem/virtual"
import "core:net"
import "core:os"
import "core:strconv"
import "core:strings"
import "core:sync"
import "core:thread"
import "core:time"
import "pkg:github.com/zeronsh/odinlibs/bare"
import "pkg:github.com/zeronsh/odinlibs/http"
import "protocol"
import "pkg:github.com/zeronsh/odinlibs/websocket"
import "pkg:github.com/zeronsh/odinlibs/async"

REQUEST_TIMEOUT :: 30 * time.Second
MAX_POLL_MS :: 1000
BODY_WINDOW_STEP :: 256 * 1024
RESPONSE_WINDOW :: 1024 * 1024
STREAM_CHUNK :: 64 * 1024
DEFAULT_WORKERS :: 16

Config :: struct {
	endpoint:  string,
	token:     string,
	namespace: string,
	pool:      string,
	region:    string,
	version:   u32,
	// A file the envoy keeps its key in, with the actors it hosts, so that the next process takes them back at once
	// after this one is killed (see state.odin). Unset, it takes a new key each time, as RivetKit's does, and the
	// engine gives its actors to another envoy once it holds this one lost.
	state_path: string,
	workers:   int, // unused: every actor's jobs run as async tasks, as many at once as there are actors
}

config_from_env :: proc(allocator := context.allocator) -> (config: Config, ok: bool) {
	client := client_from_env(allocator) or_return
	config = {
		endpoint  = client.endpoint,
		token     = client.token,
		namespace = client.namespace,
		pool      = client.pool,
		region    = os.get_env("RIVET_REGION", allocator),
		version   = 1,
		state_path = os.get_env("RIVET_ENVOY_STATE", allocator),
		workers   = DEFAULT_WORKERS,
	}
	if text := os.get_env("RIVET_NODE_VERSION", context.temp_allocator); text != "" {
		if version, parsed := strconv.parse_u64(text); parsed {
			config.version = u32(version)
		}
	}
	return config, true
}

// Hosts the registry's actors for the engine until told to stop (SIGTERM, SIGINT), and drained: the drain lasts no
// longer than the engine's drain period and stop threshold (30 s unless set) from when it is told to stop, and with the
// engine out of reach it waits for it until then, and ends without it. A second signal during the drain ends the process
// at once; once serve has returned, the signals do what they did before it (signals.odin).
//
// Every actor's jobs and tasks run as async tasks: called off a task, serve starts a runtime for them (async.run) on a
// thread of its own, and called on one, it uses the caller's. When serve ends, whatever of the actors still runs is
// aborted, and its tasks, whose waits through async end at once, are waited for ACTOR_TASKS_GRACE_MS. A handler that
// blocks its thread past that (time.sleep, a synchronous library, a loop) is left running: serve returns without it,
// with .Timed_Out, and leaves (leaks) the envoy and the actors, and their lock on the state file, rather than free them
// under it. The registry must then outlive it. Called on a task, the caller's runtime still waits for such a handler
// before async.run returns; and a handler that blocks the very thread serve's task is on holds serve too.
//
// Nothing else of the caller's is used once serve has returned: serve keeps a copy of the config, and the session and the
// actors run in a context of serve's own (serve_context): the heap's allocator, the system's random generator, and a
// logger that passes on to the caller's until serve returns, and writes to stderr after, for what serve leaves running.
serve :: proc(registry: ^Registry, config: Config) -> Error {
	if !async.in_task() {
		return serve_on_thread(registry, config)
	}
	return serve_in_task(registry, config, nil)
}

// Hosts the registry's actors as serve does, with the engine and the rest of the config read from the environment
// (config_from_env): the entry point of a program that only serves actors, as RivetKit's `registry.start()` is. Without
// RIVET_ENDPOINT it serves nothing, and returns .Not_Configured.
start :: proc(registry: ^Registry) -> Error {
	config, configured := config_from_env(context.temp_allocator)
	if !configured {
		return .Not_Configured
	}
	return serve(registry, config)
}

// How long, once the actors that still run are aborted as serve ends, their tasks are waited for. Those that wait through
// async end at once; one that blocks its thread is left running after this.
@(private)
ACTOR_TASKS_GRACE_MS :: 1_000

// serve off a task: async.run on a thread of its own, which a handler that blocks its thread keeps from returning (it
// waits for every task), and which is left behind then.
@(private)
Serve_Run :: struct {
	registry:   ^Registry,
	config:     Config,
	log:        Serve_Log,
	result:     Error,
	ended:      sync.Sema, // posted as async.run has returned
	give_up_at: i64, // mono_ms, atomic: when the runtime is no longer waited for, once the session has ended (end_actors)
	refs:       int,
}

// For tests, which have a handler on serve's own thread so: while above 0, serve's own runtime has one loop, rather than
// one per core. Each test that needs it adds one until its serve's runtime has started.
@(private)
serve_one_loop: int

@(private)
serve_on_thread :: proc(registry: ^Registry, config: Config) -> Error {
	heap := runtime.heap_allocator()
	run := new(Serve_Run, heap)
	run.registry, run.config, run.refs = registry, config, 2
	run.log.next = context.logger
	release :: proc(run: ^Serve_Run) {
		if sync.atomic_sub(&run.refs, 1) == 1 {
			free(run, runtime.heap_allocator())
		}
	}
	runner: ^thread.Thread
	{
		// The thread is serve's, as is its context: it may be left behind.
		context = serve_context(&run.log)
		runner = thread.create_and_start_with_poly_data(run, proc(run: ^Serve_Run) {
			result, err := async.run(proc(run: ^Serve_Run) -> Error {
				return serve_in_task(run.registry, run.config, run)
			}, run, async.Options{loops = 1 if sync.atomic_load(&serve_one_loop) > 0 else 0})
			run.result = result if err == nil else Transport_Error.Failed
			sync.sema_post(&run.ended)
			release(run)
		}, context)
	}
	if runner == nil {
		release(run)
		release(run)
		return .Failed
	}
	for {
		if sync.sema_wait_with_timeout(&run.ended, 50 * time.Millisecond) {
			thread.destroy(runner) // joins it: it has posted
			result := run.result
			release(run)
			return result
		}
		if at := sync.atomic_load(&run.give_up_at); at != 0 && mono_ms() >= at {
			log.errorf("rivet: serve returns with the actors' tasks still running, left behind: a handler blocks its thread")
			serve_log_detach(&run.log)
			release(run) // the thread, and what it holds, are left
			return .Timed_Out
		}
	}
}

@(private)
serve_in_task :: proc(registry: ^Registry, config: Config, run: ^Serve_Run) -> Error {
	heap := runtime.heap_allocator()
	// Left, with everything it holds, if an actor's task is still running as serve returns (end_actors).
	left := false
	serve_log: ^Serve_Log
	if run != nil {
		serve_log = &run.log // its thread's context is serve's already, and serve_on_thread lets the caller's logger go
	} else {
		serve_log = new(Serve_Log, heap)
		serve_log.next = context.logger
		context = serve_context(serve_log)
	}
	defer if run == nil {
		if left {
			serve_log_detach(serve_log) // and left, as what serve leaves running logs through it
		} else {
			free(serve_log, heap)
		}
	}
	envoy := new(Envoy, heap)
	defer if !left {
		free(envoy, heap)
	}
	envoy.registry = registry
	envoy.config = config_clone(config, heap)
	defer if !left {
		config_destroy(&envoy.config, heap)
	}
	envoy.run = run
	opened := state_open(envoy)
	defer if !left {
		state_close(envoy)
	}
	if !opened {
		return .Failed
	}
	envoy.metadata = {envoy_lost_threshold = 40_000, actor_stop_threshold = 30_000}
	envoy.instances = make(map[string]^Instance, heap)
	envoy.live = make(map[u64]^Instance, heap)
	envoy.pending = make(map[u32]^Pending, heap)
	envoy.sockets = make(map[Tunnel_Key]u64, heap)
	envoy.requests = make(map[Tunnel_Key]^Tunnel_Request, heap)
	envoy.streams = make(map[Tunnel_Key]^Response_Stream, heap)
	envoy.outbox = make([dynamic][]byte, 0, 16, heap)
	envoy.retired = make([dynamic]^Instance, heap)
	defer if !left {
		delete(envoy.instances)
		delete(envoy.live)
		delete(envoy.pending)
		delete(envoy.sockets)
		delete(envoy.requests)
		delete(envoy.streams)
		delete(envoy.outbox)
		delete(envoy.retired)
	}
	if !session_wait_init(&envoy.waiter) {
		return .Failed
	}
	defer if !left {
		session_wait_destroy(&envoy.waiter)
	}
	if !signals_watch(envoy) {
		log.error("rivet: cannot watch for SIGTERM and SIGINT")
		return .Failed
	}
	defer signals_unwatch(envoy) // before the envoy is freed, should the session not have (it does as it ends)
	// The engine's connection is kept on a thread of its own, as is the watch for signals (signals.odin): never held up
	// by a handler that blocks its loop's thread (time.sleep, a synchronous library), which would hold up every task of
	// that loop. The actors' jobs and tasks are started in this runtime.
	envoy.runtime = async.this_runtime()
	// The runtime is driven from that thread, which every wait in it may be ended by: none is a deadlock.
	async.woken_by_thread()
	session := thread.create_and_start_with_poly_data(envoy, proc(envoy: ^Envoy) {
		async.use_runtime(envoy.runtime)
		envoy.result = keep_session(envoy)
		// The session has ended, and no signal has the envoy drain any more: its signals are put back now, as serve's
		// task may be held up past serve's return (a handler blocking its thread), and the deferred call never come.
		signals_unwatch(envoy)
		if run := envoy.run; run != nil {
			// Should serve's task be held up (a handler blocking its thread) before it reaches end_actors, which counts
			// it again from its start, serve_on_thread returns without it then.
			sync.atomic_store(&run.give_up_at, mono_ms() + ACTOR_TASKS_GRACE_MS + 500)
		}
		async.thread_end()
		async.sema_post(&envoy.session_done)
	}, context)
	if session == nil {
		left = !end_actors(envoy)
		return .Failed
	}
	if async.sema_wait(&envoy.session_done) != nil {
		// The caller's task is cancelled: the envoy drains, as on SIGTERM, and is waited for.
		sync.atomic_store(&envoy.draining, true)
		wake(envoy)
		async.shield()
		async.sema_wait(&envoy.session_done)
	}
	thread.destroy(session) // joins it: it has posted already
	if !end_actors(envoy) {
		left = true
		return .Timed_Out
	}
	return envoy.result
}

// The context the session and the actors run in: nothing of the caller's, which may free what it has once serve returns,
// while serve leaves a handler running (one that blocks its thread). The temporary allocator is each thread's and each
// task's own still.
@(private)
serve_context :: proc(log: ^Serve_Log) -> runtime.Context {
	c := context
	c.allocator = runtime.heap_allocator()
	c.random_generator = crypto.random_generator()
	c.logger = {procedure = serve_log_proc, data = log, lowest_level = log.next.lowest_level, options = log.next.options}
	return c
}

// The logger serve's context has: the caller's until serve returns, and stderr after.
@(private)
Serve_Log :: struct {
	mutex:    sync.RW_Mutex,
	next:     runtime.Logger, // the caller's
	detached: bool, // serve has returned: next is not touched any more
}

@(private)
serve_log_proc :: proc(data: rawptr, level: runtime.Logger_Level, text: string, options: runtime.Logger_Options, location := #caller_location) {
	l := (^Serve_Log)(data)
	sync.rw_mutex_shared_lock(&l.mutex)
	defer sync.rw_mutex_shared_unlock(&l.mutex)
	if !l.detached {
		if l.next.procedure != nil {
			l.next.procedure(l.next.data, level, text, options, location)
		}
		return
	}
	fmt.eprintf("[%v] %s\n", level, text)
}

// Lets the caller's logger go, once what logs through it now has: before serve returns, leaving tasks running.
@(private)
serve_log_detach :: proc(l: ^Serve_Log) {
	sync.rw_mutex_lock(&l.mutex)
	l.detached = true
	sync.rw_mutex_unlock(&l.mutex)
}

// A copy of the config whose strings are the envoy's: those the caller gave may be freed once serve returns (while serve
// leaves a handler running, which reads the namespace and endpoint still).
@(private)
config_clone :: proc(config: Config, allocator: runtime.Allocator) -> Config {
	c := config
	c.endpoint = strings.clone(config.endpoint, allocator)
	c.token = strings.clone(config.token, allocator)
	c.namespace = strings.clone(config.namespace, allocator)
	c.pool = strings.clone(config.pool, allocator)
	c.region = strings.clone(config.region, allocator)
	c.state_path = strings.clone(config.state_path, allocator)
	return c
}

@(private)
config_destroy :: proc(config: ^Config, allocator: runtime.Allocator) {
	delete(config.endpoint, allocator)
	delete(config.token, allocator)
	delete(config.namespace, allocator)
	delete(config.pool, allocator)
	delete(config.region, allocator)
	delete(config.state_path, allocator)
	config^ = {}
}

// Once the session has ended, stops whatever of the actors still runs, and waits for it to end, before the envoy is
// freed: their jobs and tasks are the runtime's, and would outlive serve. A drain that reached its deadline, with the
// engine or without it, leaves actors not stopped: each is aborted (its background tasks are cancelled, and so is its
// running job, whose waits end at once), and freed once none of its tasks runs. A handler that blocks its thread rather
// than waiting through async is waited for ACTOR_TASKS_GRACE_MS: false if one still runs then, and nothing of the actors
// is freed (serve leaves the envoy too).
@(private)
end_actors :: proc(envoy: ^Envoy) -> (ended: bool) {
	async.mutex_lock(&envoy.mutex)
	for _, instance in envoy.instances {
		append(&envoy.retired, instance)
	}
	clear(&envoy.instances)
	for instance in envoy.retired {
		instance.phase = .Stopped
		signal_abort(instance)
	}
	async.mutex_unlock(&envoy.mutex)
	async.shield() // serve's task may be cancelled: this wait is not
	started := mono_ms()
	if run := envoy.run; run != nil {
		// serve_on_thread gives up on the runtime only once this wait has had its grace, however late it began (serve's
		// task held up after the session ended): it may well end in time.
		sync.atomic_store(&run.give_up_at, started + ACTOR_TASKS_GRACE_MS + 500)
	}
	for {
		running := sync.atomic_load(&envoy.actor_tasks)
		if running == 0 {
			break
		}
		if mono_ms() - started >= ACTOR_TASKS_GRACE_MS {
			log.errorf("rivet: %d of the actors' tasks have not ended %d ms after they were stopped (a handler that blocks its thread): serve returns without them, leaving what they use", running, ACTOR_TASKS_GRACE_MS)
			return false
		}
		async.mutex_lock(&envoy.mutex)
		for instance in envoy.retired {
			async.cancel(instance.job) // the one running now, which may have started since
		}
		async.mutex_unlock(&envoy.mutex)
		async.sleep(5 * time.Millisecond)
	}
	async.mutex_lock(&envoy.mutex)
	for instance in envoy.retired {
		delete_key(&envoy.live, instance.serial)
		free_instance(instance)
	}
	clear(&envoy.retired)
	async.mutex_unlock(&envoy.mutex)
	return true
}

// Connects to the engine and keeps the connection, reconnecting with a backoff, until the envoy has finished.
@(private)
keep_session :: proc(envoy: ^Envoy) -> Error {
	attempt := 0
	for !sync.atomic_load(&envoy.finished) {
		if sync.atomic_load(&envoy.draining) && drain_without_engine(envoy) {
			break
		}
		lose_if_lost(envoy)
		conn, dial_err := connect_engine(envoy)
		if dial_err == .Cancelled {
			continue // let go of by connect_engine: the drain has nothing left to wait for
		}
		if dial_err != nil {
			log.warnf("rivet: connect failed: %v", dial_err)
			backoff(envoy, &attempt, 0)
			continue
		}
		connected_at := mono_ms()
		retry_after := run_session(envoy, conn)
		dial_close(conn)
		// Lost first, if the session ended for that: the actors are aborted before what the connection's end has them do
		// (a raw websocket's close) is queued, which they then do without their user's hooks.
		lose_if_lost(envoy)
		drop_session(envoy)
		free_all(context.temp_allocator)
		if envoy.terminal || sync.atomic_load(&envoy.finished) {
			break
		}
		if mono_ms() - connected_at > 60_000 {
			attempt = 0
		}
		backoff(envoy, &attempt, retry_after)
	}
	state_save(envoy) // as it ends: drained, nothing hosted
	free_all(context.temp_allocator)
	if envoy.terminal {
		return .Failed
	}
	return nil
}

// How long one attempt to connect may take, as long as RivetKit's envoy gives one.
@(private)
CONNECT_TIMEOUT :: 30 * time.Second

// Connects to the engine. The attempt is made on a thread of its own (Dial), which this one waits for as a drain allows:
// told to stop meanwhile (a signal wakes it), the drain begins at once, and the attempt is waited for no longer than its
// deadline, rather than for as long as it takes (up to CONNECT_TIMEOUT, against an engine that takes the connection and
// never answers). Nor is it waited for past the moment the engine holds this envoy lost, so that its actors are stopped
// then (keep_session).
@(private)
connect_engine :: proc(envoy: ^Envoy) -> (conn: ^websocket.Conn, err: websocket.Error) {
	d := dial_start(envoy)
	if d == nil {
		return nil, .Connect_Failed
	}
	for {
		if conn, err, ended := dial_take(d); ended {
			return conn, err
		}
		// When this thread stops waiting for the attempt: the drain's deadline, or the moment the engine holds this envoy
		// lost (whose actors are stopped then); 0 for no sooner than it ends.
		limit := contact_deadline(envoy)
		now := mono_ms()
		if sync.atomic_load(&envoy.draining) {
			async.mutex_lock(&envoy.mutex)
			drain_unreached_locked(envoy, now)
			limit = min(limit, envoy.drain_deadline) if limit != 0 else envoy.drain_deadline
			free_retired_locked(envoy)
			hosting := len(envoy.instances) > 0 || len(envoy.retired) > 0
			async.mutex_unlock(&envoy.mutex)
			if !hosting {
				// Nothing is left for the engine to stop: the drain ends at once (drain_without_engine).
				dial_abandon(d)
				return nil, .Cancelled
			}
		}
		if limit != 0 && now >= limit {
			dial_abandon(d)
			return nil, .Timed_Out
		}
		// Woken as the attempt ends, by a signal, or by a job's message (which waits for the connection).
		session_sleep(&envoy.waiter, int(limit - now) if limit != 0 else -1)
	}
}

// One attempt to connect to the engine, on a thread of its own. It is the session's and the dialing thread's until both
// have let go of it: once the session has (abandoned it), the dialing thread closes what it connected, and no longer
// wakes the session, which may have ended. Everything in it is on the heap.
//
// An attempt abandoned (at the drain's deadline, or as the engine holds the envoy lost, after which the envoy takes a
// new key) may still succeed later, under the key it was made with. What it connects is never used: the session holds
// no reference to it, and the dialing thread closes it as soon as the handshake ends (dial_run), before a word of the
// protocol is said on it (the session says the metadata first, and only on a connection it took): the engine sees a
// connection under that key open and close before any message.
@(private)
Dial :: struct {
	url:       string,
	protocols: []string,
	waiter:    ^Session_Wait, // the session's, woken as the attempt ends
	mutex:     sync.Mutex,
	ended:     bool,
	abandoned: bool,
	conn:      ^websocket.Conn,
	err:       websocket.Error,
	refs:      int,
}

@(private)
dial_start :: proc(envoy: ^Envoy) -> ^Dial {
	heap := runtime.heap_allocator()
	d := new(Dial, heap)
	d.url = connect_url(envoy, heap)
	protocols := connect_protocols(envoy, context.temp_allocator)
	d.protocols = make([]string, len(protocols), heap)
	for protocol, i in protocols {
		d.protocols[i] = strings.clone(protocol, heap)
	}
	d.waiter = &envoy.waiter
	d.refs = 2
	// The thread frees itself, maybe after serve has returned: nothing of the caller's context (its allocator, its
	// logger) is the thread's.
	context = runtime.default_context()
	if thread.create_and_start_with_poly_data(d, dial_run, context, self_cleanup = true) == nil {
		d.refs = 1
		dial_release(d)
		return nil
	}
	return d
}

@(private)
dial_run :: proc(d: ^Dial) {
	context.allocator = runtime.heap_allocator()
	async.timeout(CONNECT_TIMEOUT) // the whole attempt's, which dial's timeout is each step's
	conn, err := websocket.dial(d.url, {protocols = d.protocols, timeout_ms = int(CONNECT_TIMEOUT / time.Millisecond)}) // nil on an error
	async.thread_end()
	sync.mutex_lock(&d.mutex)
	d.conn, d.err, d.ended = conn, err, true
	abandoned := d.abandoned
	if !abandoned {
		session_wake(d.waiter)
	}
	sync.mutex_unlock(&d.mutex)
	if abandoned {
		dial_close(conn)
	}
	dial_release(d)
}

// The attempt's connection, or why there is none, once it has ended; the session has let go of it then.
@(private)
dial_take :: proc(d: ^Dial) -> (conn: ^websocket.Conn, err: websocket.Error, ended: bool) {
	sync.mutex_lock(&d.mutex)
	conn, err, ended = d.conn, d.err, d.ended
	sync.mutex_unlock(&d.mutex)
	if ended {
		dial_release(d)
	}
	return
}

// The session lets go of the attempt without waiting for it to end.
@(private)
dial_abandon :: proc(d: ^Dial) {
	sync.mutex_lock(&d.mutex)
	d.abandoned = true
	conn := d.conn if d.ended else nil
	sync.mutex_unlock(&d.mutex)
	dial_close(conn)
	dial_release(d)
}

@(private)
dial_release :: proc(d: ^Dial) {
	if sync.atomic_sub(&d.refs, 1) != 1 {
		return
	}
	heap := runtime.heap_allocator()
	delete(d.url, heap)
	for protocol in d.protocols {
		delete(protocol, heap)
	}
	delete(d.protocols, heap)
	free(d, heap)
}

// Closes a connection a Dial made, which is on the heap.
@(private)
dial_close :: proc(conn: ^websocket.Conn) {
	if conn == nil {
		return
	}
	context.allocator = runtime.heap_allocator()
	websocket.destroy(conn)
}

@(private)
Phase :: enum {
	Starting,
	Running,
	Grace,
	Finalizing,
	Stopped,
}

@(private)
Stop_Kind :: enum {
	Sleep,
	Destroy,
}

@(private)
Envoy :: struct {
	registry:        ^Registry,
	config:          Config,
	key:             string,
	waiter:          Session_Wait, // the session's: the engine's socket, wakes, timers
	signal_base:     int, // signals seen as it began to serve: one more has it drain (signals.odin)
	run:             ^Serve_Run, // serve's, off a task; nil on one
	runtime:         async.Runtime_Handle, // serve's: where the session thread starts the actors' jobs
	session_done:    async.Sema, // posted by the session thread as it ends
	result:          Error, // what the session thread ended with
	mutex:           async.Mutex,
	outbox:          [dynamic][]byte,
	instances:       map[string]^Instance,
	live:            map[u64]^Instance,
	retired:         [dynamic]^Instance,
	actor_tasks:     int, // the actors' root tasks (mailboxes, background tasks) not ended: atomic, see end_actors
	next_serial:     u64,
	pending:         map[u32]^Pending,
	next_request_id: u32,
	sockets:         map[Tunnel_Key]u64,
	requests:        map[Tunnel_Key]^Tunnel_Request,
	streams:         map[Tunnel_Key]^Response_Stream,
	metadata:        protocol.Protocol_Metadata,
	has_metadata:    bool,
	last_contact_ms: i64, // mono_ms of the engine's last Init or ping, on a connection it has said Init on; 0 for none under this key
	initialized:     bool, // the engine has said Init on this connection
	draining:        bool,
	finished:        bool,
	stopping_sent:   bool,
	drain_deadline:  i64, // mono_ms, set as the drain begins (begin_drain_locked), on the session's thread
	drain_sweep_at:  i64, // mono_ms
	drain_unreachable_said: bool,
	terminal:        bool,
	state:           Envoy_State, // state.odin's
}

@(private)
Pending_Fork :: struct {
	fork_id:   []byte,
	actor_id:  string,
	key:       []string,
	forked_at: i64,
	input:     []byte,
}

@(private)
Instance :: struct {
	envoy:             ^Envoy,
	definition:        ^Actor_Definition,
	serial:            u64,
	arena:             virtual.Arena,
	vars_arena:        virtual.Arena,
	vars:              rawptr,
	ctx:               Context,
	input:             []byte,
	pending_fork:      Maybe(Pending_Fork),
	phase:             Phase,
	stop_kind:         Stop_Kind,
	stop_received:     bool,
	migrating:         bool,
	startup_stop:      Maybe(protocol.Stop_Actor_Reason),
	mailbox_mutex:     async.Mutex,
	mailbox:           queue.Queue(Job),
	scheduled:         bool,
	mailbox_task:      uintptr, // the running job's async.caller_id
	event_index:       i64,
	unacked:           [dynamic]Pending_Event,
	sleep_requested:   bool,
	destroy_requested: bool,
	last_active_ms:    i64,
	idle_since_ms:     i64,
	timers:            [dynamic]Timer_Entry,
	next_timer:        u64,
	tasks:             int,
	keep_awake:        int,
	wait_until:        int,
	run_active:        bool,
	abort:             bool,
	background:        map[u64]async.Task(async.Nothing), // its background tasks, to cancel on abort
	next_background:   u64,
	job:               async.Task(async.Nothing), // the mailbox job running, to cancel when a start is stopped
	conns:             [dynamic]^Conn,
	conn_count:        int,
	http_active:       int,
	db_mutex:          async.Recursive_Mutex,
	transaction_depth: int,
	dispatch:          ^Dispatch,
	alarm_at:          i64,
	alarm_posted:      bool,
	last_pushed_alarm: Maybe(i64),
	alarm_dirty:       bool,
	alarm_ever_pushed: bool,
	run_wake_at:       i64,
	history_inserts:   int,
	grace_deadline_ms: i64,
	finalize_posted:   bool,
	inspector_token:   string,
}

@(private)
Dispatch :: struct {
	deadline_ms: i64,
	timeout_ms:  int,
	hook:        string,
	reply:       Dispatch_Reply,
	aborted:     bool,
	claimed:     bool,
	scope:       async.Deadline_Scope, // the handler's task's deadline, until end_dispatch
}

@(private)
Http_Reply :: struct {
	key:      Tunnel_Key,
	encoding: Encoding,
}

@(private)
Conn_Action_Reply :: struct {
	key:       Tunnel_Key,
	encoding:  Encoding,
	action_id: u64,
}

@(private)
Conn_Reject_Reply :: struct {
	key:      Tunnel_Key,
	encoding: Encoding,
}

@(private)
Lifecycle_Reply :: struct {}

@(private)
Dispatch_Reply :: union {
	Http_Reply,
	Conn_Action_Reply,
	Conn_Reject_Reply,
	Lifecycle_Reply,
}

@(private)
Pending_Event :: struct {
	index: i64,
	frame: []byte,
}

@(private)
Pending :: struct {
	done:  async.Sema,
	frame: []byte,
}

@(private)
Tunnel_Key :: struct {
	gateway_id: protocol.Gateway_Id,
	request_id: protocol.Request_Id,
}

@(private)
Tunnel_Request :: struct {
	key:          Tunnel_Key,
	serial:       u64,
	arena:        virtual.Arena,
	request:      http.Request,
	body:         [dynamic]byte,
	consumed:     u64,
	acknowledged: u64,
	dispatched:   bool,
	aborted:      bool,
}

@(private)
Response_Stream :: struct {
	key:      Tunnel_Key,
	sent:     u64,
	consumed: u64,
	aborted:  bool,
	cond:     async.Cond,
}

@(private)
Job :: union {
	Start_Job,
	Stop_Job,
	Finalize_Job,
	^Tunnel_Request,
	Socket_Open_Job,
	Socket_Message_Job,
	Socket_Close_Job,
	Alarm_Job,
	Closure_Job,
}

@(private)
Start_Job :: struct {
	fresh: bool,
}

@(private)
Stop_Job :: struct {
	kind: Stop_Kind,
}

@(private)
Finalize_Job :: struct {
	deadline_reached: bool,
}

@(private)
Socket_Open_Job :: struct {
	conn: ^Conn,
}

@(private)
Socket_Message_Job :: struct {
	key:    Tunnel_Key,
	data:   []byte,
	binary: bool,
}

@(private)
Socket_Close_Job :: struct {
	key:    Tunnel_Key,
	code:   u16,
	reason: string,
}

// Runs a schedule pass. `after_start` is the pass every start runs (as RivetKit does), which
// acks an alarm the engine fired to wake the actor even when nothing is due; it leaves the run
// wake to the start itself.
@(private)
Alarm_Job :: struct {
	after_start: bool,
}

@(private)
Closure_Job :: struct {
	call: Closure_Call,
}

// The wall clock, in Unix milliseconds: for what is said in the engine's time (an alarm, a schedule) and for an actor's
// own timers.
@(private)
now_ms :: proc() -> i64 {
	return time.to_unix_nanoseconds(time.now()) / 1_000_000
}

// The envoy's own clock, in milliseconds since an arbitrary point, never 0: for how long since the engine was last heard
// from, and how long until a drain's deadline or an attempt's end. Monotonic, as RivetKit's envoy times these (Instant),
// so that the wall clock stepped (by NTP, or by hand) neither loses the actors nor ends a drain, nor keeps one going.
@(private)
mono_ms :: proc() -> i64 {
	return i64(time.tick_diff({}, time.tick_now()) / time.Millisecond) + 1
}

@(private)
new_envoy_key :: proc() -> string {
	context.random_generator = crypto.random_generator() // whatever the caller's context has
	return uuid.to_string_allocated(uuid.generate_v4(), runtime.heap_allocator())
}

@(private)
connect_url :: proc(envoy: ^Envoy, allocator := context.allocator) -> string {
	endpoint := envoy.config.endpoint
	switch {
	case strings.has_prefix(endpoint, "https://"):
		endpoint = strings.concatenate({"wss://", endpoint[len("https://"):]}, context.temp_allocator)
	case strings.has_prefix(endpoint, "http://"):
		endpoint = strings.concatenate({"ws://", endpoint[len("http://"):]}, context.temp_allocator)
	}
	return fmt.aprintf(
		"%s/envoys/connect?protocol_version=%d&namespace=%s&envoy_key=%s&version=%d&pool_name=%s",
		strings.trim_right(endpoint, "/"),
		protocol.VERSION,
		net.percent_encode(envoy.config.namespace, context.temp_allocator),
		net.percent_encode(envoy.key, context.temp_allocator),
		envoy.config.version,
		net.percent_encode(envoy.config.pool, context.temp_allocator),
		allocator = allocator,
	)
}

@(private)
connect_protocols :: proc(envoy: ^Envoy, allocator := context.allocator) -> []string {
	if envoy.config.token == "" {
		return slice_of_strings({"rivet"}, allocator)
	}
	return slice_of_strings({"rivet", fmt.aprintf("rivet_token.%s", envoy.config.token, allocator = allocator)}, allocator)
}

@(private)
slice_of_strings :: proc(values: []string, allocator := context.allocator) -> []string {
	result := make([]string, len(values), allocator)
	copy(result, values)
	return result
}

// Waits before the next attempt to connect: no longer than a drain has left, nor past the moment the engine holds this
// envoy lost, and, told to stop meanwhile, no longer.
@(private)
backoff :: proc(envoy: ^Envoy, attempt: ^int, retry_after_ms: int) {
	delay: int
	if retry_after_ms > 0 {
		hint := clamp(retry_after_ms, 100, 5_000)
		delay = hint + rand.int_max(hint)
	} else {
		delay = rand.int_max(min(1_000 << uint(min(attempt^, 3)), 4_000) + 1)
	}
	attempt^ += 1
	until := mono_ms() + i64(delay)
	draining := sync.atomic_load(&envoy.draining)
	if draining {
		until = min(until, envoy.drain_deadline + 1) // set as the drain began, on this thread
	}
	if lost_at := contact_deadline(envoy); lost_at != 0 {
		until = min(until, lost_at) // its actors are stopped then
	}
	for {
		left := until - mono_ms()
		if left <= 0 || !session_sleep(&envoy.waiter, int(left)) {
			return
		}
		// Woken: by a job's message, which waits for the connection, or by a signal, which the drain looks at at once.
		if !draining && sync.atomic_load(&envoy.draining) {
			return
		}
	}
}

// Draining while the engine is out of reach: it is what stops the actors, so the envoy waits for it until the drain's
// deadline (the drain period and the stop threshold from when it was told to stop), trying to connect meanwhile, each
// attempt waited for no longer than that, and then ends without it (at once if it hosts nothing). The actors it still
// hosts are aborted, and stay in the state file, if there is one, for the next process to report stopped. True once it
// ends. Called on the session's thread, between connections.
@(private)
drain_without_engine :: proc(envoy: ^Envoy) -> bool {
	now := mono_ms()
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	free_retired_locked(envoy) // those lost, say, once their tasks have ended
	if len(envoy.instances) == 0 && len(envoy.retired) == 0 {
		sync.atomic_store(&envoy.finished, true)
		return true
	}
	drain_unreached_locked(envoy, now)
	if now <= envoy.drain_deadline {
		return false
	}
	log.warnf(
		"rivet: the engine was out of reach for the whole drain: ending with %d actors not stopped (%d running, %d stopping, whose stop the engine has not acknowledged or whose tasks have not ended)",
		len(envoy.instances) + len(envoy.retired),
		len(envoy.instances),
		len(envoy.retired),
	)
	for _, instance in envoy.instances {
		instance.phase = .Stopped
		signal_abort(instance)
	}
	sync.atomic_store(&envoy.finished, true)
	return true
}

// Begins the drain, or goes on with it, without the engine, and says so once.
@(private)
drain_unreached_locked :: proc(envoy: ^Envoy, now: i64) {
	begin_drain_locked(envoy, now)
	if !envoy.drain_unreachable_said {
		envoy.drain_unreachable_said = true
		log.infof("rivet: draining with the engine out of reach: waiting up to %d ms for it", max(envoy.drain_deadline - now, 0))
	}
}

// When the engine holds this envoy lost, as RivetKit's envoy judges it: its lost threshold after the last it heard from
// the engine (an Init, or a ping on a connection it has said Init on), whether connected then or not. The engine pings
// every 3 s (every half threshold, if that is shorter), and closes a connection it has had no pong on for its ping
// timeout, but a connection that goes silent without closing (a network that drops everything, a peer gone) is noticed
// only by this. 0 before the engine has been heard from under this key.
@(private)
contact_deadline :: proc(envoy: ^Envoy) -> i64 {
	if envoy.last_contact_ms == 0 {
		return 0
	}
	// A millisecond more: the contact's time is rounded down to its millisecond, and the deadline is not to come before the
	// whole threshold has passed since it.
	return envoy.last_contact_ms + max(envoy.metadata.envoy_lost_threshold, 1) + 1
}

@(private)
run_session :: proc(envoy: ^Envoy, conn: ^websocket.Conn) -> (retry_after_ms: int) {
	if !write_message(envoy, conn, metadata_message(envoy)) {
		return 0
	}
	frame_arena: virtual.Arena
	if virtual.arena_init_growing(&frame_arena) != nil {
		return 0
	}
	defer virtual.arena_destroy(&frame_arena)

	if !session_wait_attach(&envoy.waiter, conn.socket) {
		return 0
	}
	defer session_wait_detach(&envoy.waiter)
	envoy.initialized = false
	connected_at := mono_ms()
	init_by := connected_at + i64(CONNECT_TIMEOUT / time.Millisecond)
	timeout_ms := 0
	for {
		wait := session_wait(&envoy.waiter, timeout_ms)
		if wait == .Failed {
			log.warn("rivet: connection lost")
			return 0
		}
		// What has come is read before the engine's silence is judged: a ping that came in time, but that this thread
		// was too late to read (held up by a write, or not scheduled), is the engine's word all the same. Past a deadline,
		// the socket is read even if the wait ended otherwise (reading what is not there costs nothing: it never waits).
		now := mono_ms()
		lost_by := contact_deadline(envoy)
		late := (lost_by != 0 && now >= lost_by) || (!envoy.initialized && now >= init_by)
		if wait == .Readable || late {
			if websocket.fill(conn) != nil {
				log.warn("rivet: connection lost")
				return 0
			}
		}
		for {
			message, found, err := websocket.next(conn)
			if err != nil {
				log.warnf("rivet: protocol error: %v", err)
				return 0
			}
			if !found {
				break
			}
			#partial switch message.opcode {
			case .Binary:
				virtual.arena_free_all(&frame_arena)
				if !handle_frame(envoy, conn, message.data, virtual.arena_allocator(&frame_arena)) {
					log.warn("rivet: connection lost")
					return 0
				}
			case .Close:
				code, reason := websocket.close_code(message)
				log.warnf("rivet: engine closed connection %d %s", code, reason)
				return close_retry_after(envoy, reason)
			}
		}
		if lost_at := contact_deadline(envoy); lost_at != 0 && now >= lost_at {
			log.warnf("rivet: heard nothing from the engine for %d ms on a connection still open: leaving it", now - envoy.last_contact_ms)
			return 0
		}
		if !envoy.initialized && now >= init_by {
			log.warn("rivet: the engine took the connection but never said Init: leaving it")
			return 0
		}
		next_ms := run_timers(envoy)
		state_save(envoy)
		if !flush_outbox(envoy, conn) {
			return 0
		}
		free_all(context.temp_allocator)
		if sync.atomic_load(&envoy.finished) {
			websocket.write(conn, .Close, {0x03, 0xE8}, write_timeout_ms(envoy))
			return 0
		}
		if lost_at := contact_deadline(envoy); lost_at != 0 {
			next_ms = min(next_ms, lost_at)
		}
		if !envoy.initialized {
			next_ms = min(next_ms, init_by)
		}
		timeout_ms = int(clamp(next_ms - mono_ms(), 0, MAX_POLL_MS))
	}
}

@(private)
close_retry_after :: proc(envoy: ^Envoy, reason: string) -> int {
	code, _, rest := strings.partition(reason, ";")
	code, _, _ = strings.partition(code, "#")
	if code == "pool.not_found" || code == "ws.eviction" {
		envoy.terminal = true
		return 0
	}
	if strings.has_prefix(rest, "retry_after_ms=") {
		value, _, _ := strings.partition(rest[len("retry_after_ms="):], "#")
		if parsed, ok := strconv.parse_int(value); ok {
			return parsed
		}
	}
	return 0
}

@(private)
write_message :: proc(envoy: ^Envoy, conn: ^websocket.Conn, message: protocol.To_Rivet) -> bool {
	frame, err := bare.marshal(message, context.temp_allocator)
	if err != nil {
		log.errorf("rivet: encode failed: %v", err)
		return true
	}
	return websocket.write(conn, .Binary, frame, write_timeout_ms(envoy)) == nil
}

// How long a write to the engine may wait for the socket to take it: 30 s at most, as long as websocket.write gives one,
// and no longer than the engine is still held to be there (its lost threshold since it was last heard from), nor past
// the drain's deadline. Against a peer that takes nothing more (a network that drops everything), a write holds up
// neither the judgment of the engine's silence nor the drain's end.
@(private)
write_timeout_ms :: proc(envoy: ^Envoy) -> int {
	now := mono_ms()
	until := now + 30_000
	if lost_at := contact_deadline(envoy); lost_at != 0 {
		until = min(until, lost_at)
	}
	if sync.atomic_load(&envoy.draining) && envoy.drain_deadline != 0 {
		until = min(until, envoy.drain_deadline) // set as the drain began, on this thread
	}
	return int(max(until - now, 0))
}

@(private)
metadata_message :: proc(envoy: ^Envoy) -> protocol.To_Rivet {
	names := make(map[string]protocol.Actor_Name, context.temp_allocator)
	for name, definition in envoy.registry.definitions {
		builder := strings.builder_make(context.temp_allocator)
		strings.write_byte(&builder, '{')
		first := true
		if definition.options.icon != "" {
			strings.write_string(&builder, `"icon":`)
			write_json_string(&builder, definition.options.icon)
			first = false
		}
		if definition.options.display_name != "" {
			if !first {
				strings.write_byte(&builder, ',')
			}
			strings.write_string(&builder, `"name":`)
			write_json_string(&builder, definition.options.display_name)
		}
		strings.write_byte(&builder, '}')
		names[name] = {metadata = strings.to_string(builder)}
	}
	return protocol.To_Rivet_Metadata{prepopulate_actor_names = names, metadata = `{"rivetkit":{"version":"3.1.2"}}`}
}

@(private)
flush_outbox :: proc(envoy: ^Envoy, conn: ^websocket.Conn) -> bool {
	async.mutex_lock(&envoy.mutex)
	frames := envoy.outbox
	envoy.outbox = make([dynamic][]byte, 0, 16, runtime.heap_allocator())
	async.mutex_unlock(&envoy.mutex)
	defer delete(frames)
	for frame, index in frames {
		if websocket.write(conn, .Binary, frame, write_timeout_ms(envoy)) != nil {
			for remaining in frames[index:] {
				delete(remaining, runtime.heap_allocator())
			}
			return false
		}
		delete(frame, runtime.heap_allocator())
	}
	return true
}

@(private)
enqueue :: proc(envoy: ^Envoy, message: protocol.To_Rivet) {
	async.mutex_lock(&envoy.mutex)
	enqueue_locked(envoy, message)
	async.mutex_unlock(&envoy.mutex)
	wake(envoy)
}

@(private)
enqueue_locked :: proc(envoy: ^Envoy, message: protocol.To_Rivet) {
	frame, err := bare.marshal(message, runtime.heap_allocator())
	if err != nil {
		log.errorf("rivet: encode failed: %v", err)
		return
	}
	append(&envoy.outbox, frame)
}

@(private)
wake :: proc(envoy: ^Envoy) {
	session_wake(&envoy.waiter)
}

@(private)
drop_session :: proc(envoy: ^Envoy) {
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	for _, pending in envoy.pending {
		pending.frame = nil
		async.sema_post(&pending.done)
	}
	clear(&envoy.pending)
	state_session_lost_locked(envoy)
	for frame in envoy.outbox {
		delete(frame, runtime.heap_allocator())
	}
	clear(&envoy.outbox)
	envoy.stopping_sent = false
	for _, request in envoy.requests {
		if request.dispatched {
			request.aborted = true
			continue
		}
		if instance, found := envoy.live[request.serial]; found {
			sync.atomic_sub(&instance.http_active, 1)
		}
		free_request(request)
	}
	clear(&envoy.requests)
	for _, stream in envoy.streams {
		stream.aborted = true
		async.cond_broadcast(&stream.cond)
	}
	clear(&envoy.streams)
	for key, serial in envoy.sockets {
		if instance, found := envoy.live[serial]; found {
			push_job(instance, Socket_Close_Job{key = key, code = 1001, reason = strings.clone("gateway disconnected", runtime.heap_allocator())})
		}
	}
	clear(&envoy.sockets)
}

// If the engine holds this envoy lost, and has given its actors to others or will, they stop here, and the envoy comes
// back under a new key, as one the engine has not seen.
@(private)
lose_if_lost :: proc(envoy: ^Envoy) {
	lost_at := contact_deadline(envoy)
	if lost_at == 0 || mono_ms() < lost_at {
		return
	}
	lose_instances(envoy)
	async.mutex_lock(&envoy.mutex)
	take_new_key_locked(envoy)
	async.mutex_unlock(&envoy.mutex)
}

// The envoy comes back as one the engine has not seen: the next connection is under a new key. Called with the envoy's
// mutex held, between connections.
@(private)
take_new_key_locked :: proc(envoy: ^Envoy) {
	delete(envoy.key, runtime.heap_allocator())
	envoy.key = new_envoy_key()
	state_new_key_locked(envoy)
	envoy.last_contact_ms = 0
}

// The engine holds this envoy lost: it has heard nothing from it for its lost threshold, and gives its actors to others.
// They stop here at once, so that no actor runs in two places.
@(private)
lose_instances :: proc(envoy: ^Envoy) {
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	log.warnf("rivet: the engine holds this envoy lost (nothing heard from it for %d ms, its lost threshold): stopping its %d actors", envoy.metadata.envoy_lost_threshold, len(envoy.instances))
	for _, instance in envoy.instances {
		instance.phase = .Stopped
		signal_abort(instance)
		clear_unacked(instance)
		append(&envoy.retired, instance)
	}
	clear(&envoy.instances)
	for instance in envoy.retired {
		clear_unacked(instance)
	}
}

@(private)
clear_unacked :: proc(instance: ^Instance) {
	for event in instance.unacked {
		delete(event.frame, runtime.heap_allocator())
	}
	clear(&instance.unacked)
}

// false if an answer to the engine (a pong, an ack) could not be written: the connection is to be left, as a write that
// failed may have sent part of its frame, and whatever were written after it would be read as the rest.
@(private)
handle_frame :: proc(envoy: ^Envoy, conn: ^websocket.Conn, data: []byte, allocator: runtime.Allocator) -> (written: bool) {
	context.allocator = allocator
	message: protocol.To_Envoy
	if err := bare.unmarshal(data, &message, allocator); err != nil {
		log.errorf("rivet: decode failed: %v", err)
		return true
	}
	switch value in message {
	case protocol.To_Envoy_Ping:
		if envoy.initialized {
			// A ping before Init is answered, but is not taken for the engine's word, as RivetKit's envoy does not.
			envoy.last_contact_ms = mono_ms()
		}
		return write_message(envoy, conn, protocol.To_Rivet_Pong{ts = value.ts})
	case protocol.To_Envoy_Init:
		async.mutex_lock(&envoy.mutex)
		envoy.metadata = value.metadata
		envoy.has_metadata = true
		state_report_orphans_locked(envoy)
		async.mutex_unlock(&envoy.mutex)
		envoy.initialized = true
		envoy.last_contact_ms = mono_ms()
		log.infof("rivet: connected to %s as %s", envoy.config.endpoint, envoy.key)
		resend_unacked(envoy)
	case protocol.To_Envoy_Commands:
		for command in value {
			handle_command(envoy, command)
		}
		return ack_commands(envoy, conn, value)
	case protocol.To_Envoy_Ack_Events:
		acknowledge(envoy, value.last_event_checkpoints)
	case protocol.To_Envoy_Kv_Response:
		complete(envoy, value.request_id, data)
	case protocol.To_Envoy_Sqlite_Exec_Response:
		complete(envoy, value.request_id, data)
	case protocol.To_Envoy_Sqlite_Execute_Response:
		complete(envoy, value.request_id, data)
	case protocol.To_Envoy_Sqlite_Execute_Batch_Response:
		complete(envoy, value.request_id, data)
	case protocol.To_Envoy_Tunnel_Message:
		handle_tunnel(envoy, value)
	case protocol.To_Envoy_Sqlite_Get_Pages_Response,
	     protocol.To_Envoy_Sqlite_Commit_Response,
	     protocol.To_Envoy_Sqlite_Commit_Stage_Begin_Response,
	     protocol.To_Envoy_Sqlite_Commit_Stage_Segment_Response,
	     protocol.To_Envoy_Sqlite_Commit_Finalize_Response,
	     protocol.To_Envoy_Sqlite_Prove_Tail,
	     protocol.To_Envoy_Pre_Connect:
	// One connection per node, so there is no engine to choose between: RivetKit's
	// single-connection transport ignores the pre-connect the same way.
	}
	return true
}

@(private)
resend_unacked :: proc(envoy: ^Envoy) {
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	if sync.atomic_load(&envoy.draining) {
		envoy.stopping_sent = false
	}
	for _, instance in envoy.live {
		for event in instance.unacked {
			append(&envoy.outbox, slice_clone(event.frame, runtime.heap_allocator()))
		}
	}
}

@(private)
acknowledge :: proc(envoy: ^Envoy, checkpoints: []protocol.Actor_Checkpoint) {
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	for checkpoint in checkpoints {
		state_acknowledged_locked(envoy, checkpoint)
		for _, instance in envoy.live {
			if instance.ctx.actor_id != checkpoint.actor_id || instance.ctx.generation != checkpoint.generation {
				continue
			}
			kept := 0
			for event in instance.unacked {
				if event.index <= checkpoint.index {
					delete(event.frame, runtime.heap_allocator())
				} else {
					instance.unacked[kept] = event
					kept += 1
				}
			}
			resize(&instance.unacked, kept)
		}
	}
}

@(private)
complete :: proc(envoy: ^Envoy, request_id: u32, data: []byte) {
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	pending, ok := envoy.pending[request_id]
	if !ok {
		return
	}
	delete_key(&envoy.pending, request_id)
	pending.frame = slice_clone(data, runtime.heap_allocator())
	async.sema_post(&pending.done)
}

@(private)
round_trip :: proc(envoy: ^Envoy, message: ^protocol.To_Rivet, request_id: ^u32) -> (response: protocol.To_Envoy, err: Error) {
	heap := runtime.heap_allocator()
	pending := new(Pending, heap)
	defer free(pending, heap)
	async.mutex_lock(&envoy.mutex)
	if sync.atomic_load(&envoy.finished) {
		// The session has ended, or is ending: nothing would answer.
		async.mutex_unlock(&envoy.mutex)
		return {}, .Disconnected
	}
	id := envoy.next_request_id
	envoy.next_request_id += 1
	envoy.pending[id] = pending
	request_id^ = id
	enqueue_locked(envoy, message^)
	async.mutex_unlock(&envoy.mutex)
	wake(envoy)

	if why := sema_wait_for(&pending.done, REQUEST_TIMEOUT); why != nil {
		async.mutex_lock(&envoy.mutex)
		_, waiting := envoy.pending[id]
		if waiting {
			delete_key(&envoy.pending, id)
		}
		async.mutex_unlock(&envoy.mutex)
		if waiting {
			return {}, transport_error_of(why)
		}
		// Answered as it timed out: the answer is on its way, and `pending` is the answerer's until it comes.
		async.shield()
		async.sema_wait(&pending.done)
	}
	if pending.frame == nil {
		return {}, .Disconnected
	}
	defer delete(pending.frame, heap)
	if bare.unmarshal(pending.frame, &response) != nil {
		return {}, .Decode_Failed
	}
	return response, nil
}

@(private)
find_instance :: proc(envoy: ^Envoy, actor_id: string, generation: Maybe(u32)) -> ^Instance {
	instance, ok := envoy.instances[actor_id]
	if !ok {
		return nil
	}
	if expected, has := generation.?; has && expected != instance.ctx.generation {
		return nil
	}
	return instance
}

// Acks a command batch as soon as it is processed, with the highest index per actor generation,
// as RivetKit's envoy does. The engine stops replaying acked commands on reconnect, and a 3.1.2
// engine waits for a start's ack before it delivers a stop for that generation.
@(private)
ack_commands :: proc(envoy: ^Envoy, conn: ^websocket.Conn, commands: protocol.To_Envoy_Commands) -> (written: bool) {
	if len(commands) == 0 {
		return true
	}
	highest := make([dynamic]protocol.Actor_Checkpoint, 0, len(commands), context.temp_allocator)
	outer: for command in commands {
		checkpoint := command.checkpoint
		for &seen in highest {
			if seen.actor_id == checkpoint.actor_id && seen.generation == checkpoint.generation {
				seen.index = max(seen.index, checkpoint.index)
				continue outer
			}
		}
		append(&highest, checkpoint)
	}
	return write_message(envoy, conn, protocol.To_Rivet_Ack_Commands{last_command_checkpoints = highest[:]})
}

@(private)
handle_command :: proc(envoy: ^Envoy, command: protocol.Command_Wrapper) {
	checkpoint := command.checkpoint
	switch value in command.inner {
	case protocol.Command_Start_Actor:
		definition, known := envoy.registry.definitions[value.config.name]
		if !known {
			log.errorf("rivet: unknown actor %s", value.config.name)
			send_orphan_stopped(envoy, checkpoint, .Error, "unknown actor")
			return
		}
		async.mutex_lock(&envoy.mutex)
		defer async.mutex_unlock(&envoy.mutex)
		if state_below_floor_locked(envoy, checkpoint.actor_id, checkpoint.generation) {
			// A start replayed for a generation this envoy reported stopped (the process before this one hosted it), or
			// an older one: that generation has ended, and the engine knows it. As RivetKit's envoy drops it.
			log.infof("rivet: dropped a start of actor %s generation %d, reported stopped", checkpoint.actor_id, checkpoint.generation)
			return
		}
		if existing, exists := envoy.instances[checkpoint.actor_id]; exists {
			if existing.ctx.generation >= checkpoint.generation {
				return
			}
			existing.phase = .Stopped
			signal_abort(existing)
			delete_key(&envoy.instances, checkpoint.actor_id)
			append(&envoy.retired, existing)
		}
		instance := new_instance(envoy, definition, checkpoint, value)
		envoy.instances[instance.ctx.actor_id] = instance
		envoy.live[instance.serial] = instance
		push_job(instance, Start_Job{fresh = is_fresh(value.preloaded_kv)})
	case protocol.Command_Stop_Actor:
		async.mutex_lock(&envoy.mutex)
		instance := find_instance(envoy, checkpoint.actor_id, checkpoint.generation)
		if instance == nil {
			async.mutex_unlock(&envoy.mutex)
			send_orphan_stopped(envoy, checkpoint, .Ok, "")
			return
		}
		if !instance.stop_received {
			instance.stop_received = true
			if instance.migrating {
				// RivetKit 3.1.2: a stop during onMigrate aborts the start. The hook sees
				// `aborted(ctx)`, and start_instance abandons the start once it returns.
				instance.startup_stop = value.reason
				signal_abort(instance)
				async.cancel(instance.job) // onMigrate's: its waits end at once
			}
			kind := Stop_Kind.Sleep
			if value.reason == .Stop_Intent || value.reason == .Destroy {
				kind = .Destroy
			}
			push_job(instance, Stop_Job{kind = kind})
		}
		async.mutex_unlock(&envoy.mutex)
	}
}

@(private)
is_fresh :: proc(preloaded: Maybe(protocol.Preloaded_Kv)) -> bool {
	value, ok := preloaded.?
	if !ok || len(value.entries) > 0 {
		return false
	}
	for prefix in value.requested_prefixes {
		if len(prefix) == 0 {
			return true
		}
	}
	return false
}

@(private)
send_orphan_stopped :: proc(envoy: ^Envoy, checkpoint: protocol.Actor_Checkpoint, code: protocol.Stop_Code, message: string) {
	event := protocol.Event_Wrapper {
		checkpoint = {actor_id = checkpoint.actor_id, generation = checkpoint.generation, index = 0},
		inner = protocol.Event_Actor_State_Update{state = protocol.Actor_State_Stopped{code = code, message = message if message != "" else nil}},
	}
	events := []protocol.Event_Wrapper{event}
	enqueue(envoy, protocol.To_Rivet_Events(events))
}

@(private)
new_instance :: proc(envoy: ^Envoy, definition: ^Actor_Definition, checkpoint: protocol.Actor_Checkpoint, start: protocol.Command_Start_Actor) -> ^Instance {
	heap := runtime.heap_allocator()
	instance := new(Instance, heap)
	instance.envoy = envoy
	instance.definition = definition
	envoy.next_serial += 1
	instance.serial = envoy.next_serial
	_ = virtual.arena_init_growing(&instance.arena)
	allocator := virtual.arena_allocator(&instance.arena)
	key: []string
	key_text: Maybe(string)
	if text, has_key := start.config.key.?; has_key {
		key = parse_slash_key(text, allocator)
		key_text = strings.clone(text, allocator)
	}
	if data, has_input := start.config.input.?; has_input {
		instance.input = slice_clone(data, allocator)
	}
	if fork, forking := start.fork.?; forking {
		pending := Pending_Fork {
			fork_id   = slice_clone(fork.fork_id, allocator),
			actor_id  = strings.clone(fork.actor_id, allocator),
			forked_at = fork.forked_at,
			input     = instance.input,
		}
		if text, has_key := fork.key.?; has_key {
			pending.key = parse_slash_key(text, allocator)
		}
		instance.pending_fork = pending
	}
	instance.ctx = {
		actor_id   = strings.clone(checkpoint.actor_id, allocator),
		name       = strings.clone(start.config.name, allocator),
		key        = key,
		key_text   = key_text,
		generation = checkpoint.generation,
		region     = envoy.config.region,
		namespace  = envoy.config.namespace,
		instance   = instance,
	}
	queue.init(&instance.mailbox, allocator = heap)
	instance.unacked = make([dynamic]Pending_Event, heap)
	instance.timers = make([dynamic]Timer_Entry, heap)
	instance.conns = make([dynamic]^Conn, heap)
	instance.background = make(map[u64]async.Task(async.Nothing), heap)
	instance.last_active_ms = now_ms()
	return instance
}

@(private)
free_instance :: proc(instance: ^Instance) {
	heap := runtime.heap_allocator()
	clear_unacked(instance)
	delete(instance.unacked)
	for entry in instance.timers {
		entry.call.release(entry.call.closure)
	}
	delete(instance.timers)
	for conn in instance.conns {
		free_conn(conn)
	}
	delete(instance.conns)
	delete(instance.background)
	for {
		job, ok := queue.pop_front_safe(&instance.mailbox)
		if !ok {
			break
		}
		discard_job(job)
	}
	queue.destroy(&instance.mailbox)
	if instance.vars != nil {
		virtual.arena_destroy(&instance.vars_arena)
	}
	virtual.arena_destroy(&instance.arena)
	free(instance, heap)
}

@(private)
discard_job :: proc(job: Job) {
	heap := runtime.heap_allocator()
	#partial switch value in job {
	case ^Tunnel_Request:
		free_request(value)
	case Socket_Open_Job:
		free_conn(value.conn)
	case Socket_Message_Job:
		delete(value.data, heap)
	case Socket_Close_Job:
		delete(value.reason, heap)
	case Closure_Job:
		value.call.release(value.call.closure)
	}
}

@(private)
push_job :: proc(instance: ^Instance, job: Job) {
	async.mutex_lock(&instance.mailbox_mutex)
	queue.push_back(&instance.mailbox, job)
	submit := !instance.scheduled
	instance.scheduled = true
	async.mutex_unlock(&instance.mailbox_mutex)
	sync.atomic_store(&instance.last_active_ms, now_ms())
	if submit {
		// The mailbox's own task, of the runtime: not of whatever pushed the job, whose deadline must not end it.
		sync.atomic_add(&instance.envoy.actor_tasks, 1)
		mailbox := async.go_root(run_mailbox, instance)
		if mailbox == {} {
			sync.atomic_sub(&instance.envoy.actor_tasks, 1)
			log.errorf("rivet: %s %s: no runtime to run its jobs on", instance.ctx.name, instance.ctx.actor_id)
		}
		async.detach(mailbox)
	}
}

@(private)
is_idle :: proc(instance: ^Instance) -> bool {
	async.mutex_lock(&instance.mailbox_mutex)
	defer async.mutex_unlock(&instance.mailbox_mutex)
	return !instance.scheduled && queue.len(instance.mailbox) == 0
}

@(private)
on_mailbox :: proc(instance: ^Instance) -> bool {
	return sync.atomic_load(&instance.mailbox_task) == async.caller_id()
}

// Runs an actor's jobs, one after another, each a task of its own (so that a start stopped during onMigrate can be
// cancelled without what follows it), until its mailbox is empty.
@(private)
run_mailbox :: proc(instance: ^Instance) {
	envoy := instance.envoy
	for {
		async.mutex_lock(&instance.mailbox_mutex)
		job, ok := queue.pop_front_safe(&instance.mailbox)
		if !ok {
			instance.scheduled = false
			async.mutex_unlock(&instance.mailbox_mutex)
			break
		}
		async.mutex_unlock(&instance.mailbox_mutex)
		async.mutex_lock(&envoy.mutex)
		instance.job = async.go(run_job_task, instance, job)
		running := instance.job
		async.mutex_unlock(&envoy.mutex)
		if running == {} {
			run_job_task(instance, job)
		} else {
			async.await(running)
		}
		async.mutex_lock(&envoy.mutex)
		instance.job = {}
		async.mutex_unlock(&envoy.mutex)
		sync.atomic_store(&instance.last_active_ms, now_ms())
	}
	wake(envoy)
	sync.atomic_sub(&envoy.actor_tasks, 1) // the last it does: the envoy may be freed once none is left
}

@(private)
run_job_task :: proc(instance: ^Instance, job: Job) {
	sync.atomic_store(&instance.mailbox_task, async.caller_id())
	run_job(instance, job)
	sync.atomic_store(&instance.mailbox_task, 0)
}

@(private)
can_sleep_locked :: proc(instance: ^Instance) -> bool {
	if instance.sleep_requested || instance.destroy_requested {
		return false
	}
	if instance.keep_awake > 0 || instance.run_active {
		return false
	}
	if sync.atomic_load(&instance.conn_count) > 0 || sync.atomic_load(&instance.http_active) > 0 {
		return false
	}
	return is_idle(instance)
}

@(private)
can_finalize_locked :: proc(instance: ^Instance) -> bool {
	if instance.keep_awake > 0 || instance.wait_until > 0 {
		return false
	}
	if instance.stop_kind == .Sleep && instance.run_active {
		return false
	}
	if sync.atomic_load(&instance.http_active) > 0 {
		return false
	}
	return is_idle(instance)
}

@(private)
request_sleep_locked :: proc(instance: ^Instance) {
	if instance.sleep_requested || instance.destroy_requested {
		return
	}
	instance.sleep_requested = true
	queue_event_locked(instance, protocol.Event_Actor_Intent{intent = protocol.Actor_Intent_Sleep{}})
}

@(private)
DRAIN_SWEEP_GRACE_MS :: 5_000

// Begins the drain, once, whether the engine is reached or not: a stopping node waits for the engine to stop its actors
// over the advertised drain period (protocol v10), so a rolling deploy does not wake them all elsewhere at once.
// Shortly after the period, a sweep asks any actor the engine has not stopped to sleep, and the drain ends once each has
// had the stop threshold after the period. Without metadata nothing drives the drain, so the sweep runs at once. Both
// times are kept across reconnects, as RivetKit's envoy keeps them. Called with the envoy's mutex held.
@(private)
begin_drain_locked :: proc(envoy: ^Envoy, now_mono: i64) {
	if envoy.drain_deadline != 0 {
		return
	}
	stop_threshold := max(envoy.metadata.actor_stop_threshold, 1)
	period, sweep_grace: i64
	if envoy.has_metadata {
		period = max(envoy.metadata.envoy_drain_period, 0)
		sweep_grace = min(DRAIN_SWEEP_GRACE_MS, stop_threshold / 2)
	}
	envoy.drain_sweep_at = now_mono + period + sweep_grace
	envoy.drain_deadline = now_mono + period + stop_threshold
	log.infof("rivet: draining (engine drain period %d ms)", period)
}

// Runs what is due, and says when to look again: on mono_ms. The actors' timers are on the wall clock (now_ms), the
// drain's on the envoy's own (mono_ms).
@(private)
run_timers :: proc(envoy: ^Envoy) -> (next_mono_ms: i64) {
	now := now_ms()
	mono := mono_ms()
	next_ms := now + MAX_POLL_MS
	draining := sync.atomic_load(&envoy.draining)
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	next_mono_ms = mono + MAX_POLL_MS

	if draining {
		begin_drain_locked(envoy, mono)
		if !envoy.stopping_sent {
			envoy.stopping_sent = true
			enqueue_locked(envoy, protocol.To_Rivet_Stopping{})
		}
	}
	sweeping := draining && mono >= envoy.drain_sweep_at
	if draining && !sweeping {
		next_mono_ms = min(next_mono_ms, envoy.drain_sweep_at)
	}

	for _, instance in envoy.instances {
		if instance.phase == .Stopped {
			continue
		}
		if dispatch := instance.dispatch; dispatch != nil && !sync.atomic_load(&dispatch.claimed) {
			if now >= dispatch.deadline_ms {
				dispatch_timed_out_locked(instance, dispatch)
			} else {
				next_ms = min(next_ms, dispatch.deadline_ms)
			}
		}
		if instance.phase == .Running || instance.phase == .Grace {
			kept := 0
			for entry in instance.timers {
				if entry.due_ms <= now {
					push_job(instance, Closure_Job{call = entry.call})
				} else {
					instance.timers[kept] = entry
					kept += 1
					next_ms = min(next_ms, entry.due_ms)
				}
			}
			resize(&instance.timers, kept)
		}
		#partial switch instance.phase {
		case .Running:
			if instance.alarm_at > 0 && !instance.alarm_posted {
				if now >= instance.alarm_at {
					instance.alarm_posted = true
					push_job(instance, Alarm_Job{})
				} else {
					next_ms = min(next_ms, instance.alarm_at)
				}
			}
			if sweeping {
				request_sleep_locked(instance)
				continue
			}
			if !can_sleep_locked(instance) {
				instance.idle_since_ms = 0
				continue
			}
			if instance.idle_since_ms == 0 {
				instance.idle_since_ms = now
			}
			deadline := max(instance.idle_since_ms, sync.atomic_load(&instance.last_active_ms)) + i64(instance.definition.options.sleep_timeout_ms)
			if now >= deadline {
				request_sleep_locked(instance)
			} else {
				next_ms = min(next_ms, deadline)
			}
		case .Grace:
			if instance.finalize_posted {
				continue
			}
			deadline_reached := now >= instance.grace_deadline_ms
			if deadline_reached || can_finalize_locked(instance) {
				instance.finalize_posted = true
				push_job(instance, Finalize_Job{deadline_reached = deadline_reached})
			} else {
				next_ms = min(next_ms, instance.grace_deadline_ms)
			}
		}
	}

	free_retired_locked(envoy)

	if draining && len(envoy.instances) == 0 && len(envoy.retired) == 0 {
		sync.atomic_store(&envoy.finished, true)
	} else if draining && mono > envoy.drain_deadline {
		log.warnf(
			"rivet: the drain reached its deadline: ending with %d actors not stopped (%d running, %d stopping, whose stop the engine has not acknowledged or whose tasks have not ended)",
			len(envoy.instances) + len(envoy.retired),
			len(envoy.instances),
			len(envoy.retired),
		)
		sync.atomic_store(&envoy.finished, true)
	}
	return min(next_mono_ms, mono + (next_ms - now))
}

// Frees the stopped instances nothing is left of: no task, no job, and no event the engine has not acknowledged (their
// stop's, which it needs, unless they were lost). Called with the envoy's mutex held.
@(private)
free_retired_locked :: proc(envoy: ^Envoy) {
	kept := 0
	for instance in envoy.retired {
		if instance.tasks == 0 && len(instance.unacked) == 0 && is_idle(instance) {
			delete_key(&envoy.live, instance.serial)
			free_instance(instance)
		} else {
			envoy.retired[kept] = instance
			kept += 1
		}
	}
	resize(&envoy.retired, kept)
}

@(private)
dispatch_timed_out_locked :: proc(instance: ^Instance, dispatch: ^Dispatch) {
	if !claim(dispatch) {
		return
	}
	sync.atomic_store(&dispatch.aborted, true)
	envoy := instance.envoy
	err: Remote_Error
	if dispatch.hook == "" {
		err = {status = 408, group = "actor", code = "action_timed_out", message = "Action timed out"}
	} else {
		err = {
			status  = 500,
			group   = "actor",
			code    = "callback_timed_out",
			message = fmt.aprintf("callback `%s` timed out after %d ms", dispatch.hook, dispatch.timeout_ms, allocator = context.temp_allocator),
		}
	}
	err.actor = actor_specifier(instance)
	switch reply in dispatch.reply {
	case nil:
	case Http_Reply:
		send_error_response_locked(envoy, reply.key, reply.encoding, masked(err))
	case Conn_Action_Reply:
		action_id := reply.action_id
		send_conn_frame_locked(envoy, reply.key, reply.encoding, encode_error_frame(reply.encoding, masked(err), action_id, context.temp_allocator))
	case Conn_Reject_Reply:
		send_tunnel_locked(envoy, reply.key, protocol.To_Rivet_Web_Socket_Open{can_hibernate = false})
		send_conn_frame_locked(envoy, reply.key, reply.encoding, encode_error_frame(reply.encoding, err, nil, context.temp_allocator))
		send_tunnel_locked(envoy, reply.key, protocol.To_Rivet_Web_Socket_Close{code = 1011, reason = "actor.callback_timed_out"})
		delete_key(&envoy.sockets, reply.key)
	case Lifecycle_Reply:
		log.errorf("rivet: %s %s: %s", instance.ctx.name, instance.ctx.actor_id, err.message)
		stop_locked(instance, .Error, err.message)
	}
}

@(private)
actor_specifier :: proc(instance: ^Instance) -> Actor_Specifier {
	specifier := Actor_Specifier {
		actor_id   = instance.ctx.actor_id,
		generation = u64(instance.ctx.generation),
	}
	specifier.key = instance.ctx.key_text
	return specifier
}

@(private)
queue_event_locked :: proc(instance: ^Instance, event: protocol.Event) {
	envoy := instance.envoy
	index := instance.event_index
	instance.event_index += 1
	wrapper := protocol.Event_Wrapper {
		checkpoint = {actor_id = instance.ctx.actor_id, generation = instance.ctx.generation, index = index},
		inner = event,
	}
	events := []protocol.Event_Wrapper{wrapper}
	frame, err := bare.marshal(protocol.To_Rivet(protocol.To_Rivet_Events(events)), runtime.heap_allocator())
	if err != nil {
		log.errorf("rivet: encode event failed: %v", err)
		return
	}
	append(&instance.unacked, Pending_Event{index = index, frame = frame})
	append(&envoy.outbox, slice_clone(frame, runtime.heap_allocator()))
}

@(private)
send_event :: proc(instance: ^Instance, event: protocol.Event) {
	async.mutex_lock(&instance.envoy.mutex)
	queue_event_locked(instance, event)
	async.mutex_unlock(&instance.envoy.mutex)
	wake(instance.envoy)
}

@(private)
stop_locked :: proc(instance: ^Instance, code: protocol.Stop_Code, message: string) {
	envoy := instance.envoy
	if instance.phase == .Stopped {
		return
	}
	instance.phase = .Stopped
	signal_abort(instance)
	if current, ok := envoy.instances[instance.ctx.actor_id]; ok && current == instance {
		delete_key(&envoy.instances, instance.ctx.actor_id)
		append(&envoy.retired, instance)
	}
	stopped := protocol.Actor_State_Stopped{code = code}
	if message != "" {
		stopped.message = message[:min(len(message), 1024)]
	}
	queue_event_locked(instance, protocol.Event_Actor_State_Update{state = stopped})
	stale := make([dynamic]Tunnel_Key, context.temp_allocator)
	for key, serial in envoy.sockets {
		if serial == instance.serial {
			append(&stale, key)
		}
	}
	for key in stale {
		delete_key(&envoy.sockets, key)
	}
	wake(envoy)
}

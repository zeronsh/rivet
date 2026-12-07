package main

import "core:encoding/uuid"
import "core:fmt"
import "core:log"
import "core:os"
import "core:net"
import "core:strconv"
import "core:strings"
import "core:sync"
import "core:sys/posix"
import "core:thread"
import "core:time"
import "pkg:github.com/zeronsh/odinlibs/async"
import "pkg:github.com/zeronsh/odinlibs/http"
import rivet ".."
import "pkg:github.com/zeronsh/odinlibs/websocket"

Probe :: struct {}

Probe_Input :: struct {
	label: string,
}

Probe_Params :: struct {
	token: string,
}

Vars :: struct {
	wake:       i64,
	started_ms: i64,
}

Row :: struct {
	id:    i64,
	label: string,
	score: f64,
}

Sql_Summary :: struct {
	rows:  i64,
	total: f64,
	last:  string,
}

Stats :: struct {
	wakes:       i64,
	creates:     i64,
	sleeps:      i64,
	fired:       i64,
	cron_fires:  i64,
	connects:    i64,
	disconnects: i64,
	timer_hits:  i64,
	task_hits:   i64,
	vars_wake:   i64,
	label:       string,
	last_kind:   string,
}

Schedule_Probe :: struct {
	listed:    int,
	found:     bool,
	cancelled: bool,
	remaining: int,
}

Cron_Probe :: struct {
	crons:         int,
	minutely_next: i64,
	bad_zone_code: string,
	bad_interval:  string,
}

Cron_Status :: struct {
	history: int,
	result:  string,
	next:    i64,
}

Failure_Detail :: struct {
	reason: string,
}

Ping :: struct {
	n:   i64,
	who: string,
}

Seen :: struct {
	pings:     i64,
	last_ping: i64,
	from_vip:  i64,
	others:    i64,
	secrets:   i64,
	forbidden: i64,
}

probe :: rivet.Actor(Probe, Probe_Input, Probe_Params){name = "probe"}

stats :: rivet.Action(Probe, rivet.None, Stats){name = "stats"}
sql_probe :: rivet.Action(Probe, Row, Sql_Summary){name = "sqlProbe"}
tx_probe :: rivet.Action(Probe, rivet.None, i64){name = "txProbe"}
schedule_fire :: rivet.Action(Probe, i64, string){name = "scheduleFire"}
schedule_probe :: rivet.Action(Probe, rivet.None, Schedule_Probe){name = "scheduleProbe"}
fire :: rivet.Action(Probe, rivet.None, i64){name = "fire"}
cron_probe :: rivet.Action(Probe, rivet.None, Cron_Probe){name = "cronProbe"}
cron_status :: rivet.Action(Probe, rivet.None, Cron_Status){name = "cronStatus"}
cron_tick :: rivet.Action(Probe, rivet.None, i64){name = "cronTick"}
fail :: rivet.Action(Probe, rivet.None, bool){name = "fail"}
crash :: rivet.Action(Probe, rivet.None, bool){name = "crash"}
slow :: rivet.Action(Probe, i64, bool){name = "slow"}
decorated :: rivet.Action(Probe, rivet.None, string){name = "decorated"}
go_to_sleep :: rivet.Action(Probe, rivet.None, bool){name = "goToSleep"}
start_task :: rivet.Action(Probe, i64, bool){name = "startTask"}
start_timer :: rivet.Action(Probe, i64, bool){name = "startTimer"}
whoami :: rivet.Action(Probe, rivet.None, string){name = "whoami"}
self_destroy :: rivet.Action(Probe, rivet.None, bool){name = "selfDestroy"}
ping :: rivet.Action(Probe, i64, i64){name = "ping"}
close_sockets :: rivet.Action(Probe, rivet.None, i64){name = "closeSockets"}

pinged :: rivet.Event(Probe, Ping){name = "pinged"}
secret :: rivet.Event(Probe, Ping){name = "secret"}

Count_Row :: struct {
	value: i64,
}

Label_Row :: struct {
	label: string,
}

register :: proc(registry: ^rivet.Registry) {
	definition := rivet.register(
		registry,
		probe,
		Vars,
		{
			on_migrate = on_migrate,
			on_create = on_create,
			create_vars = create_vars,
			on_wake = on_wake,
			on_sleep = on_sleep,
			on_before_connect = on_before_connect,
			on_connect = on_connect,
			on_disconnect = on_disconnect,
			on_before_action_response = on_before_action_response,
			on_request = on_request,
			on_websocket = on_websocket,
			on_socket_message = on_socket_message,
		},
		{sleep_timeout_ms = 3_000, action_timeout_ms = 2_000, display_name = "Probe", icon = "flask"},
	)
	rivet.implement(definition, stats, on_stats)
	rivet.implement(definition, sql_probe, on_sql_probe)
	rivet.implement(definition, tx_probe, on_tx_probe)
	rivet.implement(definition, schedule_fire, on_schedule_fire)
	rivet.implement(definition, schedule_probe, on_schedule_probe)
	rivet.implement(definition, fire, on_fire)
	rivet.implement(definition, cron_probe, on_cron_probe)
	rivet.implement(definition, cron_status, on_cron_status)
	rivet.implement(definition, cron_tick, on_cron_tick)
	rivet.implement(definition, fail, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (bool, rivet.Error) {
		return false, rivet.user_error_with("probe_failed", "this action always fails", Failure_Detail{reason = "nope"})
	})
	rivet.implement(definition, crash, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (bool, rivet.Error) {
		return false, rivet.Remote_Error{group = "probe", code = "secret", message = "hidden detail"}
	})
	rivet.implement(definition, slow, proc(ctx: ^rivet.Context, vars: ^Vars, ms: i64) -> (bool, rivet.Error) {
		// Ends at the action's timeout, not after `ms`: a handler's waits end with it.
		return async.sleep(time.Duration(ms) * time.Millisecond) == nil, nil
	})
	rivet.implement(definition, decorated, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (string, rivet.Error) {
		return "plain", nil
	})
	rivet.implement(definition, go_to_sleep, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (bool, rivet.Error) {
		rivet.sleep(ctx)
		return true, nil
	})
	rivet.implement(definition, start_task, on_start_task)
	rivet.implement(definition, start_timer, on_start_timer)
	rivet.implement(definition, whoami, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (token: string, err: rivet.Error) {
		if ctx.conn == nil {
			return "none", nil
		}
		params := rivet.conn_params(ctx.conn, Probe_Params) or_return
		return params.token, nil
	})
	rivet.implement(definition, ping, proc(ctx: ^rivet.Context, vars: ^Vars, n: i64) -> (result: i64, err: rivet.Error) {
		who := "none"
		if ctx.conn != nil {
			params := rivet.conn_params(ctx.conn, Probe_Params) or_return
			who = params.token
		}
		rivet.broadcast(ctx, pinged, {n = n, who = who}) or_return
		rivet.broadcast(ctx, secret, {n = n, who = who}) or_return
		return n, nil
	})
	rivet.guard(definition, secret, proc(ctx: ^rivet.Context, vars: ^Vars, conn: ^rivet.Conn) -> bool {
		params, err := rivet.conn_params(conn, Probe_Params)
		return err == nil && params.token == "vip"
	})
	rivet.implement(definition, close_sockets, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (closed: i64, err: rivet.Error) {
		for peer in rivet.conns(ctx, context.temp_allocator) {
			if peer.kind == .Raw {
				rivet.socket_close(peer, 1000, "closed by a scheduled action")
				closed += 1
			}
		}
		return closed, nil
	})
	rivet.implement(definition, self_destroy, proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (bool, rivet.Error) {
		rivet.destroy_actor(ctx)
		return true, nil
	})
}

bump :: proc(ctx: ^rivet.Context, name: string, by: i64 = 1) -> (value: i64, err: rivet.Error) {
	row, _ := rivet.sql_query_one(ctx, Count_Row, "INSERT INTO counters (name, value) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET value = value + excluded.value RETURNING value", name, by) or_return
	return row.value, nil
}

counter :: proc(ctx: ^rivet.Context, name: string) -> i64 {
	row, _, _ := rivet.sql_query_one(ctx, Count_Row, "SELECT value FROM counters WHERE name = ?", name)
	return row.value
}

// An actor keyed "slow-migrate-*" holds onMigrate open until the engine stops it. The engine
// delivers a stop to a starting actor only when it gives up on the start, so the scenario runs
// against an engine with a short actor lost threshold (RIVET_PROBE_SCENARIO=slow-migrate).
slow_migrate_started: bool
slow_migrate_aborted: bool

is_slow_migrate :: proc(ctx: ^rivet.Context) -> bool {
	return len(ctx.key) > 0 && strings.has_prefix(ctx.key[0], "slow-migrate")
}

on_migrate :: proc(ctx: ^rivet.Context, is_new: bool) -> rivet.Error {
	if is_slow_migrate(ctx) {
		sync.atomic_store(&slow_migrate_started, true)
		for _ in 0 ..< 600 {
			if rivet.aborted(ctx) {
				sync.atomic_store(&slow_migrate_aborted, true)
				return nil
			}
			time.sleep(50 * time.Millisecond)
		}
		return nil
	}
	rivet.sql_exec(ctx, "CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS input (id INTEGER PRIMARY KEY CHECK (id = 1), label TEXT NOT NULL); CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, label TEXT NOT NULL, score REAL NOT NULL); CREATE TABLE IF NOT EXISTS tx_rows (id INTEGER PRIMARY KEY); CREATE TABLE IF NOT EXISTS facts (name TEXT PRIMARY KEY, value TEXT NOT NULL)") or_return
	return nil
}

on_create :: proc(ctx: ^rivet.Context, input: Probe_Input) -> rivet.Error {
	_ = rivet.sql_execute(ctx, "INSERT INTO input (id, label) VALUES (1, ?)", input.label) or_return
	_ = bump(ctx, "creates") or_return
	return nil
}

create_vars :: proc(ctx: ^rivet.Context, vars: ^Vars) -> rivet.Error {
	vars.started_ms = time.to_unix_nanoseconds(time.now()) / 1_000_000
	return nil
}

on_wake :: proc(ctx: ^rivet.Context, vars: ^Vars) -> rivet.Error {
	vars.wake = bump(ctx, "wakes") or_return
	return nil
}

on_sleep :: proc(ctx: ^rivet.Context, vars: ^Vars) {
	_, _ = bump(ctx, "sleeps")
}

on_before_connect :: proc(ctx: ^rivet.Context, vars: ^Vars, params: Probe_Params) -> rivet.Error {
	if params.token == "deny" {
		return rivet.forbidden("token denied")
	}
	return nil
}

on_connect :: proc(ctx: ^rivet.Context, vars: ^Vars, conn: ^rivet.Conn) -> rivet.Error {
	_ = bump(ctx, "connects") or_return
	return nil
}

on_disconnect :: proc(ctx: ^rivet.Context, vars: ^Vars, conn: ^rivet.Conn) {
	_, _ = bump(ctx, "disconnects")
}

on_before_action_response :: proc(ctx: ^rivet.Context, vars: ^Vars, action: string, output: []byte) -> ([]byte, rivet.Error) {
	if action != decorated.name {
		return output, nil
	}
	return rivet.encode_value("decorated!")
}

on_stats :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (result: Stats, err: rivet.Error) {
	label, _ := rivet.sql_query_one(ctx, Label_Row, "SELECT label FROM input WHERE id = 1") or_return
	kind, _ := rivet.sql_query_one(ctx, Label_Row, "SELECT value AS label FROM facts WHERE name = 'last_kind'") or_return
	return {
			wakes = counter(ctx, "wakes"),
			creates = counter(ctx, "creates"),
			sleeps = counter(ctx, "sleeps"),
			fired = counter(ctx, "fired"),
			cron_fires = counter(ctx, "cron_fires"),
			connects = counter(ctx, "connects"),
			disconnects = counter(ctx, "disconnects"),
			timer_hits = counter(ctx, "timer_hits"),
			task_hits = counter(ctx, "task_hits"),
			vars_wake = vars.wake,
			label = label.label,
			last_kind = kind.label,
		},
		nil
}

on_sql_probe :: proc(ctx: ^rivet.Context, vars: ^Vars, args: Row) -> (summary: Sql_Summary, err: rivet.Error) {
	_ = rivet.sql_execute(ctx, "INSERT INTO rows (id, label, score) VALUES (?, ?, ?)", args.id, args.label, args.score) or_return
	rows := rivet.sql_query(ctx, Row, "SELECT id, label, score FROM rows ORDER BY id") or_return
	summary.rows = i64(len(rows))
	for row in rows {
		summary.total += row.score
		summary.last = row.label
	}
	return summary, nil
}

on_tx_probe :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (count: i64, err: rivet.Error) {
	failing :: proc(ctx: ^rivet.Context, id: i64) -> rivet.Error {
		_ = rivet.sql_execute(ctx, "INSERT INTO tx_rows (id) VALUES (?)", id) or_return
		return rivet.user_error("rollback", "roll this back")
	}
	succeeding :: proc(ctx: ^rivet.Context, id: i64) -> rivet.Error {
		_ = rivet.sql_execute(ctx, "INSERT INTO tx_rows (id) VALUES (?)", id) or_return
		return nil
	}
	if rivet.sql_transaction(ctx, failing, 1) == nil {
		return 0, rivet.user_error("tx", "failing transaction committed")
	}
	rivet.sql_transaction(ctx, succeeding, 2) or_return
	statements := []rivet.Statement{{sql = "INSERT INTO tx_rows (id) VALUES (3)"}, {sql = "INSERT INTO tx_rows (id) VALUES (4)"}}
	_ = rivet.sql_batch(ctx, statements) or_return
	row, _ := rivet.sql_query_one(ctx, Count_Row, "SELECT COUNT(*) AS value FROM tx_rows") or_return
	return row.value, nil
}

on_schedule_fire :: proc(ctx: ^rivet.Context, vars: ^Vars, delay_ms: i64) -> (string, rivet.Error) {
	return rivet.schedule_after(ctx, fire, time.Duration(delay_ms) * time.Millisecond, rivet.None{})
}

on_schedule_probe :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (result: Schedule_Probe, err: rivet.Error) {
	id := rivet.schedule_after(ctx, fire, time.Hour, rivet.None{}) or_return
	listed := rivet.schedule_list(ctx) or_return
	result.listed = len(listed)
	info, found := rivet.schedule_get(ctx, id) or_return
	result.found = found && info.action == fire.name
	result.cancelled = rivet.schedule_cancel(ctx, id) or_return
	remaining := rivet.schedule_list(ctx) or_return
	result.remaining = len(remaining)
	return result, nil
}

on_fire :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (fired: i64, err: rivet.Error) {
	if fire_info, scheduled := ctx.scheduled.?; scheduled {
		_ = rivet.sql_execute(ctx, "INSERT INTO facts (name, value) VALUES ('last_kind', ?) ON CONFLICT (name) DO UPDATE SET value = excluded.value", fmt.tprint(fire_info.kind)) or_return
	}
	return bump(ctx, "fired")
}

on_cron_tick :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (i64, rivet.Error) {
	return bump(ctx, "cron_fires")
}

on_cron_probe :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (result: Cron_Probe, err: rivet.Error) {
	rivet.cron_every(ctx, "tick", 5 * time.Second, cron_tick, rivet.None{}) or_return
	rivet.cron_set(ctx, "minutely", "* * * * *", cron_tick, rivet.None{}, timezone = "America/New_York") or_return
	if zone_err := rivet.cron_set(ctx, "bad", "* * * * *", cron_tick, rivet.None{}, timezone = "Mars/Olympus"); zone_err != nil {
		result.bad_zone_code = zone_err.(rivet.Remote_Error).code
	}
	if interval_err := rivet.cron_every(ctx, "fast", time.Second, cron_tick, rivet.None{}); interval_err != nil {
		result.bad_interval = interval_err.(rivet.Remote_Error).code
	}
	crons := rivet.cron_list(ctx) or_return
	result.crons = len(crons)
	minutely, _ := rivet.cron_get(ctx, "minutely") or_return
	result.minutely_next = minutely.next_run_at
	return result, nil
}

on_cron_status :: proc(ctx: ^rivet.Context, vars: ^Vars, args: rivet.None) -> (result: Cron_Status, err: rivet.Error) {
	history := rivet.cron_history(ctx, "tick") or_return
	result.history = len(history)
	if len(history) > 0 {
		result.result = fmt.tprint(history[0].result)
	}
	info, _ := rivet.cron_get(ctx, "tick") or_return
	result.next = info.next_run_at
	return result, nil
}

on_start_task :: proc(ctx: ^rivet.Context, vars: ^Vars, delay_ms: i64) -> (bool, rivet.Error) {
	work :: proc(task: ^rivet.Task, delay_ms: i64) {
		if !rivet.task_wait(task, time.Duration(delay_ms) * time.Millisecond) {
			return
		}
		rivet.post(task.ref, proc(ctx: ^rivet.Context, vars: ^Vars, amount: i64) {
			_, _ = bump(ctx, "task_hits", amount)
		}, i64(1))
	}
	return rivet.spawn(ctx, work, delay_ms), nil
}

on_start_timer :: proc(ctx: ^rivet.Context, vars: ^Vars, delay_ms: i64) -> (bool, rivet.Error) {
	rivet.after(ctx, time.Duration(delay_ms) * time.Millisecond, proc(ctx: ^rivet.Context, vars: ^Vars, amount: i64) {
		_, _ = bump(ctx, "timer_hits", amount)
	}, i64(1))
	return true, nil
}

on_request :: proc(ctx: ^rivet.Context, vars: ^Vars, request: ^http.Request, response: ^http.Response) {
	if request.path == "/stream" {
		headers := make(map[string]string, context.temp_allocator)
		headers["content-type"] = "text/plain"
		stream, ok := rivet.respond_stream(ctx, 200, headers)
		if !ok {
			return
		}
		for index in 0 ..< 3 {
			rivet.stream_write_string(stream, fmt.tprintf("chunk-%d;", index))
		}
		big := make([]byte, 1536 * 1024, context.temp_allocator)
		for &value in big {
			value = 'x'
		}
		rivet.stream_write(stream, big)
		rivet.stream_end(stream)
		return
	}
	http.respond_text(response, 200, fmt.tprintf("%s %s %s", request.method, request.path, string(request.body)))
}

on_websocket :: proc(ctx: ^rivet.Context, vars: ^Vars, conn: ^rivet.Conn) -> rivet.Error {
	rivet.socket_send_text(conn, fmt.tprintf("welcome %s", conn.request.path))
	// The actor closes these itself, after a moment: from a timer, or from a scheduled action. The timer keeps a copy of
	// the connection's id (a UUID, by value), not the ^Conn, nor conn.id's bytes, both freed if the client closes first.
	if strings.has_suffix(conn.request.path, "/close-by-timer") {
		id, _ := uuid.read(conn.id)
		rivet.after(ctx, 300 * time.Millisecond, proc(ctx: ^rivet.Context, vars: ^Vars, id: uuid.Identifier) {
			if conn := rivet.conn_by_id(ctx, uuid.to_string_allocated(id, context.temp_allocator)); conn != nil {
				rivet.socket_close(conn, 1000, "closed by a timer")
			}
		}, id)
	} else if strings.has_suffix(conn.request.path, "/close-by-schedule") {
		_ = rivet.schedule_after(ctx, close_sockets, 300 * time.Millisecond, rivet.None{}) or_return
	}
	return nil
}

on_socket_message :: proc(ctx: ^rivet.Context, vars: ^Vars, conn: ^rivet.Conn, data: []byte, binary: bool) {
	for peer in rivet.conns(ctx, context.temp_allocator) {
		if peer.kind == .Raw {
			rivet.socket_send_text(peer, strings.to_upper(string(data), context.temp_allocator))
		}
	}
}

failures := 0

check :: proc(name: string, ok: bool, detail: any = nil) {
	if ok {
		fmt.printfln("PASS %s", name)
	} else {
		fmt.printfln("FAIL %s %v", name, detail)
		failures += 1
	}
}

remote_code :: proc(err: rivet.Error) -> string {
	remote, is_remote := err.(rivet.Remote_Error)
	if !is_remote {
		return rivet.error_string(err)
	}
	return fmt.tprintf("%d %s.%s %s", remote.status, remote.group, remote.code, remote.message)
}

wait_for :: proc(condition: proc(seen: ^Seen) -> bool, seen: ^Seen, timeout_ms: int = 5_000) -> bool {
	deadline := time.tick_now()
	for time.duration_milliseconds(time.tick_since(deadline)) < f64(timeout_ms) {
		if condition(seen) {
			return true
		}
		time.sleep(20 * time.Millisecond)
	}
	return condition(seen)
}

conn_checks :: proc(handle: rivet.Handle(Probe, Probe_Input, Probe_Params)) {
	seen: Seen
	vip_handle, _ := rivet.with_params(handle, Probe_Params{token = "vip"})
	vip, vip_err := rivet.connect(vip_handle, {}, context.allocator)
	check("actor conn connects", vip_err == nil, vip_err)
	if vip_err != nil {
		return
	}
	defer rivet.dispose(vip)
	rivet.on(vip, pinged, proc(payload: Ping, seen: ^Seen) {
		if payload.who == "vip" {
			sync.atomic_add(&seen.from_vip, 1)
		}
		sync.atomic_store(&seen.last_ping, payload.n)
		sync.atomic_add(&seen.pings, 1)
	}, &seen)
	rivet.on(vip, secret, proc(payload: Ping, seen: ^Seen) {
		sync.atomic_add(&seen.secrets, 1)
	}, &seen)

	plain_handle, _ := rivet.with_params(handle, Probe_Params{token = "abc"})
	plain, plain_err := rivet.connect(plain_handle, {}, context.allocator)
	check("second actor conn connects", plain_err == nil, plain_err)
	if plain_err != nil {
		return
	}
	defer rivet.dispose(plain)
	rivet.on(plain, pinged, proc(payload: Ping, seen: ^Seen) {
		sync.atomic_add(&seen.others, 1)
	}, &seen)

	for _ in 0 ..< 250 {
		if rivet.conn_status(vip) == .Connected && rivet.conn_status(plain) == .Connected {
			break
		}
		time.sleep(20 * time.Millisecond)
	}
	check("actor conns reach connected", rivet.conn_status(vip) == .Connected && rivet.conn_status(plain) == .Connected, fmt.tprint(rivet.conn_status(vip), rivet.conn_status(plain)))

	echoed, call_err := rivet.conn_call(vip, ping, 41)
	check("action over actor conn", call_err == nil && echoed == 41, fmt.tprint(call_err, echoed))
	got := wait_for(proc(seen: ^Seen) -> bool {
		return sync.atomic_load(&seen.pings) >= 1 && sync.atomic_load(&seen.others) >= 1
	}, &seen)
	check("broadcast reaches every subscribed conn", got && sync.atomic_load(&seen.last_ping) == 41 && sync.atomic_load(&seen.from_vip) == 1, seen)
	secrets := wait_for(proc(seen: ^Seen) -> bool { return sync.atomic_load(&seen.secrets) >= 1 }, &seen)
	check("guarded event reaches the allowed conn", secrets && sync.atomic_load(&seen.secrets) == 1, seen.secrets)

	who, who_err := rivet.conn_call(plain, whoami, {})
	check("conn params on the actor conn", who_err == nil && who == "abc", fmt.tprint(who_err, who))
	_, fail_err := rivet.conn_call(vip, fail, {})
	remote, is_remote := fail_err.(rivet.Remote_Error)
	check("user error over actor conn", is_remote && remote.group == "user" && remote.code == "probe_failed", fail_err)

	refused_handle, _ := rivet.with_params(handle, Probe_Params{token = "nobody"})
	refused, refused_err := rivet.connect(refused_handle, {
		on_error = proc(err: rivet.Remote_Error, data: rawptr) {
			if err.code == "forbidden" {
				sync.atomic_add(&(^Seen)(data).forbidden, 1)
			}
		},
		data = &seen,
	}, context.allocator)
	if refused_err == nil {
		rivet.on(refused, secret, proc(payload: Ping, seen: ^Seen) {}, &seen)
		denied := wait_for(proc(seen: ^Seen) -> bool { return sync.atomic_load(&seen.forbidden) >= 1 }, &seen)
		check("guard refusal reaches on_error", denied, seen.forbidden)
		rivet.dispose(refused)
	}
}

INSPECTOR_TOKEN :: "probe-inspector-token"

served: bool // serve has returned
serve_err: rivet.Error

inspector_checks :: proc(client: rivet.Client, actor_id: string) {
	url := fmt.tprintf("%s/gateway/%s/inspector/summary?rvt-namespace=%s", client.endpoint, actor_id, client.namespace)
	gateway := fmt.tprintf("x-rivet-token: %s", client.token)
	denied, denied_err := http.fetch({method = "GET", url = url, headers = {gateway}, timeout_ms = 10_000})
	check("inspector refuses without a token", denied_err == nil && denied.status == 401, denied.status)
	bearer := fmt.tprintf("authorization: Bearer %s", INSPECTOR_TOKEN)
	summary, summary_err := http.fetch({method = "GET", url = url, headers = {gateway, bearer}, timeout_ms = 10_000})
	body := string(summary.body)
	check("inspector summary over the gateway", summary_err == nil && summary.status == 200 && strings.contains(body, `"rpcs"`) && strings.contains(body, `"ping"`), body)
}

// A host's own SIGTERM handler (RIVET_PROBE_SIGNALS=own), which says whether it was given the signal's siginfo.
own_sigterm :: proc "c" (signal: posix.Signal, info: ^posix.siginfo_t, _: rawptr) {
	text := "own SIGTERM handler: with its siginfo\n" if info != nil && info.si_signo == .SIGTERM else "own SIGTERM handler: without its siginfo\n"
	posix.write(1, raw_data(text), len(text))
}

main :: proc() {
	context.logger = log.create_console_logger(.Info, {.Level, .Time})
	os.set_env("_RIVET_TEST_INSPECTOR_TOKEN", INSPECTOR_TOKEN)
	config, configured := rivet.config_from_env()
	client, _ := rivet.client_from_env()
	if !configured {
		fmt.eprintln("RIVET_ENDPOINT is not set")
		os.exit(2)
	}

	registry: rivet.Registry
	register(&registry)
	switch os.get_env("RIVET_PROBE_ROLE", context.temp_allocator) {
	case "host":
		// One of crash_takeover_scenario's processes: it hosts the probe's actors, and nothing else, until killed.
		own := os.get_env("RIVET_PROBE_SIGNALS", context.temp_allocator) == "own"
		if own {
			// SIGTERM has a handler of the process's own, which takes its siginfo, and SIGINT is ignored: serve leaves
			// the one ignored, and puts the other back as it was.
			action := posix.sigaction_t{sa_sigaction = own_sigterm, sa_flags = {.SIGINFO, .RESTART}}
			posix.sigemptyset(&action.sa_mask)
			posix.sigaction(.SIGTERM, &action, nil)
			posix.signal(.SIGINT, auto_cast posix.SIG_IGN)
		}
		if err := rivet.serve(&registry, config); err != nil {
			fmt.eprintln("serve:", rivet.error_string(err))
			os.exit(1)
		}
		if os.get_env("RIVET_PROBE_AFTER_SERVE", context.temp_allocator) == "terminate" {
			// SIGTERM once serve has returned: it does what it did before serve, its default (the process ends), or the
			// process's own handler.
			fmt.println("serve returned")
			if own {
				action: posix.sigaction_t
				posix.sigaction(.SIGTERM, nil, &action)
				if action.sa_sigaction == own_sigterm && .SIGINFO in action.sa_flags {
					fmt.println("SIGTERM's action after serve: its own, with SA_SIGINFO")
				}
			}
			posix.raise(.SIGTERM)
			fmt.println("still running after SIGTERM")
			if own {
				posix.raise(.SIGINT)
				fmt.println("still running after SIGINT")
			}
		}
		return
	}
	if os.get_env("RIVET_PROBE_SCENARIO", context.temp_allocator) == "crash-takeover" {
		crash_takeover_scenario(client)
	}
	envoy_thread := thread.create_and_start_with_poly_data2(&registry, &config, proc(registry: ^rivet.Registry, config: ^rivet.Config) {
		context.logger = log.create_console_logger(.Info, {.Level, .Time})
		serve_err = rivet.serve(registry, config^)
		sync.atomic_store(&served, true)
	})
	_ = envoy_thread
	time.sleep(2 * time.Second)

	if os.get_env("RIVET_PROBE_SCENARIO", context.temp_allocator) == "slow-migrate" {
		slow_migrate_scenario(client)
	}

	key := fmt.tprintf("probe-%d", time.to_unix_nanoseconds(time.now()))
	handle, input_err := rivet.with_input(rivet.get_or_create(client, probe, key), Probe_Input{label = "hello"})
	check("typed input encodes", input_err == nil, input_err)

	first, first_err := rivet.call(handle, stats, {})
	check("onCreate ran once with typed input", first_err == nil && first.creates == 1 && first.label == "hello", first)
	check("onWake ran on the first start and vars were built", first.wakes == 1 && first.vars_wake == 1, first)
	check("each HTTP action is a transient connection", first.connects == 1, first)

	summary, sql_err := rivet.call(handle, sql_probe, {id = 1, label = "one", score = 1.5})
	check("sql insert and typed query", sql_err == nil && summary.rows == 1 && summary.total == 1.5 && summary.last == "one", sql_err)
	summary, sql_err = rivet.call(handle, sql_probe, {id = 2, label = "two", score = 2.25})
	check("sql rows persist across actions", sql_err == nil && summary.rows == 2 && summary.total == 3.75, summary)

	tx_count, tx_err := rivet.call(handle, tx_probe, {})
	check("transaction rollback, commit and batch", tx_err == nil && tx_count == 3, remote_code(tx_err) if tx_err != nil else fmt.tprint(tx_count))

	_, fail_err := rivet.call(handle, fail, {})
	detail: Failure_Detail
	has_detail := rivet.error_metadata(fail_err, &detail)
	check("user errors carry code and metadata", remote_code(fail_err) == "400 user.probe_failed this action always fails" && has_detail && detail.reason == "nope", remote_code(fail_err))

	_, crash_err := rivet.call(handle, crash, {})
	check("non-public errors are masked", remote_code(crash_err) == "500 probe.secret An internal error occurred", remote_code(crash_err))

	_, slow_err := rivet.call(handle, slow, 30_000)
	check("action timeout replies 408", remote_code(slow_err) == "408 actor.action_timed_out Action timed out", remote_code(slow_err))
	// Actions run one at a time: had the handler slept on, the next call would wait for it.
	after_start := time.now()
	_, next_err := rivet.call(handle, ping, 1)
	after_took := time.since(after_start)
	check("action timeout ends the handler's wait", next_err == nil && after_took < 5 * time.Second, after_took)

	decorated_value, decorated_err := rivet.call(handle, decorated, {})
	check("onBeforeActionResponse rewrites output", decorated_err == nil && decorated_value == "decorated!", decorated_value)

	_, missing_err := rivet.call(handle, rivet.Action(Probe, rivet.None, bool){name = "nope"}, {})
	check("unknown action is action_not_found", strings.has_prefix(remote_code(missing_err), "404 actor.action_not_found"), remote_code(missing_err))

	with_token, _ := rivet.with_params(handle, Probe_Params{token = "abc"})
	who, who_err := rivet.call(with_token, whoami, {})
	check("connection params reach the action", who_err == nil && who == "abc", who)
	denied, _ := rivet.with_params(handle, Probe_Params{token = "deny"})
	_, denied_err := rivet.call(denied, whoami, {})
	check("onBeforeConnect can refuse", strings.has_prefix(remote_code(denied_err), "403 auth.forbidden"), remote_code(denied_err))

	scheduled, schedule_probe_err := rivet.call(handle, schedule_probe, {})
	check("schedule list/get/cancel", schedule_probe_err == nil && scheduled.listed >= 1 && scheduled.found && scheduled.cancelled && scheduled.remaining == scheduled.listed - 1, scheduled)

	_, schedule_err := rivet.call(handle, schedule_fire, 500)
	check("schedule accepted", schedule_err == nil, schedule_err)
	_, _ = rivet.call(handle, start_timer, 700)
	_, _ = rivet.call(handle, start_task, 900)
	time.sleep(1500 * time.Millisecond)
	running, _ := rivet.call(handle, stats, {})
	check("scheduled action fired while running", running.fired == 1 && running.last_kind == "At", running)
	check("in-memory timer fired", running.timer_hits == 1, running.timer_hits)
	check("keep-awake task posted back", running.task_hits == 1, running.task_hits)

	crons, cron_err := rivet.call(handle, cron_probe, {})
	check("cron set/every/list/get", cron_err == nil && crons.crons == 2 && crons.minutely_next > 0 && crons.minutely_next % 60_000 == 0, crons)
	check("cron validation errors", crons.bad_zone_code == "invalid_timezone" && crons.bad_interval == "invalid_interval", crons)

	response, fetch_err := rivet.fetch(handle, "POST", "/echo?x=1", {"content-type: text/plain"}, transmute([]byte)string("hello"))
	check("raw request handler", fetch_err == nil && response.status == 200 && string(response.body) == "POST /echo hello", string(response.body))
	check("actor headers on responses", response.headers["x-rivet-actor"] != "", response.headers)
	inspector_checks(client, response.headers["x-rivet-actor"])

	streamed, stream_err := rivet.fetch(handle, "GET", "/stream")
	check("streamed response with flow control", stream_err == nil && streamed.status == 200 && strings.has_prefix(string(streamed.body), "chunk-0;chunk-1;chunk-2;") && len(streamed.body) == 24 + 1536 * 1024, len(streamed.body))

	socket_a, dial_err := rivet.connect_websocket(handle, "/chat")
	check("raw websocket opens", dial_err == nil, dial_err)
	if dial_err == nil {
		socket_b, second_err := rivet.connect_websocket(handle, "/chat")
		welcome, read_err := websocket.read(socket_a, 5_000)
		check("raw websocket welcome", read_err == nil && string(welcome.data) == "welcome /websocket/chat", string(welcome.data))
		if second_err == nil {
			_, _ = websocket.read(socket_b, 5_000)
			websocket.write(socket_a, .Text, transmute([]byte)string("ping"))
			echo, echo_err := websocket.read(socket_a, 5_000)
			check("raw websocket echo", echo_err == nil && string(echo.data) == "PING", string(echo.data))
			fanout, fanout_err := websocket.read(socket_b, 5_000)
			check("raw websocket fan-out through conns", fanout_err == nil && string(fanout.data) == "PING", string(fanout.data))
			websocket.close(socket_b)
		}
		websocket.close(socket_a)
	}

	conn_checks(handle)

	// An actor that closed its last raw WebSocket itself is idle again, and sleeps.
	closers := [2]string{"close-by-timer", "close-by-schedule"}
	closer_handles: [2]rivet.Handle(Probe, Probe_Input, Probe_Params)
	for path, index in closers {
		closer_handles[index] = rivet.get_or_create(client, probe, fmt.tprintf("%s-%s", key, path))
		socket, open_err := rivet.connect_websocket(closer_handles[index], fmt.tprintf("/%s", path))
		if open_err != nil {
			check(fmt.tprintf("raw websocket opens (%s)", path), false, open_err)
			continue
		}
		_, _ = websocket.read(socket, 5_000)
		// Its close frame: the gateway sends it and ends the connection at once, which odinlibs reads the frame before
		// (since v0.2.4; before, a frame that arrived with the end was lost).
		end, end_err := websocket.read(socket, 5_000)
		code, reason := websocket.close_code(end)
		closed := end_err == nil && end.opcode == .Close && code == 1000
		check(fmt.tprintf("the actor closed its raw websocket (%s)", path), closed, fmt.tprint(end_err, end.opcode, code, reason))
		websocket.close(socket)
	}
	time.sleep(3 * time.Second + 3 * time.Second) // the probe's sleep_timeout_ms, and as long again
	for path, index in closers {
		closed_stats, _ := rivet.call(closer_handles[index], stats, {})
		check(fmt.tprintf("an actor that closed its last raw websocket itself sleeps (%s)", path), closed_stats.sleeps >= 1, closed_stats)
	}

	cron_state: Cron_Status
	for _ in 0 ..< 40 {
		cron_state, _ = rivet.call(handle, cron_status, {})
		if cron_state.history >= 1 {
			break
		}
		time.sleep(250 * time.Millisecond)
	}
	check("interval cron fired with ok history", cron_state.history >= 1 && cron_state.result == "Ok", cron_state)

	_, _ = rivet.call(handle, go_to_sleep, {})
	time.sleep(3 * time.Second)
	woken, _ := rivet.call(handle, stats, {})
	check("c.sleep() stopped the actor and the next call woke it", woken.sleeps >= 1 && woken.wakes >= 2 && woken.vars_wake == woken.wakes, woken)
	check("onCreate did not rerun on wake", woken.creates == 1, woken.creates)

	_, _ = rivet.call(handle, schedule_fire, 6_000)
	time.sleep(12 * time.Second)
	after, after_err := rivet.call(handle, stats, {})
	check("alarm woke a sleeping actor and fired", after_err == nil && after.fired >= 2 && after.sleeps >= 2, after)

	_, _ = rivet.call(handle, self_destroy, {})
	time.sleep(2 * time.Second)
	_, gone_err := rivet.call(rivet.get(client, probe, key), stats, {})
	check("destroyed actor is gone", gone_err != nil, remote_code(gone_err))

	drain_start := time.now()
	posix.kill(posix.getpid(), .SIGTERM)
	for _ in 0 ..< 600 {
		if sync.atomic_load(&served) {
			break
		}
		time.sleep(100 * time.Millisecond)
	}
	check("SIGTERM drains the envoy and serve returns", sync.atomic_load(&served) && serve_err == nil, time.since(drain_start))

	fmt.printfln("%d failures", failures)
	os.exit(1 if failures > 0 else 0)
}

slow_migrate_scenario :: proc(client: rivet.Client) {
	slow := rivet.get_or_create(client, probe, fmt.tprintf("slow-migrate-%d", time.to_unix_nanoseconds(time.now())))
	starter := thread.create_and_start_with_poly_data(&slow, proc(slow: ^rivet.Handle(Probe, Probe_Input, Probe_Params)) {
		_, _ = rivet.call(slow^, stats, {})
	})
	_ = starter
	for _ in 0 ..< 300 {
		if sync.atomic_load(&slow_migrate_aborted) {
			break
		}
		time.sleep(100 * time.Millisecond)
	}
	check("onMigrate started", sync.atomic_load(&slow_migrate_started), slow_migrate_started)
	check("the engine's stop during onMigrate reached the hook as aborted(ctx)", sync.atomic_load(&slow_migrate_aborted), slow_migrate_aborted)
	fmt.printfln("%d failures", failures)
	os.exit(1 if failures > 0 else 0)
}

// A process hosting the probe's actors with an envoy state file is killed (SIGKILL), and another started with the same
// file: the actor it hosted answers from the new one at once, rather than once the engine holds the old one lost
// (`pegboard.node_lost_threshold`, 40 s unless set). This process hosts nothing itself, so that the engine has no other
// envoy to give the actor to.
crash_takeover_scenario :: proc(client: rivet.Client) {
	client := client
	client.timeout_ms = 2_000
	temp := os.get_env("TMPDIR", context.temp_allocator)
	state := fmt.tprintf("%s/rivet-probe-envoy-%d", temp if temp != "" else "/tmp", posix.getpid())
	environment, _ := os.environ(context.temp_allocator)
	env := make([dynamic]string, context.temp_allocator)
	append(&env, ..environment)
	append(&env, "RIVET_PROBE_ROLE=host", fmt.tprintf("RIVET_ENVOY_STATE=%s", state))
	// Each host's output goes to a file of its own, which the probe reads what it did from.
	host :: proc(env: []string, output: string) -> (os.Process, bool) {
		file, create_err := os.create(output)
		if create_err != nil {
			return {}, false
		}
		defer os.close(file)
		process, err := os.process_start({command = {os.args[0]}, env = env, stdout = file, stderr = file})
		return process, err == nil
	}
	// Waits for a host to say something, for as long as `within`.
	said :: proc(output: string, what: string, within: time.Duration) -> (took: time.Duration, ok: bool) {
		start := time.tick_now()
		for {
			text, _ := os.read_entire_file(output, context.temp_allocator)
			if strings.contains(string(text), what) {
				return time.tick_since(start), true
			}
			if time.tick_since(start) >= within {
				return time.tick_since(start), false
			}
			time.sleep(20 * time.Millisecond)
		}
	}
	outputs: [9]string
	for &output, index in outputs {
		output = fmt.tprintf("%s.host%d", state, index + 1)
	}
	clean_up :: proc(state: string, outputs: []string) {
		_ = os.remove(state)
		_ = os.remove(fmt.tprintf("%s.lock", state))
		for output in outputs {
			_ = os.remove(output)
		}
	}
	answered :: proc(handle: rivet.Handle(Probe, Probe_Input, Probe_Params), within: time.Duration) -> (result: Stats, took: time.Duration, ok: bool) {
		start := time.tick_now()
		for time.tick_since(start) < within {
			result, err := rivet.call(handle, stats, {})
			if err == nil {
				return result, time.tick_since(start), true
			}
			time.sleep(100 * time.Millisecond)
		}
		return {}, time.tick_since(start), false
	}

	first, first_started := host(env[:], outputs[0])
	check("a host process starts", first_started)
	if !first_started {
		clean_up(state, outputs[:])
		fmt.printfln("%d failures", failures)
		os.exit(1)
	}
	handle, _ := rivet.with_input(rivet.get_or_create(client, probe, fmt.tprintf("crash-takeover-%d", time.to_unix_nanoseconds(time.now()))), Probe_Input{label = "kept"})
	before, _, reached := answered(handle, 30 * time.Second)
	check("the actor answers from the first host", reached && before.creates == 1 && before.wakes == 1, before)
	summary, sql_err := rivet.call(handle, sql_probe, {id = 1, label = "before the kill", score = 2.5})
	check("the first host writes to the actor's SQLite", sql_err == nil && summary.rows == 1, sql_err)
	time.sleep(1500 * time.Millisecond) // the state file is written as the envoy's connection turns, at least once a second

	_ = os.process_kill(first) // SIGKILL
	_, _ = os.process_wait(first)
	second, second_started := host(env[:], outputs[1])
	check("a second host process starts with the same state file", second_started)
	// The next process reports the generation the killed one hosted stopped, and the engine acknowledges the report.
	// The engine acknowledges every report it reads, applied or not, so that says only that the report arrived. The
	// takeover itself is the actor answering from the next process at once after: a report lost, or one that arrived
	// and was not applied, leaves the actor to the engine's own timeouts (6 s and more), and fails there.
	acked_in, acked := said(outputs[1], "rivet: the engine acknowledged the report that actor", 5 * time.Second)
	fmt.printfln("     the engine acknowledged the next process's report of the killed one's actor %v after it started", acked_in)
	check("the next process reports the killed host's actor stopped, and the engine acknowledges the report (it arrived), within 5 s", acked, acked_in)
	after, took, back := answered(handle, 1 * time.Second if acked else 60 * time.Second)
	fmt.printfln("     the actor answered from the next process %v after that", took)
	check("the takeover: the engine applied the report, and the killed host's actor answers from the next process within 1 s of its acknowledgement", back && acked && took < time.Second, took)
	check("it was started again there, and kept what it had", after.creates == 1 && after.wakes == 2 && after.label == "kept", after)
	again, again_err := rivet.call(handle, sql_probe, {id = 2, label = "after the kill", score = 1})
	check("its SQLite has what the first host wrote", again_err == nil && again.rows == 2 && again.total == 3.5, again)

	// Two processes under one key would each be taken for the other: a third, given the file the second holds, refuses.
	third, third_started := host(env[:], outputs[2])
	if third_started {
		third_state, wait_err := os.process_wait(third, 10 * time.Second)
		check("a process given a state file another holds refuses to start", wait_err == nil && third_state.exited && third_state.exit_code != 0, third_state)
		if wait_err != nil {
			_ = os.process_kill(third)
			_, _ = os.process_wait(third)
		}
	}

	// Each actor is destroyed once its checks are done. Left, the engine would move it, as its host stops or is lost, to
	// the next host in the pool, one this probe is about to cut or silence, and a start sent there as that happens is
	// never acknowledged: the engine counts it a wake failure (start_timeout), which scripts/wake-failures.sh reports.
	destroy_err := rivet.destroy(handle)
	check("the actor is destroyed", destroy_err == nil, destroy_err)
	_ = os.process_terminate(second)
	_, _ = os.process_wait(second)

	drain_without_engine_check(client, environment, outputs[3], host, said, answered)
	silent_connection_check(client, environment, outputs[4], host, said, answered)
	signals_check(client, environment, outputs[5], outputs[6], outputs[7], outputs[8], host, said, answered)

	if failures > 0 {
		for output, index in outputs {
			text, _ := os.read_entire_file(output, context.temp_allocator)
			fmt.printfln("----- host %d's output\n%s", index + 1, string(text))
		}
	}
	clean_up(state, outputs[:])
	fmt.printfln("%d failures", failures)
	os.exit(1 if failures > 0 else 0)
}

// SIGTERM and SIGINT while serve runs, and after. A second signal while a process drains ends it at once, for whoever
// will not wait for the drain (it hosts an actor through a forwarder the probe cuts, so that its drain would wait for
// the engine for 30 s); in one with a SIGTERM handler of its own, the handler runs. Once serve has returned, a signal does what it did before serve: a process that sends itself
// SIGTERM then ends by it; one with a SIGTERM handler of its own (taking siginfo) has it run, and one that ignores SIGINT
// ignores it, while serve runs too.
signals_check :: proc(
	client: rivet.Client,
	environment: []string,
	output_drain, output_after, output_own, output_drain_own: string,
	host: proc(env: []string, output: string) -> (os.Process, bool),
	said: proc(output: string, what: string, within: time.Duration) -> (time.Duration, bool),
	answered: proc(handle: rivet.Handle(Probe, Probe_Input, Probe_Params), within: time.Duration) -> (Stats, time.Duration, bool),
) {
	upstream := client.endpoint
	upstream = strings.trim_prefix(upstream, "http://")
	upstream = strings.trim_suffix(upstream, "/")
	base := make([dynamic]string, context.temp_allocator)
	for value in environment {
		if !strings.has_prefix(value, "RIVET_ENDPOINT=") && !strings.has_prefix(value, "RIVET_ENVOY_STATE=") {
			append(&base, value)
		}
	}
	for own in ([]bool{false, true}) {
		forwarder, forwarding := forwarder_start(upstream)
		check("a forwarder to the engine starts", forwarding, upstream)
		if !forwarding {
			return
		}
		defer forwarder_destroy(forwarder)
		env := make([dynamic]string, context.temp_allocator)
		append(&env, ..base[:])
		append(&env, "RIVET_PROBE_ROLE=host", fmt.tprintf("RIVET_ENDPOINT=http://127.0.0.1:%d", forwarder.port))
		if own {
			append(&env, "RIVET_PROBE_SIGNALS=own")
		}
		output := output_drain_own if own else output_drain
		draining_host, started := host(env[:], output)
		check("a host process connected through the forwarder starts", started)
		if !started {
			continue
		}
		handle := rivet.get_or_create(client, probe, fmt.tprintf("second-signal-%d", time.to_unix_nanoseconds(time.now())))
		_, _, reached := answered(handle, 30 * time.Second)
		check("an actor answers from the host behind the forwarder", reached)
		forwarder_cut(forwarder, hold = true)
		_ = os.process_terminate(draining_host) // SIGTERM
		first := time.tick_now()
		if !own {
			// Twice, 20 ms apart, as a wrapper that passes Ctrl-C on to its child has it come (the second after the first
			// was handled: one still pending would merge with it): taken for one.
			time.sleep(20 * time.Millisecond)
			_ = os.process_terminate(draining_host)
		}
		_, waiting := said(output, "waiting up to ", 10 * time.Second)
		// Until later than 250 ms after the first signal (SAME_SIGNAL_MS, in signals.odin), for the second: the host
		// goes on draining.
		early, early_err := os.process_wait(draining_host, max(300 * time.Millisecond - time.tick_since(first), 10 * time.Millisecond))
		running := early_err != nil && !early.exited // the wait timed out
		if !own {
			check("told to stop twice, 20 ms apart, with the engine out of reach, the host takes it for once, and drains, waiting for it", waiting && running, fmt.tprint(early, early_err))
		} else {
			check("told to stop with the engine out of reach, the host drains, waiting for it", waiting && running, fmt.tprint(early, early_err))
		}
		_ = os.process_terminate(draining_host) // and again
		again := time.tick_now()
		if !own {
			ended, wait_err := os.process_wait(draining_host, 5 * time.Second)
			took := time.tick_since(again)
			check("a second SIGTERM ends it at once (within 1 s), by the signal", wait_err == nil && ended.exited && ended.signal == int(posix.Signal.SIGTERM) && took < time.Second, fmt.tprint(ended, took))
			if wait_err != nil {
				_ = os.process_kill(draining_host)
				_, _ = os.process_wait(draining_host)
			}
		} else {
			_, handled := said(output, "own SIGTERM handler: with its siginfo", time.Second)
			ended, wait_err := os.process_wait(draining_host, 500 * time.Millisecond)
			check("in a host with a SIGTERM handler of its own, a second SIGTERM runs it (within 1 s), with its siginfo, and the host goes on draining", handled && wait_err != nil, ended)
			if wait_err != nil {
				_ = os.process_kill(draining_host)
				_, _ = os.process_wait(draining_host)
			}
		}
		destroy_err := rivet.destroy(handle)
		check("the actor is destroyed", destroy_err == nil, destroy_err)
	}

	env := make([dynamic]string, context.temp_allocator)
	for value in environment {
		if !strings.has_prefix(value, "RIVET_ENVOY_STATE=") {
			append(&env, value)
		}
	}
	append(&env, "RIVET_PROBE_ROLE=host", "RIVET_PROBE_AFTER_SERVE=terminate")
	after, after_started := host(env[:], output_after)
	check("a host process starts", after_started)
	if !after_started {
		return
	}
	_, connected := said(output_after, "rivet: connected to", 30 * time.Second)
	check("it connects to the engine", connected)
	_ = os.process_terminate(after) // SIGTERM: it drains, hosting nothing, at once
	ended, wait_err := os.process_wait(after, 10 * time.Second)
	_, returned := said(output_after, "serve returned", 0)
	_, survived := said(output_after, "still running after SIGTERM", 0)
	check("told to stop, serve returns; a SIGTERM after that ends the process, as before serve", wait_err == nil && returned && !survived && ended.exited && ended.signal == int(posix.Signal.SIGTERM), ended)
	if wait_err != nil {
		_ = os.process_kill(after)
		_, _ = os.process_wait(after)
	}

	append(&env, "RIVET_PROBE_SIGNALS=own")
	own, own_started := host(env[:], output_own)
	check("a host process with a SIGTERM handler of its own, and SIGINT ignored, starts", own_started)
	if !own_started {
		return
	}
	_, connected = said(output_own, "rivet: connected to", 30 * time.Second)
	check("it connects to the engine", connected)
	posix.kill(posix.pid_t(own.pid), .SIGINT)
	_, drained := said(output_own, "rivet: draining", time.Second)
	check("SIGINT, ignored before serve, is ignored while serve runs", !drained)
	_ = os.process_terminate(own) // SIGTERM: it drains, hosting nothing, at once
	ended, wait_err = os.process_wait(own, 10 * time.Second)
	text, _ := os.read_entire_file(output_own, context.temp_allocator)
	output := string(text)
	check("told to stop, serve returns, and puts back the process's SIGTERM handler as it was", wait_err == nil && strings.contains(output, "serve returned") && strings.contains(output, "SIGTERM's action after serve: its own, with SA_SIGINFO"), output)
	check("a SIGTERM after that runs the handler, with its siginfo, and SIGINT is still ignored", wait_err == nil && strings.contains(output, "own SIGTERM handler: with its siginfo") && strings.contains(output, "still running after SIGINT") && ended.exited && ended.exit_code == 0 && ended.signal == 0, ended)
	if wait_err != nil {
		_ = os.process_kill(own)
		_, _ = os.process_wait(own)
	}
}

// A process told to stop (SIGTERM) while the engine is out of reach ends once a drain would have, rather than waiting
// for the engine for ever: it hosts an actor through a forwarder the probe cuts, which then takes every connection and
// never answers, so that each attempt to connect hangs.
drain_without_engine_check :: proc(
	client: rivet.Client,
	environment: []string,
	output: string,
	host: proc(env: []string, output: string) -> (os.Process, bool),
	said: proc(output: string, what: string, within: time.Duration) -> (time.Duration, bool),
	answered: proc(handle: rivet.Handle(Probe, Probe_Input, Probe_Params), within: time.Duration) -> (Stats, time.Duration, bool),
) {
	upstream := client.endpoint
	upstream = strings.trim_prefix(upstream, "http://")
	upstream = strings.trim_suffix(upstream, "/")
	forwarder, forwarding := forwarder_start(upstream)
	check("a forwarder to the engine starts", forwarding, upstream)
	if !forwarding {
		return
	}
	defer forwarder_destroy(forwarder)
	env := make([dynamic]string, context.temp_allocator)
	for entry in environment {
		if !strings.has_prefix(entry, "RIVET_ENDPOINT=") && !strings.has_prefix(entry, "RIVET_ENVOY_STATE=") {
			append(&env, entry)
		}
	}
	append(&env, "RIVET_PROBE_ROLE=host", fmt.tprintf("RIVET_ENDPOINT=http://127.0.0.1:%d", forwarder.port))
	fourth, started := host(env[:], output)
	check("a host process connected through the forwarder starts", started)
	if !started {
		return
	}
	handle := rivet.get_or_create(client, probe, fmt.tprintf("drain-without-engine-%d", time.to_unix_nanoseconds(time.now())))
	_, _, reached := answered(handle, 30 * time.Second)
	check("an actor answers from the host behind the forwarder", reached)

	forwarder_cut(forwarder, hold = true)
	_, lost := said(output, "rivet: connection lost", 5 * time.Second)
	check("the host loses the engine as the forwarder is cut", lost)
	// Told to stop while an attempt to connect hangs: the drain begins then, not once the attempt has ended.
	attempting := false
	for start := time.tick_now(); !attempting && time.tick_since(start) < 10 * time.Second; {
		sync.mutex_lock(&forwarder.mutex)
		attempting = forwarder.held > 0
		sync.mutex_unlock(&forwarder.mutex)
		time.sleep(20 * time.Millisecond)
	}
	check("the host tries to connect again, and the attempt hangs", attempting)
	_ = os.process_terminate(fourth) // SIGTERM
	stopping := time.tick_now()
	_, waiting := said(output, "waiting up to ", 10 * time.Second)
	wait_ms := 0
	if waiting {
		text, _ := os.read_entire_file(output, context.temp_allocator)
		_, _, rest := strings.partition(string(text), "waiting up to ")
		number, _, _ := strings.partition(rest, " ms")
		wait_ms, _ = strconv.parse_int(number)
	}
	check("told to stop, the host waits for the engine as long as a drain lasts", waiting && wait_ms > 0, wait_ms)
	bound := time.Duration(wait_ms) * time.Millisecond + 1 * time.Second
	ended, wait_err := os.process_wait(fourth, max(bound, 10 * time.Second) if waiting else 10 * time.Second)
	took := time.tick_since(stopping)
	fmt.printfln("     the host told to stop with the engine out of reach ended %v after (the drain's wait %d ms)", took, wait_ms)
	check("and then ends as its deadline passes (within 1 s)", wait_err == nil && ended.exited && took <= bound, took)
	_, gave_up := said(output, "the engine was out of reach for the whole drain: ending with", 0)
	check("saying it ends with its actors not stopped", gave_up)
	if wait_err != nil {
		_ = os.process_kill(fourth)
		_, _ = os.process_wait(fourth)
	}
	destroy_err := rivet.destroy(handle) // before the engine holds the host lost, and moves the actor to the next one
	check("the actor is destroyed", destroy_err == nil, destroy_err)
}

// A process whose connection to the engine goes silent without closing (a forwarder that drops everything, and passes on
// no close either) leaves it and stops its actors once the engine's lost threshold has passed since it last heard from
// the engine, which holds it lost then, and gives its actors to others. It kept them running before.
silent_connection_check :: proc(
	client: rivet.Client,
	environment: []string,
	output: string,
	host: proc(env: []string, output: string) -> (os.Process, bool),
	said: proc(output: string, what: string, within: time.Duration) -> (time.Duration, bool),
	answered: proc(handle: rivet.Handle(Probe, Probe_Input, Probe_Params), within: time.Duration) -> (Stats, time.Duration, bool),
) {
	upstream := strings.trim_suffix(strings.trim_prefix(client.endpoint, "http://"), "/")
	forwarder, forwarding := forwarder_start(upstream)
	check("a forwarder to the engine starts", forwarding, upstream)
	if !forwarding {
		return
	}
	defer forwarder_destroy(forwarder)
	env := make([dynamic]string, context.temp_allocator)
	for entry in environment {
		if !strings.has_prefix(entry, "RIVET_ENDPOINT=") && !strings.has_prefix(entry, "RIVET_ENVOY_STATE=") {
			append(&env, entry)
		}
	}
	append(&env, "RIVET_PROBE_ROLE=host", fmt.tprintf("RIVET_ENDPOINT=http://127.0.0.1:%d", forwarder.port))
	fifth, started := host(env[:], output)
	check("a host process connected through the forwarder starts", started)
	if !started {
		return
	}
	defer {
		_ = os.process_kill(fifth)
		_, _ = os.process_wait(fifth)
	}
	handle := rivet.get_or_create(client, probe, fmt.tprintf("silent-connection-%d", time.to_unix_nanoseconds(time.now())))
	_, _, reached := answered(handle, 30 * time.Second)
	check("an actor answers from the host behind the forwarder", reached)

	forwarder_silence(forwarder)
	took, lost := said(output, "rivet: the engine holds this envoy lost", 90 * time.Second)
	threshold_ms := 0
	if lost {
		text, _ := os.read_entire_file(output, context.temp_allocator)
		_, _, rest := strings.partition(string(text), "nothing heard from it for ")
		number, _, _ := strings.partition(rest, " ms")
		threshold_ms, _ = strconv.parse_int(number)
	}
	threshold := time.Duration(threshold_ms) * time.Millisecond
	fmt.printfln("     the host whose connection went silent stopped its actors %v after (the engine's lost threshold %d ms; it pings every 3 s)", took, threshold_ms)
	// Silent from the forwarder's silence on, and heard from last at the ping before it: up to a ping's interval sooner.
	check("the host whose connection goes silent stops its actors at the engine's lost threshold", lost && threshold_ms > 0 && took <= threshold + time.Second && took >= threshold - 4 * time.Second, took)
	_, left := said(output, "on a connection still open: leaving it", 0)
	check("having left the silent connection", left)
	destroy_err := rivet.destroy(handle)
	check("the actor is destroyed", destroy_err == nil, destroy_err)
}

// A TCP forwarder to the engine, on a port of its own, which can be cut: every connection through it ends, and it
// takes no more, or takes them and holds them without a word.
Forwarder :: struct {
	listener: net.TCP_Socket,
	upstream: string,
	port:     int,
	mutex:    sync.Mutex,
	sockets:  [dynamic]net.TCP_Socket,
	threads:  [dynamic]^thread.Thread,
	acceptor: ^thread.Thread,
	cut:      bool,
	hold:     bool, // cut, it takes connections and holds them
	silent:   bool, // it forwards nothing more, a close neither, and keeps every connection open
	held:     int, // how many it has
}

forwarder_start :: proc(upstream: string) -> (forwarder: ^Forwarder, ok: bool) {
	listener, listen_err := net.listen_tcp({net.IP4_Loopback, 0})
	if listen_err != nil {
		return nil, false
	}
	bound, bound_err := net.bound_endpoint(listener)
	if bound_err != nil {
		net.close(listener)
		return nil, false
	}
	forwarder = new(Forwarder)
	forwarder.listener, forwarder.port = listener, bound.port
	forwarder.upstream = strings.clone(upstream)
	forwarder.acceptor = thread.create_and_start_with_poly_data(forwarder, proc(forwarder: ^Forwarder) {
		for {
			client, _, accept_err := net.accept_tcp(forwarder.listener)
			if accept_err != nil {
				return
			}
			sync.mutex_lock(&forwarder.mutex)
			if forwarder.cut && forwarder.hold {
				append(&forwarder.sockets, client)
				forwarder.held += 1
				sync.mutex_unlock(&forwarder.mutex)
				continue
			}
			sync.mutex_unlock(&forwarder.mutex)
			server, dial_err := net.dial_tcp(forwarder.upstream)
			sync.mutex_lock(&forwarder.mutex)
			if dial_err != nil || forwarder.cut {
				sync.mutex_unlock(&forwarder.mutex)
				net.close(client)
				if dial_err == nil {
					net.close(server)
				}
				continue
			}
			append(&forwarder.sockets, client, server)
			append(&forwarder.threads, thread.create_and_start_with_poly_data3(client, server, forwarder, forwarder_pump))
			append(&forwarder.threads, thread.create_and_start_with_poly_data3(server, client, forwarder, forwarder_pump))
			sync.mutex_unlock(&forwarder.mutex)
		}
	})
	return forwarder, true
}

forwarder_pump :: proc(from, to: net.TCP_Socket, forwarder: ^Forwarder) {
	buffer: [16 * 1024]byte
	for {
		n, recv_err := net.recv_tcp(from, buffer[:])
		silent := sync.atomic_load(&forwarder.silent)
		if recv_err != nil || n == 0 {
			if !silent {
				net.shutdown(to, .Send)
			}
			return
		}
		if silent {
			continue
		}
		for sent := 0; sent < n; {
			written, send_err := net.send_tcp(to, buffer[sent:n])
			if send_err != nil {
				return
			}
			sent += written
		}
	}
}

// Forwards nothing more, in either direction, a close neither: every connection through it stays open, and silent.
forwarder_silence :: proc(forwarder: ^Forwarder) {
	sync.atomic_store(&forwarder.silent, true)
}

// Ends every connection through it, and takes no more; or, to `hold`, takes every one that comes and holds it open
// without a word, as an engine might that is no longer answering.
forwarder_cut :: proc(forwarder: ^Forwarder, hold := false) {
	sync.mutex_lock(&forwarder.mutex)
	forwarder.cut = true
	forwarder.hold = hold
	if !hold {
		net.shutdown(forwarder.listener, .Both) // wakes the acceptor
	}
	for socket in forwarder.sockets {
		net.shutdown(socket, .Both)
	}
	sync.mutex_unlock(&forwarder.mutex)
	if !hold {
		thread.destroy(forwarder.acceptor) // joins it
		forwarder.acceptor = nil
		net.close(forwarder.listener)
	}
}

forwarder_destroy :: proc(forwarder: ^Forwarder) {
	if forwarder.acceptor != nil {
		forwarder_cut(forwarder) // and, if it held them, takes no more
	}
	for t in forwarder.threads {
		thread.destroy(t)
	}
	for socket in forwarder.sockets {
		net.close(socket)
	}
	delete(forwarder.threads)
	delete(forwarder.sockets)
	delete(forwarder.upstream)
	free(forwarder)
}

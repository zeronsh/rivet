package rivet

import "base:runtime"
import "core:log"
import "core:mem/virtual"
import "core:sync"
import "core:time"
import "pkg:github.com/zeronsh/odinlibs/http"
import "protocol"
import "pkg:github.com/zeronsh/odinlibs/async"

Context :: struct {
	actor_id:   string,
	name:       string,
	key:        []string,
	key_text:   Maybe(string),
	generation: u32,
	region:     string,
	namespace:  string,
	fork_chain: []Fork_Link,
	request:    ^http.Request,
	conn:       ^Conn,
	scheduled:  Maybe(Scheduled_Fire),
	instance:   ^Instance,
	dispatch:   ^Dispatch,
	exchange:   ^Exchange,
}

Scheduled_Fire :: struct {
	kind:         Schedule_Kind,
	id:           string,
	name:         string,
	scheduled_at: i64,
	fired_at:     i64,
}

Schedule_Kind :: enum {
	At,
	Cron,
	Every,
}

Ref :: struct {
	envoy:  ^Envoy,
	serial: u64,
}

Timer :: distinct u64

Task_Kind :: enum {
	Keep_Awake,
	Wait_Until,
}

Task :: struct {
	ctx:  Context,
	ref:  Ref,
	kind: Task_Kind,
}

vars_allocator :: proc(ctx: ^Context) -> runtime.Allocator {
	return virtual.arena_allocator(&ctx.instance.vars_arena)
}

aborted :: proc(ctx: ^Context) -> bool {
	if sync.atomic_load(&ctx.instance.abort) {
		return true
	}
	return ctx.dispatch != nil && sync.atomic_load(&ctx.dispatch.aborted)
}

ref :: proc(ctx: ^Context) -> Ref {
	return {envoy = ctx.instance.envoy, serial = ctx.instance.serial}
}

post :: proc(target: Ref, task: proc(ctx: ^Context, vars: ^$Vars, data: $Data), data: Data) -> bool {
	Closure :: struct {
		task: proc(ctx: ^Context, vars: ^Vars, data: Data),
		data: Data,
	}
	invoke :: proc(ctx: ^Context, vars: rawptr, closure: rawptr) {
		typed := (^Closure)(closure)
		typed.task(ctx, (^Vars)(vars), typed.data)
	}
	release :: proc(closure: rawptr) {
		free(closure, runtime.heap_allocator())
	}
	closure := new_clone(Closure{task = task, data = data}, runtime.heap_allocator())
	return post_closure(target, {vars_type = typeid_of(Vars), invoke = invoke, release = release, closure = closure})
}

after :: proc(ctx: ^Context, delay: time.Duration, task: proc(ctx: ^Context, vars: ^$Vars, data: $Data), data: Data) -> Timer {
	Closure :: struct {
		task: proc(ctx: ^Context, vars: ^Vars, data: Data),
		data: Data,
	}
	invoke :: proc(ctx: ^Context, vars: rawptr, closure: rawptr) {
		typed := (^Closure)(closure)
		typed.task(ctx, (^Vars)(vars), typed.data)
	}
	release :: proc(closure: rawptr) {
		free(closure, runtime.heap_allocator())
	}
	assert(typeid_of(Vars) == ctx.instance.definition.vars_type, "rivet: timer vars type does not match the actor")
	closure := new_clone(Closure{task = task, data = data}, runtime.heap_allocator())
	instance := ctx.instance
	envoy := instance.envoy
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	instance.next_timer += 1
	id := Timer(instance.next_timer)
	append(&instance.timers, Timer_Entry{id = id, due_ms = now_ms() + i64(time.duration_milliseconds(delay)), call = {vars_type = typeid_of(Vars), invoke = invoke, release = release, closure = closure}})
	wake(envoy)
	return id
}

cancel_timer :: proc(ctx: ^Context, timer: Timer) -> bool {
	instance := ctx.instance
	async.mutex_lock(&instance.envoy.mutex)
	defer async.mutex_unlock(&instance.envoy.mutex)
	for entry, index in instance.timers {
		if entry.id == timer {
			entry.call.release(entry.call.closure)
			unordered_remove(&instance.timers, index)
			return true
		}
	}
	return false
}

spawn :: proc(ctx: ^Context, task: proc(task: ^Task, data: $Data), data: Data, kind := Task_Kind.Keep_Awake) -> bool {
	Closure :: struct {
		task: proc(task: ^Task, data: Data),
		data: Data,
	}
	invoke :: proc(task: ^Task, closure: rawptr) {
		typed := (^Closure)(closure)
		typed.task(task, typed.data)
	}
	instance := ctx.instance
	if !begin_task(instance, kind) {
		return false
	}
	closure := new_clone(Closure{task = task, data = data}, runtime.heap_allocator())
	start_task_thread(instance, kind, invoke, closure)
	return true
}

task_aborted :: proc(task: ^Task) -> bool {
	return sync.atomic_load(&task.ctx.instance.abort)
}

// Waits for `duration`, unless the actor is aborted first (false). The task is cancelled by an abort, so any other
// call of async's in it, a fetch or a channel's, ends at once too.
task_wait :: proc(task: ^Task, duration: time.Duration) -> (completed: bool) {
	if sync.atomic_load(&task.ctx.instance.abort) {
		return false
	}
	return async.sleep(duration) == nil
}

sleep :: proc(ctx: ^Context) {
	instance := ctx.instance
	envoy := instance.envoy
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	if instance.phase != .Running || instance.sleep_requested {
		return
	}
	instance.sleep_requested = true
	queue_event_locked(instance, protocol.Event_Actor_Intent{intent = protocol.Actor_Intent_Sleep{}})
	wake(envoy)
}

destroy_actor :: proc(ctx: ^Context) {
	instance := ctx.instance
	envoy := instance.envoy
	async.mutex_lock(&envoy.mutex)
	defer async.mutex_unlock(&envoy.mutex)
	if instance.phase > .Grace || instance.destroy_requested {
		return
	}
	instance.destroy_requested = true
	queue_event_locked(instance, protocol.Event_Actor_Intent{intent = protocol.Actor_Intent_Stop{}})
	wake(envoy)
}

actor_client :: proc(ctx: ^Context) -> Client {
	config := ctx.instance.envoy.config
	return {endpoint = config.endpoint, token = config.token, namespace = config.namespace, pool = config.pool, encoding = .Bare, timeout_ms = DEFAULT_CLIENT_TIMEOUT_MS}
}

@(private)
Closure_Call :: struct {
	vars_type: typeid,
	invoke:    proc(ctx: ^Context, vars: rawptr, closure: rawptr),
	release:   proc(closure: rawptr),
	closure:   rawptr,
}

@(private)
Timer_Entry :: struct {
	id:     Timer,
	due_ms: i64,
	call:   Closure_Call,
}

@(private)
post_closure :: proc(target: Ref, call: Closure_Call) -> bool {
	envoy := target.envoy
	async.mutex_lock(&envoy.mutex)
	instance, found := envoy.live[target.serial]
	accepted := found && instance.phase <= .Grace && instance.definition.vars_type == call.vars_type
	if accepted {
		push_job(instance, Closure_Job{call = call})
	}
	async.mutex_unlock(&envoy.mutex)
	if !accepted {
		if found && instance.definition.vars_type != call.vars_type {
			log.errorf("rivet: post to %s used the wrong vars type", instance.ctx.name)
		}
		call.release(call.closure)
	}
	return accepted
}

@(private)
begin_task :: proc(instance: ^Instance, kind: Task_Kind) -> bool {
	async.mutex_lock(&instance.envoy.mutex)
	defer async.mutex_unlock(&instance.envoy.mutex)
	if instance.phase > .Grace {
		return false
	}
	instance.tasks += 1
	switch kind {
	case .Keep_Awake:
		instance.keep_awake += 1
	case .Wait_Until:
		instance.wait_until += 1
	}
	return true
}

@(private)
end_task :: proc(instance: ^Instance, kind: Task_Kind) {
	envoy := instance.envoy
	async.mutex_lock(&envoy.mutex)
	instance.tasks -= 1
	switch kind {
	case .Keep_Awake:
		instance.keep_awake -= 1
	case .Wait_Until:
		instance.wait_until -= 1
	}
	sync.atomic_store(&instance.last_active_ms, now_ms())
	async.mutex_unlock(&envoy.mutex)
	wake(envoy)
}

@(private)
Task_Start :: struct {
	instance: ^Instance,
	kind:     Task_Kind,
	invoke:   proc(task: ^Task, closure: rawptr),
	closure:  rawptr,
	id:       u64, // in instance.background
}

@(private)
start_task_thread :: proc(instance: ^Instance, kind: Task_Kind, invoke: proc(task: ^Task, closure: rawptr), closure: rawptr) {
	start := new_clone(Task_Start{instance = instance, kind = kind, invoke = invoke, closure = closure}, runtime.heap_allocator())
	start_background(start, proc(start: ^Task_Start) {
		envoy := start.instance.envoy
		task := Task {
			ctx  = start.instance.ctx,
			ref  = {envoy = start.instance.envoy, serial = start.instance.serial},
			kind = start.kind,
		}
		start.invoke(&task, start.closure)
		free(start.closure, runtime.heap_allocator())
		end_background(start)
		end_task(start.instance, start.kind)
		free(start, runtime.heap_allocator())
		sync.atomic_sub(&envoy.actor_tasks, 1) // the last it does (see start_background)
	})
}

// Starts an actor's background task (one it spawned, or its run handler) as a task of the runtime, not of whatever
// started it: an action's deadline must not end it. It is registered under the envoy's lock before it can end, so
// that an abort finds every one to cancel; started after an abort, it is cancelled at once. It is counted among the
// actors' tasks (envoy.actor_tasks) until the last thing `body` does, which is to count it out, so that serve frees
// nothing it still uses (end_actors).
@(private)
start_background :: proc(start: ^Task_Start, body: proc(start: ^Task_Start)) {
	instance := start.instance
	envoy := instance.envoy
	sync.atomic_add(&envoy.actor_tasks, 1)
	async.mutex_lock(&envoy.mutex)
	instance.next_background += 1
	start.id = instance.next_background
	handle := async.go_root(body, start)
	if handle == {} {
		async.mutex_unlock(&envoy.mutex)
		log.errorf("rivet: %s %s: no runtime to start a task on", instance.ctx.name, instance.ctx.actor_id)
		body(start) // in place, rather than lost: its end is counted as any other's
		return
	}
	instance.background[start.id] = handle
	if sync.atomic_load(&instance.abort) {
		async.cancel(handle)
	}
	async.mutex_unlock(&envoy.mutex)
	async.detach(handle) // freed when it ends: nothing awaits it
}

@(private)
end_background :: proc(start: ^Task_Start) {
	envoy := start.instance.envoy
	async.mutex_lock(&envoy.mutex)
	delete_key(&start.instance.background, start.id)
	async.mutex_unlock(&envoy.mutex)
}

@(private)
start_run_handler :: proc(instance: ^Instance) {
	run := instance.definition.hooks.run
	if run == nil {
		return
	}
	async.mutex_lock(&instance.envoy.mutex)
	if instance.run_active {
		async.mutex_unlock(&instance.envoy.mutex)
		return
	}
	instance.tasks += 1
	instance.run_active = true
	async.mutex_unlock(&instance.envoy.mutex)
	start := new_clone(Task_Start{instance = instance, kind = .Wait_Until}, runtime.heap_allocator())
	start_background(start, proc(start: ^Task_Start) {
		instance := start.instance
		task := Task {
			ctx  = instance.ctx,
			ref  = {envoy = instance.envoy, serial = instance.serial},
			kind = .Wait_Until,
		}
		instance.definition.hooks.run(&task)
		end_background(start)
		envoy := instance.envoy
		async.mutex_lock(&envoy.mutex)
		instance.run_active = false
		instance.tasks -= 1
		sync.atomic_store(&instance.last_active_ms, now_ms())
		async.mutex_unlock(&envoy.mutex)
		wake(envoy)
		free(start, runtime.heap_allocator())
		sync.atomic_sub(&envoy.actor_tasks, 1) // the last it does (see start_background)
	})
}

// Aborts an actor: aborted(ctx) says so from now on, and its background tasks are cancelled. Called with the envoy's
// lock held.
@(private)
signal_abort :: proc(instance: ^Instance) {
	sync.atomic_store(&instance.abort, true)
	for _, handle in instance.background {
		async.cancel(handle)
	}
}

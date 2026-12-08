# rivet

[Rivet](https://rivet.dev) actors in [Odin](https://odin-lang.org): a port of RivetKit 3.1.2 that keeps the modern feature set. It speaks to `rivetdev/engine` 3.1.2 or newer over the envoy protocol (v11).

- An envoy runtime with a serialized mailbox per actor, every lifecycle hook, sleep and grace.
- SQLite through the envoy, and in-memory vars. No state, KV, queues or connection state.
- Schedules and cron with history.
- Connections and events with guards, over JSON, CBOR and BARE.
- Raw requests and websockets, streamed responses, and the inspector.
- A typed client with realtime connections. Contracts give end-to-end types.
- Durable workflows (`workflow`) that read and write RivetKit's history format, with steps, sleeps, loops, join and race, rollback and versioning.

## Packages

| Import | |
|---|---|
| `rivet` | actors, the registry, the envoy runtime and the client |
| `rivet/workflow` | durable workflows |
| `rivet/cron` | cron expressions |
| `rivet/protocol` | the envoy and client protocols |

HTTP, websockets and the BARE codec come from [odinlibs](https://github.com/zeronsh/odinlibs), which opm installs with rivet.

## Install

With [opm](https://github.com/zeronsh/opm):

```console
$ opm add github.com/zeronsh/rivet
```

```odin
import "libs:rivet"
import "libs:rivet/workflow"
```

Libraries should import the canonical path instead: `import "pkg:github.com/zeronsh/rivet"`.

The HTTP and websocket transports link libcurl (`libcurl4-openssl-dev` on Debian and Ubuntu; macOS ships it).

## An actor

```odin
package counter

import "libs:rivet"

Counter :: struct {}
Vars :: struct {}

Increment :: struct {
	amount: i64,
}

Count_Changed :: struct {
	count: i64,
}

Count_Row :: struct {
	count: i64,
}

actor :: rivet.Actor(Counter, rivet.None, rivet.None){name = "counter"}
increment :: rivet.Action(Counter, Increment, i64){name = "increment"}
count_changed :: rivet.Event(Counter, Count_Changed){name = "countChanged"}

register :: proc(registry: ^rivet.Registry) {
	definition := rivet.register(registry, actor, Vars, {on_migrate = migrate})
	rivet.implement(definition, increment, on_increment)
}

migrate :: proc(ctx: ^rivet.Context, is_new: bool) -> rivet.Error {
	rivet.sql_exec(ctx, "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), count INTEGER NOT NULL)") or_return
	_ = rivet.sql_execute(ctx, "INSERT OR IGNORE INTO counter (id, count) VALUES (1, 0)") or_return
	return nil
}

on_increment :: proc(ctx: ^rivet.Context, vars: ^Vars, args: Increment) -> (count: i64, err: rivet.Error) {
	row, _ := rivet.sql_query_one(ctx, Count_Row, "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", args.amount) or_return
	rivet.broadcast(ctx, count_changed, {count = row.count}) or_return
	return row.count, nil
}
```

A program that hosts actors registers them and starts, as RivetKit's `registry.start()` does:

```odin
main :: proc() {
	registry: rivet.Registry
	counter.register(&registry)
	if err := rivet.start(&registry); err != nil {
		log.fatalf("rivet: %s", rivet.error_string(err))
		os.exit(1)
	}
}
```

`start` reads the engine from the environment (`RIVET_ENDPOINT`, `RIVET_TOKEN`, `RIVET_NAMESPACE`, `RIVET_POOL`, and the rest `rivet.config_from_env()` reads) and serves until the process is told to stop; without `RIVET_ENDPOINT` it returns `Config_Error.Not_Configured`. Give `rivet.serve(&registry, config)` a `Config` of your own instead to set it in code. Call the actor with the typed client:

```odin
client, _ := rivet.client_from_env()
handle := rivet.get_or_create(client, counter.actor, "default")
count, err := rivet.call(handle, counter.increment, {amount = 1})
```

`serve` hosts the actors until the process is told to stop (SIGTERM or SIGINT), and then drains: the engine moves the actors elsewhere, and `serve` returns once they have stopped, or as the drain's deadline (the engine's drain period and stop threshold, 30 s unless set, from the signal) passes, with the actors not stopped then aborted (see [Handlers are tasks](#handlers-are-tasks) for one that blocks its thread). A second SIGTERM or SIGINT during the drain goes to the action the process had for it before `serve`: by default, it ends the process at once; a handler of the process's own runs instead. One that comes within 250 ms of the first is taken for the same one, as a wrapper that passes Ctrl-C on to its child (npm, concurrently, honcho) has the child get it twice. Once `serve` has returned, the signals do what they did before it: their actions are put back as they were (flags, mask, a handler taking siginfo). A signal the process ignored as `serve` began (`nohup`, a job started in the background) stays ignored throughout.

A `^rivet.Conn` handed to a hook or handler is good until its connection closes: it is freed once `on_disconnect` has returned for it. Code that runs later, from a timer, a scheduled action, a background task or another connection's handler, keeps a copy of `conn.id` (whose bytes are freed with it too) and looks the connection up with `rivet.conn_by_id(ctx, id)`, which is nil once it has closed; `rivet.conns(ctx)` lists those open.

### When the process is killed

The engine keeps a disconnected envoy's actors for its lost threshold (`pegboard.node_lost_threshold`, 40 s unless set), since the envoy may come back with them, and requests for them wait until then. An envoy that has heard nothing from the engine for that long, connected or not (a connection can go silent without closing), stops its actors then, as RivetKit's does, since the engine holds it lost and gives them to others, and connects again under a new key. An envoy takes a new random key each time it starts, as RivetKit 3.1.2's does, so after its process is killed its actors move only once that threshold has passed. Give it a state file (`Config.state_path`, `RIVET_ENVOY_STATE`) and it keeps its key there, with the actors it hosts: the next process started with the file connects under the same key and reports the actors the killed one hosted stopped, and the engine starts each again as its next request comes, at once. The engine acknowledges every report it reads, whether or not it applied it (it applies one only to the actor's current generation, while it expects a report), so an acknowledgement says only that the report arrived; until then the report is kept, and made again on the next connection, and one made on three connections that each ended before it was acknowledged is let go of; hosting nothing else then, the envoy takes a new key, so that the engine holds the old one lost after its lost threshold, and moves on what it held there, as without the file. A start the engine replays for a generation reported stopped is dropped. The ids in the file are read as the engine reads them, and a file with any other is not taken back. Without the file nothing changes.

The file is for one host, on its local disk, and is never copied. `<file>.lock` is held locked (flock) while a process runs with it, and another, in that process or another on the host, refuses to start with it. Never delete `<file>.lock`: a lock is held on the file a process opened, so one deleted or replaced while it is held lets the next process lock the new file at its path and start too. (A process that finds the file at the path is not the one it locked, deleted or replaced as it was taken, lets it go and tries again.) A lock holds only within one kernel, so the file also says which host, and which boot of it (Linux's `boot_id`, macOS's `kern.bootsessionuuid`), wrote it, and for which engine endpoint, namespace and pool: a file from elsewhere (a restored snapshot, a volume attached to another machine, a copy, a network file system without locking) or from before the machine last started is not taken back, nor is one that is damaged, and the process starts under a new key, as without a file. It is written whole to `<file>.tmp`, synced, and renamed over the file, and the directory synced, from a thread of its own.

### Handlers are tasks

Every actor's hooks, actions and background tasks run as tasks of [odinlibs/async](https://github.com/zeronsh/odinlibs/tree/main/async), many to a thread. `serve` starts a runtime for them when called off a task, and uses the caller's when called on one. The engine's connection is kept on a thread of its own.

An action's timeout (`action_timeout_ms`) is also its task's deadline. When it passes, the engine is told the action timed out (408), and whatever the handler is waiting on through async (`async.sleep`, `http.fetch`, a websocket, a call to another actor, a lock) ends at once with a timeout, so that the actor's next action is not held up behind it. Lifecycle hooks are timed the same way, and a stop or sleep cancels an actor's background tasks.

A handler that blocks its thread instead (`time.sleep`, a synchronous library, long computation) holds up the other tasks that share that thread until it returns. Give such work to `async.blocking`, which runs it on a pool thread while the task waits. As `serve` ends, the actors still running are aborted, and their tasks waited for 1 s more: one that still blocks its thread then is left running, and `serve` returns `.Timed_Out` without freeing the envoy or the actors, which that task may still use (they are leaked, as is the state file's lock; the registry must outlive them). Nothing else of the caller's is used after `serve` returns: it keeps its own copy of the `Config`, and the actors run with the heap's allocator, the system's random generator, and a logger that passes on to the caller's while `serve` runs and writes to stderr after, so what the caller made the config and logger from may be freed then.

## Development

```console
$ opm test .             # and protocol, cron, workflow
$ scripts/engine.sh      # rivetdev/engine 3.1.2 on :6420, admin token "dev"
$ opm build e2e -out:sdk-probe && RIVET_ENDPOINT=http://127.0.0.1:6420 RIVET_TOKEN=dev ./sdk-probe
$ opm build workflow/e2e -out:wf-probe && RIVET_ENDPOINT=http://127.0.0.1:6420 RIVET_TOKEN=dev ./wf-probe
```

The probes host their own actors and check them live against the engine: 50 checks for the SDK, ending with a SIGTERM drain, and a workflow run through a long sleep, an alarm and a replay. `scripts/wake-failures.sh` then reads the engine's metrics and fails on any actor wake failure, which is how a missing alarm ack shows up (start the engine with `RIVET_ALARM_ACK_TIMEOUT_MS=5000` so it shows up quickly). `RIVET_PROBE_SCENARIO=slow-migrate ./sdk-probe` instead holds an actor in onMigrate until the engine gives up on its start, against an engine started with short thresholds:

```
$ RIVET_ENGINE_ENV="RIVET__PEGBOARD__ACTOR_START_THRESHOLD=5000 RIVET__PEGBOARD__ACTOR_STOP_THRESHOLD=5000 RIVET__PEGBOARD__NODE_LOST_THRESHOLD=10000 RIVET__PEGBOARD__ACTOR_LOST_THRESHOLD=10000" scripts/engine.sh
```

`RIVET_PROBE_SCENARIO=crash-takeover ./sdk-probe` hosts the probe's actors in a process of its own with a state file, kills it (SIGKILL), starts another with the file, and checks that the new process reports the killed one's actor stopped and the engine acknowledges the report (within 5 s; it did in 20 to 350 ms over eleven runs), which says only that the report arrived, as the engine acknowledges every report it reads, applied or not; then the takeover itself, that the actor answers from the new process within 1 s of that (20 to 180 ms), with its SQLite intact, and that a third process given the held file refuses to start. Then a process hosting actors through a forwarder the probe cuts, and which then takes every connection and never answers, is told to stop (SIGTERM) while an attempt to connect hangs: it waits for the engine until the drain's deadline, counted from the signal (the engine's drain period and stop threshold, 30 s), cutting the attempt short there, and ends as the deadline passes (30.0 s after the signal; the probe allows 1 s more). Before 0.4.1 it waited for ever. Then a host whose connection the forwarder silences (it passes on nothing more, a close neither) leaves the connection and stops its actors once the engine's lost threshold has passed since it last heard from the engine (37 to 40 s, as the engine pings every 3 s), when the engine gives them to others; it kept them running before. Last, a host draining with the engine cut off, told to stop twice 20 ms apart (taken for once), is sent a second SIGTERM 300 ms after the first, and ends by it at once (one with a SIGTERM handler of its own has the handler run, and goes on draining), and a host whose `serve` has returned sends itself SIGTERM, and ends by it. A host with a SIGTERM handler of its own (taking siginfo) and SIGINT ignored is sent SIGINT, which it ignores, and then SIGTERM, which drains it; once `serve` has returned, its handler is back as it was, and runs on the next SIGTERM. Without the file the actor answers after about 46 s; with the file but no report, not within a minute. Each actor is destroyed once its checks are done, so that the engine moves none of them to a host the probe cuts or silences next, where its start would never be acknowledged and count as a wake failure: `scripts/wake-failures.sh` can run after this scenario too.

opm installs the compiler pinned in `odin.toml` (`[toolchain]`, Odin dev-2026-12) and odinlibs. rivet's own packages import each other by relative path. To work on odinlibs at the same time, `opm link odinlibs ../odinlibs`.

Releasing: tag `vX.Y.Z` and push the tag.

## License

MIT. RivetKit, which this ports, is Apache-2.0: <https://github.com/rivet-dev/rivet>.

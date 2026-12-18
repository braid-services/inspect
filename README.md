<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# inspect

[![CI](https://github.com/braid-services/inspect/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/inspect/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/inspect/actions/workflows/ci.yml)

The Inspector of [braid.services/proc](https://github.com/braid-services/proc):
a gRPC service, `braid.inspect.v1.Inspector`, that each node serves for
itself. It shows the node's processes, links, members and events and,
where the node allows it, sends to, calls and stops its processes. A
node answers only for itself and forwards nothing, so no node carries
another's load. For a console its network does not let in, a node
connects out and serves the same over that connection.

```sh
go get braid.services/inspect
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move, including
from floatdrop/grpcproc v0.17.0's `inspect` package.

## Serving it

An Inspector's hooks go in the node's `Config`, and it is registered on
a gRPC server once the node exists. Serve it on a server and port of its
own, apart from proc's links: that port is firewalled, authenticated and
limited on its own.

```go
in := inspect.New() // reads alone; see Queries and Actions for what else it may allow
node, err := proc.NewNode(proc.Config{
	// ...
	Hooks: []proc.Hooks{in.Hooks(), otherHooks},
})
// ...
srv := grpc.NewServer(opts...) // the application's credentials and interceptors
in.Register(srv, node)
go srv.Serve(inspectListener)
```

## Finding every node's Inspector

Each node puts its Inspector's address, as host:port, in its membership
metadata under `inspect.MetadataKey` (`braid.inspect.addr`). `GetNode`
lists the members with their metadata, so a client that reaches one
Inspector finds every other one. With
[procetcd](https://github.com/braid-services/etcd):

```go
withdraw, err := cluster.Register(ctx, node.ID(), nodeAddr,
	map[string]string{inspect.MetadataKey: inspectAddr})
```

A `Membership` that reports no metadata, such as proc's
`StaticMembership`, leaves the addresses to the client's configuration.

## Reaching a hosted console

A console outside the cluster's network cannot dial in, so each node
connects out to it and serves its own Inspector on that stream, with
the same requests, limits and permissions as on its port:

```go
go func() {
	err := in.ConnectTo(ctx, node, inspect.Console{
		Target:  "console.example.com:443",
		Cluster: "production",
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(credentials.NewTLS(nil)),
			grpc.WithPerRPCCredentials(token),
		},
	})
	if err != nil { // the Console is invalid: no credentials, say
		log.Print(err)
	}
}()
```

Each node connects for itself, never for another, and sends nothing but
its `Hello` and the answers to what the console asks. When its stream
ends, it connects again after a wait drawn at random below a ceiling,
2s at first and doubling up to 2 minutes, so nodes whose console
restarted come back at moments apart. Once `ctx` is done or the node has
stopped, it tells the console it leaves (`Leave`), ends what the console
asked, closes its side of the stream, so that the console sees it go and
not cut off, and returns once the console has ended the stream and
answered the `Leave`, 10s later at most. A console still reading what the
node sent may see the stream cut before it reaches the close: it was told
of the cut by `Leave`, and the `Hello` says that the node calls it, so a
stream cut with no `Leave` is one whose node died or was cut off. gRPC dials through the proxy that `HTTPS_PROXY`
names.

A console is anything that serves `braid.inspect.v1.Console`
([console.proto](proto/braid/inspect/v1/console.proto)): it sends
requests, each with an ID, and the node answers each with frames of that
ID. The node trusts the console's word for who asks: an action is logged
under the caller the console names, and a process is told that name. The
node pings an idle connection each minute, which a gRPC server takes once
its `keepalive.EnforcementPolicy`'s `MinTime` is under a minute.

## What it answers

| RPC | Answers |
| --- | --- |
| `GetNode` | The node: its ID, process count, totals, links and members. With `include_mailboxes`, how its processes keep up with their mail (below). Also what this Inspector serves: its version and proc's, what is allowed, the ring's size and the caps |
| `ListProcesses` | The node's processes in PID order, filtered by name, label, state or mailbox depth, in a stream of responses. The list is whole once the stream ends OK. `limit`, if set, is how many to send at most, and `more` in the last response says that others match. With an `order`, the first of them by it, and with `pids`, only those (below) |
| `GetProcess` | One process, by PID or name. Ask for `inspect` to get its `proc.WithInspect` map too. The process makes the map on its own goroutine, between messages; `inspect_error` says why the map is empty, when it is |
| `Query` | What a process answers a message that only asks, if allowed (below) |
| `Send`, `Call`, `Exit` | Actions on a process, if allowed (below) |
| `Watch` | The node's events as they happen, from where the client asks |

A node's `mailboxes` say how many processes hold mail and how many items in
all, and which process has the most, which is nearest its
`proc.WithMailboxLimit`, and whose oldest has waited longest. One with fewer
than 10 items is not told as nearest its limit until they have waited 100 ms.
An inspect older than they are leaves them out, which a client tells from
none.

A list with an `order` has the processes with the most of it, as many as
its `limit`, which it needs, of 1000 at most. Those with none of it are
left out, so a node whose processes keep up sends next to nothing.

| Order | The first of the list |
| --- | --- |
| `MAILBOX_DEPTH` | has the most messages queued |
| `MESSAGE_AGE` | has the message that has waited longest |
| `BUSY_FOR` | has been longest on its current message |
| `CALL_AGE` | has waited longest for an answer |

A list with `pids` is of those processes, 1000 at most, and reads no
others: what a client shows of a node is refreshed at the cost of what it
shows. A process that has exited is left out, and so is any PID of before
the node's restart.

Each process shows the calls it is waiting on, the 16 oldest of them, with
whom it called, the request's type and when, and how many calls to it are
`unanswered`.

A target is a PID or a registered name of this node. A PID of another
node is InvalidArgument, naming the node whose Inspector to ask.

## Events

The node's hooks put each spawn, exit, link up or down, dead letter,
member up or down, and action in one ring: 4096 events by default,
`KeepEvents(n)` to change it. Each event has a sequence number, which
with the node's incarnation makes its position.

`Watch(from)` sends the events after `from`, then follows the new ones.
Filter by kind with `kinds`. A watch whose next event the ring no longer
holds sends a `Gap` before going on, never a silent skip. This happens
when the position is too old, when the watch falls behind, or when the
position is of an earlier incarnation, as after a restart. A client
reads a snapshot again after a gap.

`GetNode`, and the first response of `ListProcesses`, hold the position
read before their snapshot. A watch from it misses no change the snapshot
does not show, and may repeat some that it does. The processes of a list
are read one after another, each response once the one before has been
sent, so an exit can reach a client before the next response, which still
shows its process. A sorted list is read whole before its first response.
A watch ends once the node has stopped, with Unavailable, after the node's
last event.

## Queries

A `proc.WithInspect` map is text. A process that has more to say answers a
message, and `Query` asks it: braid.services/flags's `Describe`, say, which
returns each flag with its type, bounds and value. An Inspector allows none
until the application names the messages, for the processes with a label:

```go
in := inspect.New(
	inspect.AllowQueries(flags.ProcessLabel, &flagsv1.Describe{}), // to read flags
	inspect.AllowCalls(flags.ProcessLabel, &flagsv1.Change{}),     // and to change them
)
```

Allow only messages that change nothing: a query is neither logged nor an
event, however often a page asks. `AllowActions` allows no query. `GetNode`
says which are allowed (`Server.queries`).

A query waits for its answer 1s, or as long as its `timeout` says, 10s at
most. The process sees that deadline in `Msg.Context`, not an earlier
cancellation. It has one query at a time to answer. Another waits for it, so
those asked of a process that is stuck do not fill its mailbox.

## Actions

`Send`, `Call` and `Exit` are PermissionDenied unless the Inspector was
made with `AllowActions()`, which allows all three, of every process.
`AllowCalls(label, messages...)` allows less: a `Call` with one of those
messages, of a process with that label, and nothing else. `GetNode` says
which are allowed (`Server.actions` and `Server.calls`). A body is a
`google.protobuf.Any` of a type the node's binary links.

- `Send` returns once the message is queued. A message of a type the
  process does not take becomes a dead letter, which `Watch` shows.
- `Call` returns the process's answer. It waits until the request's
  deadline, 30s at most. An answer that is an error is Unknown, with the
  error's own text.
- `Exit` asks the process to exit with the reason given, or with
  `killed` when none is given; it may still be exiting when `Exit`
  returns. It refuses proc's own reasons (`normal`, `shutdown`, …)
  and any reason over 1 KiB.

Each action is logged on its node, through `WithLogger` (default
`slog.Default()`), with its caller, target, message type, reason and
error. It is also an `Action` event. The caller comes from
`WithCaller(func(ctx) string)`: what the application's interceptors
verified, such as an mTLS name or a token's subject. Without it, the
caller is the gRPC peer's address. inspect authenticates no one: the
server's credentials and interceptors do.

The process is told the caller too, in the metadata of what a `Query`, a
`Send` or a `Call` brings it, under `inspect.CallerKey`
(`braid.inspect.caller`). In a handler,
`proc.MetadataFrom(ctx)[inspect.CallerKey]` is who asked, for a process that
keeps who changed what, or takes a change from some callers only. Any process
of the cluster can set that metadata, so it is worth what the cluster is.

## What it costs a node

A client gets a refusal, never service at production traffic's expense:

- The hooks only add to the ring: constant time, never waiting for a
  watcher. The ring's memory does not grow with watchers.
- At most 16 watches at once (`MaxWatches`), 8 inspect calls and queries
  (`MaxInspects`) and 4 lists (`MaxLists`); one more is ResourceExhausted.
- An inspect call or a query waits 1s by default and 10s at most; a call waits
  30s at most.
- A process has one query at a time in its mailbox, whoever asks. Those that
  wait for it to answer take none of the 8, and are as many at most. 64
  processes may have a query to answer, whether or not its client still waits.
- A list reads each process once. While its client reads, it holds the
  processes' IDs, 8 bytes each, and one response, of at most 1000 processes
  and 256 KiB unless one process alone takes more. A node of 100,000
  processes lists them in 80 ms of one core, on an M3 Max.
- A sorted list reads each process once too, and holds those it will send,
  1000 at most. The 50 deepest mailboxes of 100,000 processes take 13 to
  20 ms, and the 50 oldest messages 25 ms at worst.
- A `GetNode` with `include_mailboxes` looks at every mailbox: 10 µs for 1,000
  processes, 5 ms for 100,000. The node does so for one client at a time, and
  another waits.
- A list of some PIDs reads those processes alone: 50 take 0.04 ms, however
  many the node runs.
- A console's stream runs at most 64 requests at once; one more is
  ResourceExhausted. Its watches, inspect calls and queries count against the
  same caps as the port's. No frame is over 4 MiB, the most a gRPC
  server takes by default: a larger answer is ResourceExhausted in its
  place.

## What is promised

[docs/INVARIANTS.md](docs/INVARIANTS.md) lists each promise, the code
that keeps it, the proc invariants it builds on, and the tests that fail
without it. [docs/DESIGN.md](docs/DESIGN.md) says why inspect is built
this way.

## How it is checked

- A fuzzer adds events, opens watches from any position with any kinds,
  cancels them and stops the node, and checks each watch: events in
  order, none twice, none skipped without a gap, the kinds asked for, an
  end with the node.
- A second fuzzer plays a console that sends any frames, with IDs that
  repeat, cancels and bursts past the cap, while processes come and go
  and the node stops, and checks that each request has frames of its own
  ID and one last frame, that a cancel ends it, and that the stream
  stays within its caps.
- `scripts/bugs.sh` puts back bugs, each of which a test must catch, and
  those of the ring, `Watch` and the stream a fuzzer too. They include bugs from
  the grpcproc code this was ported from.
- Coverage is 100%, and mutation testing runs every week.

## Documentation

- The guide on braid.services:
  [inspecting nodes](https://braid.services/docs/inspect).
- [pkg.go.dev/braid.services/inspect](https://pkg.go.dev/braid.services/inspect):
  the API.
- [proto/braid/inspect/v1/inspect.proto](proto/braid/inspect/v1/inspect.proto)
  and [console.proto](proto/braid/inspect/v1/console.proto): the wire,
  each field with its contract.

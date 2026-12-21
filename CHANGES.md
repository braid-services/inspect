# Changes

Each release says what broke and how to move, what was added, and what was
fixed.

## v0.7.0 (2026-12-21)

`ConnectTo` now tells the console when the node stops or the caller
cancels the context. It ends the requests and closes its side of the
stream in both cases. Allow up to ten seconds for the console to
acknowledge the departure or close the stream.

The new `Console.Leave` RPC names the stream by its `Hello`, including
`Hello.stream`. A console can receive the notice before it reads that
`Hello`. Only expect a notice from a node that sets `Hello.leaves`.
Older consoles still work: the node tolerates an unimplemented RPC.
When regenerating the bindings, implement `Leave` or embed
`UnimplementedConsoleServer`; update any hand-written clients too.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/inspect@v0.7.0
```

## v0.6.0 (2026-12-16)

Upgrade consoles before nodes. `ListProcesses` now streams its results.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/inspect@v0.6.0
```

### Breaking

- `ListProcesses` is a stream of responses, where it was one page, and its
  request has no `after`: a client reads until the stream ends, and has every
  process then. On a console's stream the list is frames of its request's ID,
  then an End, which is OK once it is whole. Upgrade consoles before nodes.
  A console of before that lists the processes of a node of this release
  takes the first response for the whole answer, and the next frame for a
  breach of the protocol. A console of this release knows a node of before by
  its `Server.max_lists`, which is 0, and is not to ask it for a list.

### Added

- A list costs the node one reading of its processes, however many they are,
  and holds their IDs and one response, not a snapshot of them all. At
  100,000 processes it takes the node 0.08 s, where the 100 pages took 2.2 s.
  At 1,000 it takes 0.72 ms, where the page took 0.64 ms.
- `MaxLists` sets how many lists run at once, 4 by default, and `GetNode`
  and the Hello say how many (`Server.max_lists`).
- `ListProcesses` takes an `order`, and then sends the first of the processes
  by it, as many as its `limit`: those with the deepest mailbox, the oldest
  message queued, the longest time on a message, or the longest wait for an
  answer. The 50 deepest mailboxes of 100,000 processes take the node 13 ms
  if none hold mail, and 20 ms if all do, where the whole list takes 82 ms.
- `ListProcesses` takes `pids`, and then is of those processes alone, 1000 at
  most: 50 take the node 0.04 ms, however many it runs.
- `GetNode` takes `include_mailboxes`, and then says how the node's processes
  keep up with their mail: how many hold some, how much, and which has the
  most, which is nearest its limit and whose has waited longest
  (`NodeInfo.mailboxes`). It takes a node of 100,000 processes 5 ms.
- `Query` sends a process a message that only asks, and returns its answer. It
  is no action, so it is neither logged nor an event. `AllowQueries` says which
  messages, to the processes with which label; none by default. A process has
  one query at a time to answer, so a page that asks a stuck one does not fill
  its mailbox.
- `AllowCalls` allows a `Call` with the messages it names, of the processes
  with a label, where `AllowActions` also allows any other message, `Send` and
  `Exit`, of every process. `GetNode` and the Hello say what is allowed
  (`Server.calls`, `Server.queries`).
- A process is told who asked: what a `Query`, a `Send` or a `Call` brings it
  has the caller that an action is logged with in its metadata, under
  `CallerKey`.
- `ProcessInfo` shows the calls a process is waiting on, the 16 oldest
  (`calls`), and how many calls to it are not answered (`unanswered`).

### Fixed

- A query gives up its inspect slot before the next query of the same
  process takes its turn.
- A watch checks for cancellation between batches, even when it filters
  every event out. On shutdown it drains actions already running too.
- Clipped text fits in 1 KiB of valid UTF-8 without keeping a longer string
  alive. The 256 KiB limit on a list response counts its wire overhead.
- A console's Hello is subject to the 4 MiB frame limit and the 10s
  shutdown timeout.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. inspect's API and the messages of `braid.inspect.v1` are v0.4.0's:
a console reads nodes of v0.4.0 and v0.5.0 alike.

```sh
go get braid.services/inspect@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `inspect.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `inspect.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With inspect v0.4.0 and proc v0.5.0, a gRPC reflection client cannot
  resolve `inspect.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.0 (2026-12-10)

For braid.services/proc v0.4.1, whose wire is v0.4.0's: a cluster moves
to it all at once. inspect's API and `braid.inspect.v1` are v0.2.0's: a
console reads nodes of v0.2.0 and v0.4.0 alike. From this release,
inspect's minor version is proc's, and there is no v0.3.

```sh
go get braid.services/inspect@v0.4.0
```

### Breaking

- Requires braid.services/proc v0.4.1. proc v0.4.0 changed the wire: a
  node of proc v0.4 and one of an earlier release refuse each other's
  links. Stop the cluster and start it again on v0.4, or start v0.4
  nodes as a cluster of their own and move the work to it, as [proc's
  notes](https://github.com/braid-services/proc/blob/v0.4.0/CHANGES.md#v040-2026-12-10)
  say.

## v0.2.0 (2026-12-08)

The connector: a node connects out to a console that its network does
not let in, and serves its Inspector on that stream. Nothing breaks: a
node that does not call `ConnectTo` serves as with v0.1.0. It requires
proc v0.2.0.

```sh
go get braid.services/inspect@v0.2.0
```

### Added

- `ConnectTo(ctx, node, Console)`. The node opens a stream to the
  console, `braid.inspect.v1.Console.Connect`, sends a `Hello` naming
  itself, its cluster and what it serves, and answers the requests the
  console sends, each with an ID, with the same RPCs, limits and
  `AllowActions` as on its port. An action is logged under the caller
  the console names. When the stream ends, the node connects again after
  a wait drawn at random below a ceiling, 2s at first and doubling up to
  2 minutes. `ConnectTo` returns once its ctx is done or the node has
  stopped.
- `Console`: the console's target, the cluster the node says it is of,
  and the dial options, its credentials among them.
- The wire: [console.proto](proto/braid/inspect/v1/console.proto), the
  `Console` service and its frames, `ToNode` and `FromNode`. A stream
  runs 64 requests at once and sends no frame over 4 MiB; a node that
  stops ends its requests, then closes its side of the stream.

## v0.1.0 (2026-12-08)

The first release of `braid.services/inspect`: the Inspector of
braid.services/proc, a gRPC service each node serves for itself, with its
processes, links, members and events, and, where allowed, actions on its
processes.

It is pre-1.0: a minor release may break the API or the wire, and its
notes say how to move. It requires proc v0.2.0.

```sh
go get braid.services/inspect@v0.1.0
```

[pkg.go.dev/braid.services/inspect](https://pkg.go.dev/braid.services/inspect)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Moving from floatdrop/grpcproc v0.17.0

The package is `github.com/floatdrop/grpcproc/inspect` at v0.17.0, ported
with no forwarding between nodes, events that resume, and a bounded cost
on the node. To move:

- **Imports.** Import `braid.services/inspect` for
  `github.com/floatdrop/grpcproc/inspect`,
  `braid.services/inspect/proto/braid/inspect/v1` for its `inspectv1`, and
  braid.services/proc for grpcproc, whose own move its
  [notes](https://github.com/braid-services/proc/blob/v0.2.0/CHANGES.md)
  list.
- **Making one.** `inspect.New(node, opts...)` and `Server.Register(r)`
  become `in := inspect.New(opts...)`, its hooks in the node's
  `Config.Hooks` (`[]proc.Hooks{in.Hooks(), …}`), then
  `in.Register(r, node)` once the node exists. Serve it on a gRPC server
  and port of its own. `Close` goes: a watch ends once its node has
  stopped.
- **Nothing is forwarded.** `WithResolver`, `WithPeers` and every
  request's `node` field go. A client connects to the Inspector of each
  node it reads: each node publishes its Inspector's address in its
  membership metadata under `MetadataKey`, and `GetNode` lists every
  member with its metadata. A request for another node's process is
  InvalidArgument, naming the node to ask.
- **Actions are off by default.** `ReadOnly()` goes: `Send`, `Call` and
  `Exit` are PermissionDenied unless `AllowActions()` turns all three on.
  Each is logged on the node, with the caller that `WithCaller` reads from
  the request's context, or else the client's address, and is an event.
- **Watch resumes.** `WatchRequest.from` is a `Position`, the node's
  incarnation and a sequence, and the watch follows on from it. Events the
  node no longer holds, or of an earlier incarnation, come as a `Gap`, in
  place of `buffer` and `Event.missed`: the node keeps its latest events
  in one ring (`KeepEvents`, 4096 by default), not a buffer per watcher.
  `kinds` filters by kind. `GetNode` and `ListProcesses` return the
  position read before their snapshot, which a watch follows on from.
- **`Exit` refuses proc's own reasons** (`normal`, `shutdown`,
  `noconnection` and the rest), which say what proc saw, not what a
  client asked for, and one over 1 KiB; with none given it uses `killed`,
  as before.
- **Gone, with nothing in their place:** `SetLogLevel`, `Query` and
  `NoQueries`; `LookupName` and `ListNames`; the converters `Members`,
  `NodeInfo`, `ProcessInfo` and `Event`; `NodeInfo.advertise` and
  `metadata`, `Member.addr`, `ProcessInfo`'s `globals`, `wakeups` and
  `log_level`, and the link totals.
- **The wire** is `braid.inspect.v1`, not `grpcproc.inspect.v1`, and
  imports `braid.proc.v1`'s PID.

### Added

- `GetNode`'s `server`: the versions of inspect and proc the node was
  built with, whether actions are allowed, the events kept, and the caps.
- `ListProcesses` pages, by `after` and `limit`, and says whether `more`
  match.
- Bounds a client cannot lift (`MaxWatches`, 16, and `MaxInspects`, 8,
  at once; a page of 1000 processes; an inspect call's wait, 1s by
  default and 10s at most; a call's, 30s at most): one more watch or
  inspect call is ResourceExhausted.

### Fixed

- `Send` and `Exit` map proc's errors one by one, as `Call` does, not all
  to Unavailable: an action on a process that does not exist is
  NotFound, as a read is.
- Text that is not valid UTF-8, in a label, a reason, an error, a caller
  or an inspect map, is made valid, so the message carrying it marshals.

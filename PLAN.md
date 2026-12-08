# Plan: braid.services/inspect

The inspect package of floatdrop/grpcproc, ported to braid.services/proc:
a gRPC service, the Inspector, that each node serves for itself: its
processes, links, members and events, and, where allowed, actions on its
processes. The source is grpcproc's `inspect`, unchanged from v0.14.0 to
v0.17.0: 975 lines and 1415 of tests (30 tests), over
`grpcproc.inspect.v1` (366 lines of proto). The port is the minimal one:
no forwarding between nodes (D3), and of what a client far from the
cluster needs, only events that resume (D7) and a bounded cost on the node
(D11). v0.2.0 adds the connector, through which each node reaches a hosted
console (D14). grpcproc is frozen: no fixes land there.

Its main client will be a cluster management console that is not part of
braid.services. This module runs inside an application's nodes, so it
stays open, and what limits a console is enforced here, in code a
customer can read (D2).

This file lives at the repository's root until v0.2.0 is tagged, then is
deleted; git keeps it.

## Status

Drafted 2026-12-07. Phases 0 to 4 are done, against proc v0.1.2, then
moved to proc v0.2.0, whose `Hooks` is a struct of funcs. The release
v0.1.0, Phase 5, is under way: its notes are on main, then come the slow
checks and the tag.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/inspect`, package `inspect` at its root. The repository is github.com/braid-services/inspect, MIT, and braid.services serves the import path | The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | The node side is open; the console is not. Here: one node's snapshots, events and actions, the limits on them, and the connector through which a node reaches a hosted console (D14). Not here: anything across nodes (reading many, joining their answers, module views such as an election's leader), storage and history, users, roles and approvals, the UI, CLI and MCP server, and the console's end of the connector | The console is one client among others, and needs nothing from this repository but the wire, `braid.inspect.v1` |
| D3 | Each node's Inspector answers for its own node; nothing is forwarded. grpcproc forwarded every request for another node through the node a client reached, which relayed every peer's answers and watches (`server.go:465-484`). grpcprocctl's cluster view polled every member through it each second, so one production node carried every client's load. A peer took a forward for the entry node's own request, and ran a forwarded action as a local one, which no `Policy` judges | The dialer, `WithResolver`, `WithPeers` and the requests' `node` field go. Every RPC refuses a target on another node, naming the node to ask. A client connects to the node it acts on, whose interceptors see the client |
| D4 | A client inside the cluster's network, a console included, connects to each node's Inspector directly, and finds every node's from any one; a console outside it is reached by the nodes instead (D14). Each node puts its Inspector's address in its membership metadata, under a key inspect exports, and `GetNode` lists the members with their metadata. procetcd's `Register` takes that metadata with the node's address. A `Membership` that reports none, as proc's `StaticMembership`, leaves the addresses to the client's configuration | inspect does no discovery of its own, and proc's `Member` needs no address |
| D5 | Ported: the reads, the actions, `Watch` and the conversions, adapted to proc's API, with D9's fixes. The 18 of grpcproc's 30 tests that are not about forwarding, names, queries or link totals carry over as Phase 2's first. The wire is fresh, `braid.inspect.v1`, not compatible with grpcproc's, which no braid node speaks. Fields proc has no source for go: `NodeInfo.advertise` and `metadata`, `Member.addr`, and `ProcessInfo`'s `globals`, `wakeups` and `log_level`; so do link totals (After). `GetNode` also says what the node serves: the module's and proc's versions, whether actions are allowed, and the ring's size | `CHANGES.md` says how to move from grpcproc's inspect. A client tells what a node serves without parsing errors |
| D6 | Dependencies: the standard library, braid.services/proc, gRPC and protobuf; for the tests, proc's `proctest`. Not actor. The wire imports `braid.proc.v1` for the PID from a copy under `third_party`, as pubsub's does; `buf generate` makes the gRPC stubs too | What inspect needs of proc is changed there, not worked around here (D8) |
| D7 | Events come from proc's `Hooks`, set at `NewNode`: `in := inspect.New(opts...)`, `Config.Hooks: []proc.Hooks{in.Hooks(), …}`, then `in.Register(server, node)`. The hooks only append to one bounded ring per node, each event numbered by the node's incarnation and a sequence: constant time and never blocking, since `OnDeadLetter` for a peer's message runs under its link's lock. No event for each message sent or received. `Watch(from)` replays what the ring holds after `from`, then follows. A `from` the ring no longer holds, or of another incarnation, gets an explicit gap, as does a watcher the ring overtakes. The server filters by kind. `GetNode` and `ListProcesses` carry the sequence read before their snapshot, so a client that follows from it may see again what the snapshot shows, and misses nothing (D8) | A client keeps history with no gap it is not told of. grpcproc's buffer per watcher and its `missed` count go: a node's memory does not grow with its watchers. otel's hooks and inspect's sit side by side in `Config.Hooks` |
| D8 | proc gets, as pubsub's D6 and D7 were: <br>• a signal that its node stopped (`Node.Stopped`, proc's I40, closed once the first `Stop` has returned: after one that returned nil, no hook runs), so a watch ends with its node, having had its last event (the exits of the processes `Stop` ended included), and a gRPC server's `GracefulStop` is not held by watches that never end; grpcproc's watches ended when its event channel closed, which proc has no equivalent of <br>• a promise, named and guarded, that each hook D7 turns into an event runs once the node's snapshots show the change. `OnSpawn`'s doc says so. `OnExit` runs after the process has left the registry (`terminate`), with no doc or invariant saying so. proc's I39 now promises it of every hook D7 uses: spawn, exit, link and member <br>• `Inspect`'s map copied on the process's goroutine (proc's I41): a process may return its own state from `WithInspect`, which gRPC would otherwise marshal as the process changed it | A proc release before inspect v0.1.0. A hook proc cannot order so is named in inspect's docs as one a snapshot may not show yet |
| D9 | What reading the original found is fixed, each with a test: <br>• **errors** of `Send` and `Exit` map sentinel by sentinel, as `Call`'s do, not all to Unavailable; an action on a process that does not exist is NotFound, as reads are <br>• **every size and wait has a server bound**: a page holds 1000 processes at most, an inspect call waits 1s by default and 10s at most, a call 30s at most <br>• a handler that answers a nil of its answer's type answers an empty message, not a type error. An untyped nil has no type: proc's `Call` reports it as `ErrType` to every caller, and inspect as proc does <br>• enums convert by table, not arithmetic (proc's `LinkState` lost a value) <br>• `Exit` refuses proc's own reasons (`normal`, `shutdown`, `noconnection`, `noproc`, `goexit`, and the dead letters' `type`, `denied` and `mailbox full`), and one over 1 KiB, which the ring would keep: proc's `Exit` is never trapped and ends the process with the reason given, and actor restarts no transient child that ends `normal` or `shutdown`. With none given it uses inspect's own, `killed` | grpcproc's history of fixes is Phase 2's checklist |
| D10 | `Send`, `Call` and `Exit` are off until `AllowActions()` turns them on, all three together. Each action is logged on the node that runs it, with its caller, target, message type and result, and is an event in the ring. The caller is what an option reads from the ctx that the application's interceptors set (an mTLS name, a token's subject), or else the gRPC peer's address. inspect authenticates no one | A console reads a cluster whose owners allowed it nothing more. Rules by target and message type come after v0.1.0 |
| D11 | A node bounds what its Inspector costs it, whatever clients ask: the hooks run in constant time; there is one ring; watches have a cap, and so do inspect calls at once, since each takes a turn on a process's goroutine between its messages; pages and timeouts are capped. The README and examples serve the Inspector on a gRPC server of its own, on its own port, so it is firewalled and limited apart from proc's links | A client that asks too much is refused with ResourceExhausted rather than served at production traffic's expense |
| D12 | Verified on its own, without a model, as pubsub is: a test per behaviour; a fuzz target for the ring and `Watch` (appends, watchers, cursors, filters and restarts in any order: events in order, none twice, no gap unreported); `docs/INVARIANTS.md` with **Guards** and the proc invariants each promise **Builds on**; coverage at 100%; mutation testing in two passes; bugs put back (`scripts/bugs.sh`) | No `spec/`, no pure core. A model comes if a bug put back escapes the fuzzer |
| D13 | The first tag is v0.1.0, and requires proc v0.2.0: D8, and `Hooks` as a struct of funcs. inspect v0.2.0 adds D14 | Never tag a version not meant to exist, as the proxy keeps it |
| D14 | A node connects out to a hosted console and serves its own Inspector over that connection, since a cloud service cannot dial into a customer's network. `ConnectTo(endpoint, …)` opens one long-lived stream: the console sends requests on it, and the node answers them and streams the events asked for, with the same RPCs, limits and `AllowActions` as on its port. Each node connects for itself, never for others (D3), sends nothing unasked, and reconnects after a randomized backoff. gRPC serves no requests on a connection its client opened, so the tunnel is a protocol of its own in `braid.inspect.v1`: requests with an ID, and their answers and events on the same stream. An action's caller is logged as the console names it | In v0.2.0, not v0.1.0: the tunnel is the one new design, and v0.1.0's RPCs are shaped to travel in it unchanged. A hosted console needs no agent in the customer's network, only each node's way out to it, through a proxy if need be (gRPC dials through `HTTPS_PROXY`). The endpoint is anything that speaks the protocol: the paid console, or one the customer runs. A node trusts the console's word for who acts |
| D15 | Not in v0.1.0 (Q1, Q2, Q4): `Query` and log levels, as no braid module answers queries until groups or saga is ported, and a level handler is the application's; `LookupName` and `ListNames`, which need a `proc.Names` no braid module implements yet; each process's inspect map in `ListProcesses` | A client asks `GetProcess` for each map it needs, in parallel, under D11's cap. Each comes back with the strand or the need that brings it (After) |
| D16 | Inspect maps (Q3): a process's label names its kind, `<module>.<kind>`, as pubsub's `pubsub.topic`; a key keeps its meaning, a changed one taking a new key; values are as Go prints them. No reserved keys, no schema version. `docs/DESIGN.md`, Inspect maps, is the convention | actor's `supervisor` and leader's `leader relay` labels move in their next releases; it holds up no release of inspect |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

| # | Question | Default | Settled in |
|---|---|---|---|

None is open.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository
   `braid-services/inspect`.
2. `go.mod`: `module braid.services/inspect`, `go 1.27.1`; `doc.go`, the
   package clause and its doc.
3. `LICENSE` (MIT), pubsub's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: pubsub's working rules, with D2's boundary, D3's and D11's
   limits, and D12.
5. CI: gofmt, vet, lint, tests, `buf lint` and stale generated code.
6. braid.services serves `braid.services/inspect` (D1).

Done when: CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/inspect@main` resolves from a
module outside the repository.

## Phase 1: proc

D8's stop signal and hook order, each with its invariant and a guard, in
a proc release.

Done when: the release is out.

## Phase 2: the port

- The wire, `braid.inspect.v1` (D5), and the server: `GetNode`,
  `ListProcesses`, `GetProcess`, `Watch` over the ring (D7), and
  `Send`, `Call` and `Exit` behind `AllowActions` (D10), within D11's
  limits.
- D4's metadata key.
- Each RPC's request and answer shaped to travel in D14's tunnel
  unchanged: no gRPC metadata or headers that the tunnel would have to
  carry.
- grpcproc's 18 tests, carried over; a test for each of D9's fixes.
- Q1, Q2 and Q4 settled.

Done when: every behaviour of the original that D5 keeps has a test,
coverage is 100% in CI, and a test client does the following against a
three-node `proctest` cluster:
- finds every node's Inspector from one (D4) and reads each;
- follows one node's events across a restart of its watch, with no gap;
- is refused an action until it is allowed, then finds the action in the
  log and the events of the node that ran it.

## Phase 3: verification

D12's fuzz target in CI's corpus, and nightly. `scripts/bugs.sh` puts each
bug back in turn, and a test or the fuzzer must find it:
- `cursorOffByOne`: `Watch(from)` replays the event at `from` again;
- `silentGap`: a `from` older than the ring follows from the oldest held;
- `snapshotFirst`: a snapshot is taken before its sequence is read;
- `blockingHook`: a hook waits for a slow watcher;
- `actionsByDefault`: an action runs without `AllowActions`;
- `remoteTarget`: an action on another node's process goes over proc's
  link;
- `unboundedList`: `ListProcesses` ignores its limit;
- `uncappedInspects`: inspect calls at once exceed the cap.

`docs/INVARIANTS.md` and `scripts/invariants.sh`; mutation testing weekly.

Done when: the fuzzer runs a night clean, every bug is caught, and
neither mutation pass leaves a survivor unexplained.

## Phase 4: documentation

- The README: serving the Inspector on its own port, finding every node's
  Inspector, what each RPC answers, events and resuming, actions and their
  log, the cost on a node.
- The package doc.
- `docs/DESIGN.md`: D2's boundary, why nothing is forwarded (D3), events
  from hooks into a ring (D7), the actions (D10), the bounds (D11).
  Q3 settled.
- The site's page for the module, under Running a cluster.

Done when: each claim of the README, the package doc and `docs/DESIGN.md`
has been checked against the code.

## Phase 5: release v0.1.0

`RELEASING.md`, as pubsub's, with the nightly fuzz and the bugs put back
among the slow checks. `CHANGES.md` for v0.1.0: how to move from
grpcproc's `inspect`. v0.1.0 is tagged when:
- no question is left open;
- every check passes on the commit tagged.

The site's prerelease note goes.

## Phase 6: the connector, v0.2.0

- The tunnel (D14) in `braid.inspect.v1`: a hello naming the node, its
  versions and its cluster; requests with an ID, each one's answer or
  events, and a request's cancel.
- `ConnectTo(endpoint, …)`, with the endpoint's credentials, keepalive and
  reconnection after a randomized backoff.
- A console's end in the tests only, as a fake: this repository ships
  none.
- A fuzz target for the tunnel: frames from the console in any order and
  of any content leave the node within D11's limits, and never answer one
  request with another's ID.
- Bugs put back: `crossedAnswers` (an answer goes out with another
  request's ID), `cancelIgnored` (a cancelled `Watch` keeps streaming),
  `lockstepReconnect` (every node reconnects at the same moment).
- The README, `docs/DESIGN.md` and the site's page: reaching a hosted
  console, through a proxy too.

Done when: a fake console reaches a three-node `proctest` cluster only
through connections the nodes opened. It must:
- read each node;
- follow one node's events across a reconnect, with no gap;
- be refused an action until it is allowed, then find the action in that
  node's log under the caller it named.

After a restart of the fake console, the nodes reconnect at spread-out
moments.

v0.2.0 is tagged when every check passes on the commit tagged, and what
cites this file stands without it, since it is deleted at the tag.

## After

- Action rules by target and message type (D10).
- Each process's inspect map in `ListProcesses` (Q4); link totals by
  member metadata, if a node's links are too many to send.
- `Query` and log levels, if a module needs them (Q1); names (Q2).
- In leader, for a console's view of an election: its map with the vote,
  the voters and the quorum.

# Invariants

What `inspect` promises, a section each, as the code keeps it now. Each
says where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzWatch** names the promise its checker reports
broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-08, each run with `go test -race` over the
package and undone. A break named in `scripts/bugs.sh` is put back by it,
which runs the package's tests once: a test that hangs ends the run in
synctest's deadlock panic, so the tests named are those that failed up to
it. Those of the ring and Watch, FuzzWatch must find too
(`scripts/bugs.sh fuzz`).

- [I01](#i01-a-watch-sends-each-event-once-in-order): A watch sends each event once, in order
- [I02](#i02-a-watch-skips-no-event-it-does-not-say-it-skips): A watch skips no event it does not say it skips
- [I03](#i03-a-watch-from-another-incarnation-begins-with-a-gap): A watch from another incarnation begins with a gap
- [I04](#i04-a-watch-sends-the-kinds-asked-for-alone): A watch sends the kinds asked for alone
- [I05](#i05-a-snapshots-position-is-read-before-it): A snapshot's position is read before it
- [I06](#i06-a-hook-never-waits-for-a-watcher): A hook never waits for a watcher
- [I07](#i07-a-watch-ends-once-its-node-has-stopped-after-its-last-event): A watch ends once its node has stopped, after its last event
- [I08](#i08-no-action-without-allowactions): No action without AllowActions
- [I09](#i09-each-action-is-logged-on-its-node-and-is-an-event): Each action is logged on its node, and is an event
- [I10](#i10-a-process-of-another-node-is-refused-not-forwarded): A process of another node is refused, not forwarded
- [I11](#i11-an-exit-gives-none-of-procs-reasons): An Exit gives none of proc's reasons
- [I12](#i12-what-a-client-asks-is-bounded): What a client asks is bounded
- [I13](#i13-an-actions-error-says-what-happened): An action's error says what happened
- [I14](#i14-text-on-the-wire-is-valid-utf-8): Text on the wire is valid UTF-8

## I01 A watch sends each event once, in order

A watch sends the node's events in the order of their sequence, each at
most once, from the one after the client's position.

- **Enforced by:** the ring numbers each event under its lock as it adds
  it (`ring.add`); `Watch` keeps the last sequence it has seen and asks
  the ring only for what comes after it (`ring.after`)
- **Guards:** TestWatchFrom, TestWatchResumesWithoutGap, FuzzWatch
- **FuzzWatch:** InOrder
- **Broken on purpose:** `cursorOffByOne`, a watch from a position sending
  the event at it again: TestWatchFrom, TestWatchResumesWithoutGap;
  FuzzWatch (InOrder, or GapHonest when the event at the position is no
  longer held and the watch says it skipped it).

## I02 A watch skips no event it does not say it skips

A watch whose next event the node no longer holds, as it began or because
the ring overtook it, sends a `Gap` naming where it follows on from before
any later event: every event it skips of the kinds asked for is in a gap.

- **Enforced by:** `Watch` compares its position with the oldest the ring
  holds, which `ring.after` returns with the events, in one critical
  section
- **Guards:** TestWatchFrom, FuzzWatch
- **FuzzWatch:** NoneMissed, GapHonest
- **Broken on purpose:** `silentGap`, the gap not sent: TestWatchFrom;
  FuzzWatch (NoneMissed).

## I03 A watch from another incarnation begins with a gap

A watch from a position of another incarnation of the node, one before a
restart, begins with a `Gap` to the oldest event it holds of this one:
the client's state is the old node's.

- **Enforced by:** `Watch` compares the position's incarnation with the
  node's
- **Guards:** TestWatchFrom, FuzzWatch
- **FuzzWatch:** GapFirst
- **Broken on purpose:** `incarnationIgnored`, the position taken as this
  incarnation's: TestWatchFrom; FuzzWatch (GapFirst).

## I04 A watch sends the kinds asked for alone

A watch that names kinds sends events of those kinds only, and counts the
others as seen.

- **Enforced by:** `Watch` filters each event by its kind, which the ring
  keeps with it
- **Guards:** TestActionsAllowedPerNode, TestActionsAudited,
  TestEveryNodeFoundFromOne, TestWatchKinds, FuzzWatch
- **FuzzWatch:** Kinds
- **Broken on purpose:** `kindsIgnored`: TestActionsAllowedPerNode,
  TestActionsAudited, TestEveryNodeFoundFromOne, TestWatchKinds;
  FuzzWatch (Kinds).

## I05 A snapshot's position is read before it

The position `GetNode` and `ListProcesses` answer with is the node's last
event before their snapshot: a watch from it hears of every change the
snapshot does not show, and perhaps of some it does.

- **Enforced by:** each reads the position first (`Inspector.position`),
  then the snapshot
- **Builds on:** proc's I39 (a hook runs once the snapshots show what it
  reports)
- **Guards:** TestSnapshotPosition
- **Broken on purpose:** `snapshotFirst`, `ListProcesses` reading the
  position after its snapshot: TestSnapshotPosition.

## I06 A hook never waits for a watcher

The hooks add to the ring in constant time, whatever the watches do: a
watch that sends nothing holds up no spawn, exit or dead letter.

- **Enforced by:** `ring.add` overwrites the oldest event, and wakes the
  watches by closing a channel it then replaces, which waits for no one
- **Guards:** TestHooksDoNotWaitForWatchers, TestRingAfter, TestSendAndExit
- **Broken on purpose:** `blockingHook`, `ring.add` handing a token to a
  watch: TestHooksDoNotWaitForWatchers, TestRingAfter, TestSendAndExit,
  each run alone, in synctest's deadlock panic.

## I07 A watch ends once its node has stopped, after its last event

A watch ends with Unavailable once the node has stopped, having sent the
events the ring held then; after a `Stop` that returned nil, those are
all the node's, the exits of the processes it stopped included.

- **Enforced by:** `Watch` sends what the ring holds once `Node.Stopped`
  closes, then returns
- **Builds on:** proc's I40 (Stopped closes once the first Stop has
  returned), I11 (no hook after a Stop that returned nil)
- **Guards:** TestWatchEndsWhenNodeStops, FuzzWatch
- **FuzzWatch:** EndsWithNode
- **Broken on purpose:** `outlivesNode`, the watch blind to the node
  stopping: TestWatchEndsWhenNodeStops, in synctest's deadlock panic;
  FuzzWatch (EndsWithNode).

## I08 No action without AllowActions

`Send`, `Call` and `Exit` are PermissionDenied, and do nothing, on an
Inspector made without `AllowActions`.

- **Enforced by:** `Inspector.target`, which every action calls first
- **Guards:** TestActionsAllowedPerNode, TestActionsNotAllowed
- **Broken on purpose:** `actionsByDefault`: TestActionsAllowedPerNode,
  TestActionsNotAllowed.

## I09 Each action is logged on its node, and is an event

Each `Send`, `Call` and `Exit` that reaches proc is logged on the node
that runs it, with its caller, target, message type, reason and result,
and is an `Action` event with the same.

- **Enforced by:** `Inspector.act`, which runs every action
- **Guards:** TestActionsAllowedPerNode, TestActionsAudited
- **Broken on purpose:** `actionUnrecorded`, no event: and
  `actionUnlogged`, no log line: each failed TestActionsAllowedPerNode,
  TestActionsAudited.

## I10 A process of another node is refused, not forwarded

A target that is a PID of another node is InvalidArgument, naming the
node whose Inspector answers for it; a name is looked up in this node's
registry alone. Nothing goes to another node.

- **Enforced by:** `local`, which every RPC with a target calls
- **Guards:** TestRemoteTargetRefused
- **Broken on purpose:** `remoteTarget`, another node's PID looked up
  here: TestRemoteTargetRefused.

## I11 An Exit gives none of proc's reasons

An `Exit` with one of proc's own reasons is InvalidArgument, and the
process does not exit; one with none exits it `killed`.

- **Enforced by:** `Exit` checks the reason against `reserved`
- **Guards:** TestExitReasons
- **Broken on purpose:** `reservedReasons`: TestExitReasons.

## I12 What a client asks is bounded

However a client asks, a page holds at most 1000 processes; at most
`MaxWatches` watches and `MaxInspects` inspect calls run at once, one
more being ResourceExhausted; an inspect call waits 10s at most, a call
30s at most; an Exit's reason over 1 KiB is refused, and the caller's
name and an error's text are cut to it.

- **Enforced by:** `ListProcesses`' limit, the semaphores `watches` and
  `inspects`, the timeouts of `GetProcess` and `Call`, `Exit`'s check
  and `clip`
- **Guards:** TestCall, TestClip, TestExitReasons, TestGetProcess,
  TestInspectsCapped, TestListProcessesPages, TestWatchesCapped
- **Broken on purpose:** `unboundedList`: TestListProcessesPages.
  `uncappedInspects`: TestInspectsCapped. `uncappedWatches`:
  TestWatchesCapped. `callUnbounded`: TestCall, its call waiting until
  gRPC's transport gave up. `longReasons`: TestExitReasons. The inspect
  wait uncapped: TestGetProcess. `clip` not cutting: TestClip.

## I13 An action's error says what happened

An action that fails reads as what proc said: NotFound for a process
that is gone, InvalidArgument for a type it does not take, ResourceExhausted
for a full mailbox, the context's code for a deadline or a cancel,
Internal for an answer that does not encode, and Unknown, with the
handler's own text, for an answer that is an error, whatever that text.

- **Enforced by:** `actionStatus`, which looks at a handler's error first,
  since proc's `RemoteError` matches any sentinel by its text
- **Guards:** TestActionStatus, TestCall
- **Broken on purpose:** `sentinelFirst`, a handler's error read as the
  sentinel its text names: TestActionStatus, TestCall.

## I14 Text on the wire is valid UTF-8

A label, a reason, an error's text, a caller's name and a process's
inspect map go on the wire as valid UTF-8, the bytes that are not
replaced, so no event or answer fails to encode.

- **Enforced by:** `text`, `textMap` and `clip`, wherever text that proc
  does not keep valid goes into a message
- **Guards:** TestErrText, TestTextMap, TestWatchEvents
- **Broken on purpose:** `rawText`, `text` passing its string as it is:
  TestErrText, TestTextMap, TestWatchEvents.

## What this map leaves open

- A watch that, once `Node.Stopped` has closed, returns before sending
  what the ring holds differs from `Watch` only when the last events and
  the close come while it waits, before it runs: no test makes that
  happen at will, and the stress run may.
- `ListProcesses` takes proc's snapshot of every process, whatever its
  page holds: the page bounds the answer, not the work.

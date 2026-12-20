# Invariants

What `inspect` promises, a section each, as the code keeps it now. Each
says where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzWatch** and **FuzzTunnel** name the promise
their checker reports broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-08, each run with `go test -race` over the
package and undone. A break named in `scripts/bugs.sh` is put back by it,
which runs the package's tests once: a test that hangs ends the run in
synctest's deadlock panic, so the tests named are those that failed up to
it. Those of the ring and Watch, FuzzWatch must find too, and those of the
stream FuzzTunnel (`scripts/bugs.sh fuzz`). The breaks of I15 to I19, and
the tests of a console's stream under the others, were run a test at a
time, each with a 2-minute timeout.

- [I01](#i01-a-watch-sends-each-event-once-in-order): A watch sends each event once, in order
- [I02](#i02-a-watch-skips-no-event-it-does-not-say-it-skips): A watch skips no event it does not say it skips
- [I03](#i03-a-watch-from-another-incarnation-begins-with-a-gap): A watch from another incarnation begins with a gap
- [I04](#i04-a-watch-sends-the-kinds-asked-for-alone): A watch sends the kinds asked for alone
- [I05](#i05-a-snapshots-position-is-read-before-it): A snapshot's position is read before it
- [I06](#i06-a-hook-never-waits-for-a-watcher): A hook never waits for a watcher
- [I07](#i07-a-watch-ends-once-its-node-has-stopped-after-its-last-event): A watch ends once its node has stopped, after its last event
- [I08](#i08-no-action-that-the-node-does-not-allow): No action that the node does not allow
- [I09](#i09-each-action-is-logged-on-its-node-and-is-an-event): Each action is logged on its node, and is an event
- [I10](#i10-a-process-of-another-node-is-refused-not-forwarded): A process of another node is refused, not forwarded
- [I11](#i11-an-exit-gives-none-of-procs-reasons): An Exit gives none of proc's reasons
- [I12](#i12-what-a-client-asks-is-bounded): What a client asks is bounded
- [I13](#i13-an-actions-error-says-what-happened): An action's error says what happened
- [I14](#i14-text-on-the-wire-is-valid-utf-8): Text on the wire is valid UTF-8
- [I15](#i15-a-node-serves-a-console-on-a-stream-it-opens-for-itself-alone): A node serves a console on a stream it opens, for itself alone
- [I16](#i16-each-request-has-one-last-frame-of-its-id): Each request has one last frame of its ID
- [I17](#i17-what-a-consoles-stream-costs-is-bounded): What a console's stream costs is bounded
- [I18](#i18-a-node-that-stops-ends-its-requests-then-its-side-of-the-stream): A node that stops ends its requests, then its side of the stream
- [I19](#i19-a-node-connects-again-after-a-randomized-wait-until-told-to-stop): A node connects again after a randomized wait, until told to stop
- [I20](#i20-a-list-is-whole-or-ends-with-an-error): A list is whole, or ends with an error
- [I21](#i21-a-query-is-allowed-by-its-message-and-a-process-has-one-at-a-time): A query is allowed by its message, and a process has one at a time
- [I22](#i22-a-process-is-told-who-asked): A process is told who asked

## I01 A watch sends each event once, in order

A watch sends the node's events in the order of their sequence, each at
most once, from the one after the client's position.

- **Enforced by:** the ring numbers each event under its lock as it adds
  it (`ring.add`); `Watch` keeps the last sequence it has seen and asks
  the ring only for what comes after it (`ring.after`)
- **Guards:** TestConsoleWatchResumesAcrossReconnect, TestWatchFrom,
  TestWatchResumesWithoutGap, FuzzWatch
- **FuzzWatch:** InOrder
- **Broken on purpose:** `cursorOffByOne`, a watch from a position sending
  the event at it again: TestConsoleWatchResumesAcrossReconnect,
  TestWatchFrom, TestWatchResumesWithoutGap;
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
others as seen. It checks for cancellation between batches, even when it
filters out every event.

- **Enforced by:** `Watch` looks up each event in a set of known kinds and
  checks its context before each read of the ring
- **Guards:** TestActionsAllowedPerNode, TestActionsAudited,
  TestEveryNodeFoundFromOne, TestWatchCancelsBetweenBatches, TestWatchKinds,
  FuzzWatch
- **FuzzWatch:** Kinds
- **Broken on purpose:** `kindsIgnored`: TestActionsAllowedPerNode,
  TestActionsAudited, TestEveryNodeFoundFromOne, TestWatchKinds;
  FuzzWatch (Kinds).

## I05 A snapshot's position is read before it

The position `GetNode` and the first response of `ListProcesses` hold is
the node's last event before their snapshot: a watch from it hears of every
change the snapshot does not show, and perhaps of some it does.

- **Enforced by:** each reads the position first (`Inspector.position`),
  then the snapshot, or the first process
- **Builds on:** proc's I39 (a hook runs once the snapshots show what it
  reports)
- **Guards:** TestListsWhileTheNodeRuns, TestSnapshotPosition
- **Broken on purpose:** `snapshotFirst`, `ListProcesses` reading the
  position once its range has begun: TestSnapshotPosition.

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

A watch ends with Unavailable once the node has stopped and the actions
already running have ended. It drains the ring, including those actions
and, after a `Stop` that returned nil, the exits of the processes it stopped.

- **Enforced by:** `ring.beginAction` admits no action once `Node.Stopped`
  closes. From then on, `Watch` ends only when `ring.after` finds neither
  an event to send nor an action still running
- **Builds on:** proc's I40 (Stopped closes once the first Stop has
  returned), I11 (no hook after a Stop that returned nil)
- **Guards:** TestActionAfterStop, TestWatchDrainsActions,
  TestWatchEndsWhenNodeStops, FuzzWatch
- **FuzzWatch:** EndsWithNode
- **Broken on purpose:** `outlivesNode`, the watch blind to the node
  stopping: TestWatchEndsWhenNodeStops, in synctest's deadlock panic;
  FuzzWatch (EndsWithNode).

## I08 No action that the node does not allow

`Send`, `Call` and `Exit` are PermissionDenied, and do nothing, on an
Inspector made without `AllowActions`, but for a `Call` that `AllowCalls`
allows: with one of its messages, of a process with its label. Nothing else
is allowed by it. `GetNode` and the Hello say which calls and queries are.

- **Enforced by:** `Inspector.target`, which `Send` and `Exit` call first;
  `Call`, which looks the process's label and the message's type up in
  `grants` before it decodes the message; `allowedTo`
- **Guards:** TestActionsAllowedPerNode, TestActionsNotAllowed,
  TestAllowCalls, TestAllowedSaid, TestConsoleActionsAllowedPerNode
- **Broken on purpose:** `actionsByDefault`: TestActionsAllowedPerNode,
  TestActionsNotAllowed, TestAllowCalls, TestConsoleActionsAllowedPerNode.
  `callsOfAnyLabel` and `callsOfAnyMessage`: TestAllowCalls, TestQuery.
  `callsAllowActions`, a `Send` and an `Exit` allowed as well:
  TestAllowCalls. `queriesSaidAsCalls`: TestAllowedSaid.

## I09 Each action is logged on its node, and is an event

Each `Send`, `Call` and `Exit` that reaches proc is logged on the node
that runs it, with its caller, target, message type, reason and result,
and is an `Action` event with the same.

- **Enforced by:** `Inspector.act`, which runs every action
- **Guards:** TestActionsAllowedPerNode, TestActionsAudited,
  TestAllowCalls, TestConsoleActionsAllowedPerNode, TestWatchDrainsActions
- **Broken on purpose:** `actionUnrecorded`, no event: and
  `actionUnlogged`, no log line: each failed TestActionsAllowedPerNode,
  TestActionsAudited, TestAllowCalls, TestConsoleActionsAllowedPerNode.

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

However a client asks, a response of a list has at most 1000 processes,
and 256 KiB unless one process alone takes more, and the node holds no
other process for the list, only their IDs, or for a sorted list as
many as its limit, which is 1000 at most. A list that names its PIDs
names 1000 at most, and the node reads no other process for it. It
looks at all its mailboxes for one `GetNode` at a time. At most
`MaxWatches` watches, `MaxInspects` inspect calls and queries, and
`MaxLists` lists run at once, one more being ResourceExhausted. So are one
more than `MaxInspects` queries that wait for their process to answer
another, which the first count leaves out, and a query of one more than 64
processes with one to answer, whoever waits. An inspect call or a query waits
10s at most, a call 30s at most; an Exit's reason over
1 KiB is refused, and the caller's name and an error's text are cut to it.

- **Enforced by:** `chunks`' bounds on a response, `list`'s on the limit
  of a sorted list, and the range of each over `Node.All`; the
  semaphores `looks`, `watches`, `inspects` and `lists`, `questions.join`,
  `inspectWait`, the
  timeout of `Call`, `Exit`'s check and `clip`
- **Guards:** TestCall, TestClip, TestExitReasons, TestGetProcess,
  TestInspectsCapped, TestListOfPIDsReadsNoOther,
  TestListProcessesChunkBytes, TestListProcessesChunks,
  TestListProcessesWireSize, TestListsOfPIDs,
  TestListsWhileTheNodeRuns, TestOneLookAtMailboxes, TestQueriesCapped,
  TestQueriesOfAStuckProcess, TestQueriesUnansweredCapped, TestQueryHandoff,
  TestSortedLists, TestSortedListsBounded, TestWatchCancelsBetweenBatches,
  TestWatchesCapped
- **Broken on purpose:** `unboundedList`: TestListProcessesChunks.
  `sortedUnbounded`, a sorted list of any limit: TestSortedListsBounded.
  `looksAtOnce`: TestOneLookAtMailboxes. `pidsUnbounded`: TestListsOfPIDs.
  `pidsAmongAll`, every process read for those named:
  TestListOfPIDsReadsNoOther. `unboundedBytes`:
  TestListProcessesChunkBytes, TestListProcessesWireSize. `listHeld`, every process read as the list
  begins: and `uncappedLists`: TestListsWhileTheNodeRuns.
  `uncappedInspects`: TestInspectsCapped, TestQueriesCapped.
  `waitersCapped`, a query that waits for its turn counted among those that
  run: and `waitersUncapped`, however many wait: and `waitersKept`, one
  counted once it waits no more: each failed TestQueriesCapped.
  `questionsUncapped`: TestQueriesUnansweredCapped.
  `inspectsWaitLong`: TestGetProcess, TestQueriesOfAStuckProcess.
  `uncappedWatches`: TestWatchesCapped. `callUnbounded`: TestCall, its call
  still waiting after a minute. `longReasons`: TestExitReasons. `clip` not
  cutting: TestClip.

## I13 An action's error says what happened

An action, or a query, that fails reads as what proc said: NotFound for a process
that is gone, InvalidArgument for a type it does not take, ResourceExhausted
for a full mailbox, the context's code for a deadline or a cancel,
Internal for an answer that does not encode, and Unknown, with the
handler's own text, for an answer that is an error, whatever that text.

- **Enforced by:** `actionStatus`, which looks at a handler's error first,
  since proc's `RemoteError` matches any sentinel by its text
- **Guards:** TestActionStatus, TestCall, TestQuery
- **Broken on purpose:** `sentinelFirst`, a handler's error read as the
  sentinel its text names: TestActionStatus, TestCall,
  TestConsoleRequestsEnd, TestQuery.

## I14 Text on the wire is valid UTF-8

A label, a reason, an error's text, a caller's name, the name and the
node that a process calls, and a process's inspect map go on the wire
as valid UTF-8, the bytes that are not replaced, so no event or answer
fails to encode.

- **Enforced by:** `text`, `textMap` and `clip`, wherever text that proc
  does not keep valid goes into a message
- **Guards:** TestCallNames, TestConsoleRequestsEnd, TestErrText,
  TestTextMap, TestWatchEvents
- **Broken on purpose:** `rawText`, `text` passing its string as it is:
  TestConsoleRequestsEnd, TestErrText, TestTextMap, TestWatchEvents.
  `rawCallName` and `rawCallNode`: TestCallNames.

## I15 A node serves a console on a stream it opens, for itself alone

A node connected to a console by `ConnectTo` opens the stream itself,
sends first its `Hello`, naming itself, its cluster, what it serves and
the stream, by a number drawn at random for it, and serves on the stream
its own Inspector alone: the requests of its
port, with the same limits and permissions, each action logged under the
caller the console names, or the console's target if it names none.

- **Enforced by:** `serve`, which sends the Hello before it reads, and
  draws its number;
  `take` and `handler`, which run each request with the Inspector's own
  methods, the caller the console names in its context (`callerOf`)
- **Guards:** TestConsoleActionsAllowedPerNode, TestConsoleReadsEachNode,
  TestConsoleWatchResumesAcrossReconnect, TestTunnelHelloNotTaken,
  FuzzTunnel
- **FuzzTunnel:** Hello
- **Broken on purpose:** `helloMissing`, no Hello sent:
  TestConsoleActionsAllowedPerNode, TestConsoleReadsEachNode,
  TestConsoleWatchResumesAcrossReconnect, TestTunnelHelloNotTaken in
  synctest's deadlock panic, and seven other tests of the stream;
  FuzzTunnel (Hello). `callerIgnored`, the caller the console names
  ignored: TestConsoleActionsAllowedPerNode. `streamNumberFixed`, each
  stream of a node with the same number:
  TestConsoleWatchResumesAcrossReconnect.

## I16 Each request has one last frame of its ID

Each frame the node sends for a request has the request's ID. Each
request it takes has one last frame, its answer or an End, always an End
for a list or a watch, after which the node sends no other of that ID for
it, unless the stream ends first.
A cancel ends the request it names, which still sends its last frame:
once the node has taken the cancel, a watch or a list sends no other first
but the one it may be sending, however much it has left to send.
A request with the ID of one running ends the stream, InvalidArgument,
unless the node has stopped (I18).

- **Enforced by:** `take`, which keeps the requests running by ID;
  `finish`, which takes an ID out of those running and sends its last
  frame under the send lock, so that no request of that ID taken after
  sends first; `streamed`, by which a watch or a list sends with its own
  ID, and, holding the send lock, nothing once its request is cancelled
- **Guards:** TestConsoleDuplicateIDEndsStream, TestConsoleRequestsCapped,
  TestConsoleRequestsEnd, TestTunnelCancelStopsList,
  TestTunnelCancelStopsWatch, FuzzTunnel
- **FuzzTunnel:** Answered, Ended, Cancelled, Duplicate
- **Broken on purpose:** `crossedAnswers`, a watch's or a list's frames
  sent with the ID of the request taken last: FuzzTunnel (Answered).
  `cancelIgnored`: TestConsoleRequestsEnd, TestConsoleRequestsCapped,
  TestTunnelCancelStopsList, TestTunnelCancelStopsWatch; FuzzTunnel
  (Cancelled). `duplicateTaken`, a request with a running request's ID
  run: TestConsoleDuplicateIDEndsStream; FuzzTunnel, in a nil dereference
  as the second of the two ends. `cancelUnchecked`, a send blind to its
  cancel: TestTunnelCancelStopsList, TestTunnelCancelStopsWatch.

## I17 What a console's stream costs is bounded

A stream runs at most 64 requests at once, one more being
ResourceExhausted; its watches, inspect calls and lists count against the
Inspector's `MaxWatches`, `MaxInspects` and `MaxLists`, and are released as
they end.
No frame the node sends is over 4 MiB, and one of 4 MiB goes as it is:
an answer over it is ResourceExhausted in its place, and a watch or a list
ends so. A Hello over the limit ends the stream without sending a frame.

- **Enforced by:** `take`'s count of the requests running; the Inspector's
  semaphores, which its methods take on either transport; `sendLocked`'s
  size check
- **Builds on:** I12
- **Guards:** TestConsoleFramesTooLarge, TestConsoleRequestsCapped,
  TestFinishedRequestLetGo, TestTunnelFrameLimit, TestTunnelHelloBounds,
  FuzzTunnel
- **FuzzTunnel:** Bounded, Released
- **Broken on purpose:** `uncappedRequests`: TestConsoleRequestsCapped;
  FuzzTunnel (Bounded). `framesUnchecked`, no size check:
  TestConsoleFramesTooLarge. `frameBoundary`, a frame of 4 MiB refused:
  TestTunnelFrameLimit. A request's context kept once it ended, until the
  stream does: TestFinishedRequestLetGo.

## I18 A node that stops ends its requests, then its side of the stream

Once its node has stopped, a node runs no request it reads, whatever its
ID. It tells the console it leaves (`Leave`, with the Hello of the
stream, which says that it does), and ends each request it runs, a watch
after its last event, sends the last frame of each, then closes its side
of the stream, and sends nothing more. If the stream has not ended 10s
after the node stopped, the node ends it, whatever its requests are doing
and whether or not the console answered the `Leave`, and once the console
has closed it with OK the node waits for no answer. Once `ConnectTo`'s ctx is
done, it does the same, but cancels each request it runs: the console
sees the stream closed, not cut, or cut after a `Leave`. A node sends no
`Leave` before it has stopped or its ctx is done, nor before its Hello is
sent, nor when its Hello was not sent or it has seen its stream cut.

- **Enforced by:** `take`, which drops a request read once the node has
  stopped or the ctx is done before it judges a running ID a duplicate,
  a cancel still ending the request it names; `serve`'s drain, which
  cancels the requests running once the ctx is done, waits for the
  Hello, requests running and refusals being sent, past a barrier on the
  lock `take` counts them under, then closes its side under the send
  lock, which gRPC does after the frames it holds, its timer started as
  the node stopped or the ctx ended, and which calls `Leave` meanwhile,
  once the Hello is sent and if the stream was not cut by then, with a
  deadline of its own as long, cancelled if the console closes the stream
  with OK first; `connect`, which opens the stream on a context the ctx does not
  end
- **Builds on:** I07; proc's I40 (Stopped closes once the first Stop has
  returned)
- **Guards:** TestConsoleStreamClosedOnQuit, TestConsoleStreamEndsWithNode,
  TestTunnelCutNotLeft, TestTunnelEndsOnceNodeStopped,
  TestTunnelHelloBounds, TestTunnelLeaveMoot, TestTunnelLeaves,
  TestTunnelOnceNodeStopped, TestTunnelOnceQuit, FuzzTunnel
- **FuzzTunnel:** Closed, Left
- **Broken on purpose:** `closeEarly`, the side closed before the
  requests end: TestConsoleStreamEndsWithNode, and
  TestTunnelEndsOnceNodeStopped and TestTunnelOnceNodeStopped, which
  hang; FuzzTunnel (Closed or Ended) in most runs, as the close and the
  watch's last frame race. `takenOnceStopped`, `take`'s check of the
  stop removed, so a request read once the node has stopped runs:
  TestTunnelOnceNodeStopped, which hangs; FuzzTunnel (Closed).
  `closedRunning`, the side closed as the stream opens: FuzzTunnel
  (Closed), and every other test of the stream but three.
  `neverClosed`, the side left open: TestConnectToReturns,
  TestTunnelOnceNodeStopped; FuzzTunnel (Closed). `cancelInsteadOfClose`,
  the stream cancelled where its side is closed, which loses the frames
  gRPC holds: TestTunnelOnceNodeStopped. I07's `outlivesNode`:
  TestConsoleStreamEndsWithNode, TestTunnelOnceNodeStopped; FuzzTunnel
  (Closed). `deadlineAfterClose`, the 10s counted from the close, which
  a request stuck sending never lets come: TestTunnelEndsOnceNodeStopped.
  `duplicateWhileClosing`, the ID looked at before the stop:
  TestTunnelOnceNodeStopped. `quitCuts`, the stream opened on the ctx,
  which cuts it as the ctx ends: TestConsoleStreamClosedOnQuit.
  `quitUnheard`, the drain blind to the ctx: TestConsoleStreamClosedOnQuit,
  TestTunnelOnceQuit. `takenOnceQuit`, a request read once the ctx is
  done run: TestTunnelOnceQuit, which hangs. `quitLeavesRequests`, the
  requests running left to run: TestConsoleStreamClosedOnQuit,
  TestTunnelOnceQuit. `leavesUnsaid`, no `Leave`:
  TestConsoleStreamClosedOnQuit, TestConsoleStreamEndsWithNode,
  TestTunnelLeaves; FuzzTunnel (Left). `helloSilent`, a Hello that does
  not say the node leaves: TestConsoleStreamClosedOnQuit,
  TestConsoleStreamEndsWithNode, TestTunnelLeaves; FuzzTunnel (Hello).
  `unknownLeaveLogged`, a console that does not know `Leave` logged as one
  that did not hear it: TestTunnelLeaves. `leaveUnbounded`, a `Leave` that
  waits as long as the console: TestTunnelLeaves, which hangs.
  `leaveBeforeHello`, a `Leave` before the Hello is sent:
  TestTunnelCutNotLeft, TestTunnelHelloBounds. `leaveLate`, a `Leave` that
  waits for the requests to end: TestTunnelOnceQuit. `leaveAfterCut`, a
  `Leave` from a node whose stream was cut as it stopped, or as its Hello
  went out: TestTunnelCutNotLeft. `leaveNotMoot`, the node
  held by a `Leave` though the console ended the stream:
  TestTunnelLeaveMoot. `cutLeaveMoot`, a `Leave` dropped as the stream is
  cut: TestTunnelLeaveMoot. `mootLeaveLogged`, a `Leave` dropped as the
  console closes the stream logged as unheard: TestConnectToReturns,
  TestTunnelLeaveMoot.

## I19 A node connects again after a randomized wait, until told to stop

Whenever its stream ends while its ctx is live and its node runs,
`ConnectTo` connects again after a wait drawn at random below a ceiling:
2s, doubled after each stream up to 2 minutes, and 2s again after a
stream that lasted 2 minutes. It returns nil once its ctx is done or its
node has stopped, whether waiting, dialing or connected, connected once
the stream has ended (I18), and logs no failure for a stream it ends so.
A node that has stopped, or a ctx done, opens no stream.

- **Enforced by:** `ConnectTo`'s loop and `jitter`; `connect`, which
  dials for no node that has stopped nor a ctx done, and whose dial the
  node's stop or the ctx ends
- **Guards:** TestConnectToReturns, TestNodesReconnectSpreadOut,
  TestReconnectBackoff
- **Broken on purpose:** `lockstepReconnect`, waits drawn in whole
  seconds, so nodes come back together: TestNodesReconnectSpreadOut,
  TestReconnectBackoff. `backoffFlat`, the ceiling never doubled: and
  `backoffNotReset`, never reset: and `resetBoundary`, not reset after a
  stream of 2 minutes exactly: each failed TestReconnectBackoff.
  `waitPastStop`, the wait blind to the node stopping: and
  `dialPastStop`, the dial blind to it: and `dialPastQuit`, blind to the
  ctx: and `stoppedNodeDials`, a stopped node dialing: and `doneDials`, a
  ctx done dialing: each failed TestConnectToReturns.

## I20 A list is whole, or ends with an error

A list that ends OK has sent every process that ran as it began, still runs
as its turn comes, and matches, in PID order, or the first `limit` of them,
`more` in its last response saying whether others follow. One that has not
ends with an error. Its first response alone holds the position, and each
is read once the one before has been sent.

A sorted list, though, is read whole before its first response. It has
those that match and have any of what it is sorted by, the most first and
those with as much by PID, or the first `limit` of them: in order by what
each shows. A list that names its PIDs is of those processes that run, each
once.

- **Enforced by:** `top`, for a sorted list, and `orders`, which take
  what they sort by from the snapshot that is sent; `list`, which ranges
  over the processes once and returns the error of a response it could
  not send, and reads again the process that the response had no room
  for; `streamed`, which ends a cancelled request Canceled;
  `sendLocked`'s size check
- **Builds on:** proc's `Node.All`
- **Guards:** TestCallAgeAsShown, TestConsoleFramesTooLarge,
  TestListProcessesChunks, TestListsOfPIDs, TestListsWhileTheNodeRuns,
  TestSortedLists, TestSortedListsBounded, TestTunnelCancelStopsList,
  FuzzTunnel
- **FuzzTunnel:** Listed
- **Broken on purpose:** `partAsWhole`, the error of a response that could
  not be sent dropped: TestConsoleFramesTooLarge, TestListsWhileTheNodeRuns.
  `limitIgnored`: TestListProcessesChunks. `heldOver`, a process read
  before a response is sent and put into the next:
  TestListsWhileTheNodeRuns. Of a sorted list: `sortedPartAsWhole` and
  `orderUnknown`, an order that inspect does not know taken as none:
  TestSortedListsBounded. `zeroSorted`, `firstFound`, the first found kept
  and not those with the most, `heapUnfixed`, `tiesAnyhow`, `moreUnsaid` and
  `wrongOrder`: TestSortedLists. `ageAsRead`, calls sorted by their age as
  each process was read: TestCallAgeAsShown. Of one that names its PIDs:
  `pidsIgnored`, `pidsTwice` and `pidsAsGiven`, in the order they came in:
  TestListsOfPIDs.

## I21 A query is allowed by its message, and a process has one at a time

A `Query` is PermissionDenied, and does nothing, unless `AllowQueries` allows
its message to the process's label: `AllowActions` and `AllowCalls` allow none.
It is neither logged nor an event, though its process cannot take it. A
process is sent a query once it has answered the one before, whether or not
the client of that one still waits: so one that is stuck, or that answers
none, holds one, however many are asked of it. It is sent them in the order
they came, and none whose client has given up before its turn. The handler's
`Msg.Context` carries the query's deadline, not a later cancellation by the
client. A query that is refused, or that ends in a panic of the application's,
leaves its process free for the next, and none waits once its node has stopped.

- **Enforced by:** `Query`, which looks in `queries` alone; `questions`, where
  a query stays first until its call returns, with `Query` releasing the
  inspect slot before the next takes its turn;
  `patient`, the ctx of that call, which the node's stop ends, and the
  client's giving up does not; `onDeadLetter`, which passes over the message
  of one
- **Builds on:** proc's I36 (a call fails once its process has exited, or its
  node stopped)
- **Guards:** TestQueriesInLine, TestQueriesOfAStuckProcess, TestQuery,
  TestQueryCancelledIsNotAsked, TestQueryDeadlineTold, TestQueryHandoff,
  TestQueryNeverAnswered, TestQueryOnceNodeStopped, TestQueryPanics,
  TestRefusedQueryIsNoEvent
- **Broken on purpose:** `actionsAllowQueries` and `queryIsAnAction`:
  TestQuery. `callsAllowQueries`: TestAllowCalls. `queriesPileUp`, each query
  sent as it is asked: and `queryForgotten`, one whose client gave up counted
  no more: each failed TestQueriesCapped, TestQueriesOfAStuckProcess,
  TestQueriesUnansweredCapped, TestQueryNeverAnswered. `lastInLineFirst`:
  TestQueriesInLine, TestQueriesOfAStuckProcess. `cancelledAsked`:
  TestQueryCancelledIsNotAsked. `queryDeadlineUntold`: TestQueryDeadlineTold.
  `queryOutlivesNode`: TestQueryOnceNodeStopped. `refusedQueryKept`:
  TestQueriesCapped. `callerPanicKept` and `hookPanicHidden`: TestQueryPanics.
  `queryDeadLetters`, and `deadLettersHidden`, no message an event that a
  process with a query cannot take: TestRefusedQueryIsNoEvent.

## I22 A process is told who asked

What a `Query`, a `Send` or a `Call` brings a process carries, in its
metadata under `CallerKey`, the caller that an action is logged with, cut to
1 KiB.

- **Enforced by:** `Inspector.told`
- **Builds on:** proc's I42 (a message's context has its metadata)
- **Guards:** TestCallerTold
- **Broken on purpose:** `callerUntold`: TestCallerTold.

## What this map leaves open

- A watch that, once `Node.Stopped` has closed, returns before sending
  what the ring holds differs from `Watch` only when the last events and
  the close come while it waits, before it runs: no test makes that
  happen at will, and the stress run may.
- The clients of one stuck process may take all the places of the queries that
  wait. A query of another process is then refused, not made to wait, while
  that one answers another.
- A `Call` whose client gives up is in its process's mailbox still, and
  nothing bounds how many: it takes `AllowActions` or `AllowCalls`, and each is
  logged.
- A client that reads nothing of its list holds one of the `MaxLists` for
  as long as its connection lasts.
- The drain's barrier on `take`'s lock, before it waits for the requests
  running, and the watch's look at its cancel once it holds the send
  lock, each matter only when a goroutine waits on a mutex at one moment:
  synctest does not hold one there, and no test makes it wait.
- FuzzTunnel's stream keeps every frame sent before its end, where
  gRPC's may lose those it holds when the stream is cancelled: only
  TestTunnelOnceNodeStopped tells a node that closes its side from one
  that cancels the stream.

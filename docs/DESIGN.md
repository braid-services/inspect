# Design

Why inspect is built as it is. [INVARIANTS.md](INVARIANTS.md) lists what
it promises and the tests that fail without each promise; this file says
how the code keeps them.

## One node, open

An Inspector answers for the node that serves it: its snapshots, its
events, actions on its processes, and the limits on all of them. Reading
many nodes, joining their answers, keeping history, users and roles, and
the UI belong to a console, which is one client of the wire,
`braid.inspect.v1`, and needs nothing else from this module.

The node side is open because it runs inside an application's nodes. What
limits a console, such as the actions it may take and what it may cost a
node, is enforced here, in code the application's owners can read.

## Nothing is forwarded

grpcproc's Inspector forwarded a request for another node through the
node the client reached, which relayed every peer's answers and watches.
A console's cluster view polled every member through one node each
second, so that node carried every client's load, on top of its
production traffic. It also ran a forwarded action as a local one, which
no `Policy` judged.

Here each RPC refuses a target on another node with InvalidArgument,
naming the node to ask (`local`). A client connects to each node's
Inspector directly, so the node it acts on sees it, and that node's
interceptors judge it. To find those Inspectors, each node publishes its
Inspector's address in its membership metadata, under `MetadataKey`, and
`GetNode` lists every member with its metadata. inspect does no
discovery of its own, and proc's `Member` needs no address.

A console outside the cluster's network cannot dial in: each node
connects out to it instead, still for itself alone.

## A console the node connects to

A hosted console cannot dial into a customer's network, and gRPC serves
no requests on a connection its client opened. So each node opens a
stream to the console, `Console.Connect`, with `ConnectTo`, and serves
its Inspector on it in a protocol of its own: the console sends
requests, each with an ID, and the node answers each with frames of that
ID (I15). The requests and answers are the Inspector's own messages,
which carry everything in their fields and nothing in gRPC metadata, so
they travel in the frames unchanged, and the node runs each with the
methods its port runs, with the same limits and permissions. Each node
connects for itself alone: a console reaches many nodes over many
streams, never through one.

- **One last frame for each request** (I16). A request ends with its
  answer, or with an End, a gRPC status; a watch sends its responses,
  then its End. Its ID is free from that last frame on, so the node
  holds its send lock from taking the request out of those running
  until its last frame is sent: a request of the same ID that it takes
  after cannot send first. A request with a running request's ID would
  make the frames ambiguous, so the node ends the stream on it, unless
  the node has stopped, when it reads requests only to drop them. A
  cancel ends a running request, which still sends its last frame: once
  the node has taken the cancel, a watch sends no other first but the one
  it may be sending, however far behind the node's events it is, where on
  the port a cancelled watch ends as its stream does.
- **Bounded** (I17). A stream runs 64 requests at once and refuses more:
  each runs on a goroutine of its own, and no gRPC server limits them.
  Watches and inspect calls count against the Inspector's caps, which
  its port shares. A frame over 4 MiB, what a gRPC server takes by
  default, would end the whole stream, so the node sends
  ResourceExhausted in its place. The node sends a refusal from the loop
  that reads the stream, not from a goroutine of its own: a console that
  does not read what it is sent then stops the node reading, where
  goroutines would pile up, each holding a refusal it cannot send.
- **Ending with the node** (I18). A node that stops runs no more
  requests: it ends those it runs, each watch after its last event (I07),
  then closes its side of the stream, which gRPC does after the frames it
  holds, where cancelling the stream would lose them. The console then
  ends the stream; if it has not ended 10s after the node stopped, the
  node ends it, whatever its requests are doing, such as one stuck
  sending to a console that reads nothing. `ConnectTo`'s ctx ending does
  the same, but cancels the requests running: the stream is opened on a
  context that outlives ctx, so that a program that lets go of its
  console, on a signal say, closes its side too, and a console tells it
  from a node that died or was cut off, whose stream breaks. The close
  follows the frames sent before it, so a console behind on them sees the
  stream cut 10s on before it reaches the close. So as it begins to end
  the stream, once its Hello is sent, the node calls the console's
  `Leave`, a call of its own that waits for no frame of the stream, with
  that Hello, which says that the node does: a stream cut with no `Leave`
  before it is one whose node died. The Hello names the stream too, by a
  number the node draws for it, so the `Leave` of one stream is not taken
  for another's. A node that has seen its stream cut tells nothing, and one
  whose `Leave` goes out as the stream is cut tells the truth: it stops. A
  console that does not know `Leave` changes nothing, and the node waits
  10s at most from its stop for the answer, and not at all once the
  console has closed the stream with OK: one that ends it with another
  status, the node cannot tell from a broken line, which the `Leave` may
  outlive. A node that
  stops, or a ctx that ends, while it dials ends the dial, and a node
  that has stopped, or a ctx done, opens no stream.
- **Connecting again** (I19). A node whose stream ends connects again
  after a wait drawn at random below a ceiling: 2s, doubling with each
  stream that ends up to 2 minutes, and 2s again after one that lasted 2
  minutes. Nodes whose console restarted come back spread over the
  first ceiling, not all at once. A keepalive ping each idle minute
  finds a connection that died.
- **Who acts.** The console authenticates its users, and the node the
  console, by the credentials of its connection. An action is logged
  under the caller the console names, or the console's target if it
  names none: the node takes the console's word, as on its port it takes
  its interceptors'.

## Events: hooks into one ring

Events come from proc's `Hooks` (`events.go`): spawns, exits, links up
and down, dead letters, members up and down, and, from `act`, actions.
A hook adds its event to one ring per node and returns. It takes the
ring's lock, numbers the event, overwrites the oldest, and wakes the
watches by closing a channel that it replaces (`ring.add`). Nothing in
that waits for a watcher. That matters because `OnDeadLetter` for a
peer's message runs under its link's lock: a hook that waited would
stall the link (I06).

Each watch keeps its own position, the last sequence it has seen, and
asks the ring for what comes after it (`ring.after`), in batches of
256. The ring's memory is fixed by `KeepEvents`, and a watch holds no
buffer, so memory does not grow with watchers. grpcproc kept a buffer per
watcher and counted what each missed; here a watch the ring overtakes
learns it from the ring itself. `ring.after` returns the oldest event
it holds along with the events, under one lock. When the watch's next
event is older than that, the watch sends a `Gap` to the oldest held,
then goes on from there (I02). A position of another incarnation means
the node restarted: what the client built is of the old node, and the
watch begins with a gap (I03).

A sequence is not unique across restarts, so a position is the node's
incarnation and the sequence. A client that resumes after a disconnect
passes the last position it saw and misses nothing the ring still holds
(I01).

`GetNode` and `ListProcesses` read the position before their snapshot
(`position`). proc runs each hook once its snapshots show the change it
reports (proc's I39). Every event the position covers is therefore in
the snapshot, and a watch from that position sees every later change,
some of which the snapshot may also show (I05). A list reads its processes
one after another, and a response once the one before has been sent, so a
client that also watches keeps the exits it hears of until the next
response, which may have been read before them, and no longer.

A watch ends with its node. proc's `Node.Stopped` closes once the first
`Stop` has returned, and after a `Stop` that returned nil no hook runs
(proc's I40, I11). The watch sends what the ring holds, then ends with
Unavailable (I07). A gRPC server's `GracefulStop` is then held by no
watch.

## Actions

`Send`, `Call` and `Exit` are off unless `AllowActions()` turns all three
on (I08). A console reads a cluster whose owners allowed it nothing more.

`AllowCalls(label, messages...)` allows less: a `Call`, with one of those
messages, of a process with that label. A module whose processes take
commands from a console has a label for them and a message for each command, as
flags has `flags.set` and `Change`, and its user allows those and no more. It
is a list, and not a function that judges each call, because a client is told
it (`Server.calls`), and shows no button that the node would refuse. The label
is what stays the same: a name differs from set to set, and a PID from
start to start. A `Send` is not among what it allows, as its sender would not
learn how it went, and neither is an `Exit`.

The check comes before the message is decoded, and goes by its type and the
process's label alone. What is in a message, such as which flag it sets, is for
the process to judge. So is who may send it, by the caller that its metadata
names (I22).

Every action runs through `act`, which logs it on the node, with its
caller, target, message type, reason and error, and adds it to the ring
as an event (I09). The node that ran it is the node that logs it, since
nothing is forwarded. The caller is whatever `WithCaller` reads from the
ctx that the application's interceptors set, such as an mTLS name or a
token's subject; otherwise it is the gRPC peer's address. inspect
authenticates no one.

proc's `Exit` is never trapped and ends the process with the reason
given. A supervisor restarts no transient child that ends `normal` or
`shutdown`, and proc's other reasons say what proc saw, not what a
client asked for. So `Exit` refuses all of them, and uses `killed` when
no reason is given (I11).

An action's error maps by what proc returned (`actionStatus`): NotFound,
InvalidArgument, ResourceExhausted, or the context's code. A handler's
error is checked first, because proc's `RemoteError` matches any
sentinel whose text is its message: a handler whose error reads
"proc: no such process" did not find its own process gone (I13).

## Queries

A process's `WithInspect` map is text, and there is one of it. A module whose
processes have more to say answers a message: flags's `Describe` returns each
flag with its type, its bounds and who set it. `Query` carries such a message.
It is not a `Call`, for two reasons (I21):

- **It is no action.** A page that shows a set asks again every few seconds.
  As calls, those would fill the log, and push out of the ring the events
  that a client looks for in it.
- **It is allowed by itself.** inspect cannot tell a message that only asks
  from one that changes something, and an answer may have what is not for a
  console, such as the users that a flag's rule names. So the application says
  which messages are queries, with `AllowQueries`. `AllowActions` does not
  allow any query: one with a message that does change something would be
  an action that nothing logs.

A query is a call to its process, and goes into its mailbox. proc takes back
an inspect call whose client gives up, but no message that is queued. A client
that asks a stuck process again and again would then fill a mailbox, which has
room for so many messages, with queries, at the expense of production traffic.
So a process has one query at a time to answer (`asked`), and it counts until
the process answers it or exits, though its client has gone. The others wait in
line, for as long as their own clients do, and are not among `MaxInspects` until
their turn comes: else the clients of one stuck process would keep the others
from every process of the node. They are as many at most, though, since each
holds its message, and one of the 64 requests of a console's stream.

That count is the node's, not a process's. So the clients of one stuck process
may take every place in it, and a query of another process is then refused if
that one has a query to answer at that moment, where it would have waited. One
that has none is asked as before. A count for each process would be 64 times
as many messages held.

A query that no client waits for holds its message too, and the goroutine that
waits for the answer. There is one for each process, but a node may have very
many, so 64 of them may have a query to answer at once (`maxQuestions`).
Counting those among `MaxInspects` would have eight processes that answer
nothing end all queries, and all inspect calls too.

The query's call waits for as long as its process takes, or its node runs, but
tells the process the query's deadline (`patient`). A handler that asks
another process or a database with `Msg.Context` gives up at that deadline.
Cancelling the request earlier ends the client's wait, not the handler's.

A query that its process cannot take, its mailbox being full, is a dead letter
to proc, which counts it among the node's. It is no event here, for the
reason that no query is: `onDeadLetter` knows it by its message.

## Bounds

A node bounds what its Inspector costs it, whatever clients ask (I12):

- At most `MaxWatches` watches, `MaxInspects` inspect calls and `MaxLists`
  lists run at once. Each inspect call takes a turn on its process's
  goroutine, between that process's messages. One more is
  ResourceExhausted: a client that asks too much is refused rather than
  served at production traffic's expense. Queries count among the inspect
  calls, and a process has one at a time.
- An inspect call or a query waits 10s at most, and a call 30s at most.
- An exit reason over 1 KiB is refused, and the caller's name and an
  error's text are cut to 1 KiB, since the ring keeps each.

`ListProcesses` is a stream, and not pages. A page would need a snapshot of
every process, or of those after the last, for each request: at 1000 a page,
a node of 100,000 processes was read 100 times over, in 2.2 s. A list goes
once over the processes with proc's `Node.All`, which holds their IDs and
reads each as its turn comes, so it costs the node one reading, and holds
1.4 MB where a snapshot of them all is 28 MB. A client that reads slowly
slows the list, and nothing else of the node. `MaxLists` bounds how many such
clients hold IDs at once.

A list with an `order` answers which processes have the deepest mailboxes, or
the oldest message, or have been longest on a message or on a call. It too
goes once over the processes, and holds only the first of them, as many as
its limit, in a heap: so the limit is 1000 at most, and not left out. The
node makes nothing of any other process for the wire, which is most of what a
list costs. A process with none of what the list is sorted by is left out, as
it answers none of these questions. The list is in order by what it shows,
for a client that merges the lists of several nodes: a call by when it began,
since its age would be that at the moment its process was read. There is no
order by messages a second, as proc counts only totals, and a rate would take
two readings.

`GetNode` says how the node's processes keep up with their mail if its client
asks, as it looks at every mailbox for it, with proc's `Node.Mailboxes`. A
console asks with each sample, of every node, so it is not left to a list. One
look runs at a time, whoever asks: a client that asks in a loop takes one
core, as it would of any other request, and not one for each of 64. Others
wait and are not refused, since a `GetNode` refused would cost a console the
rest of its answer.

A list with `pids` is of those processes alone. A client that shows some rows
of a large node asks for their numbers again and again, and neither a request
each nor a list of every process would do. They are a list, and not a method
of their own, so that they come in the same order and responses, with the same
filters, and count as one of `MaxLists`. Each is a whole PID, though the node
is known: an ID alone, kept over the node's restart, would be another
process's.

A response has 1000 processes at most, and no more than 256 KiB, so that a
watch's events on the same stream of a console wait for one response and not
for the list. What breaks off a list, a limit of the transport or a process
too large for a frame, is its error, never a shorter list (I20).

## Text on the wire

protobuf refuses to marshal a string that is not valid UTF-8, and a
watch whose event fails to marshal would end. proc keeps node names,
process names and member metadata valid. Labels, exit reasons, errors'
text, callers, whom a process calls and inspect maps are the
application's, so `text`, `textMap` and `clip` make them valid before
they go into a message (I14).

## Inspect maps

A process's `WithInspect` map is free text, which a console reads for
each module's processes: a topic's subscribers, a supervisor's children,
an elector's term. The convention, which the modules take up in their
next releases:

- **The label names the kind**, as `<module>.<kind>`: pubsub's
  `pubsub.topic` and `pubsub.relay`. A console chooses how to read a map
  by its process's label. actor's `supervisor` and leader's
  `leader relay` move to `actor.supervisor` and `leader.relay`.
- **A key keeps its meaning.** A value whose meaning or format changes
  gets a new key, so a map needs no schema version and no reserved key.
  Keys are lower-case words joined by `_`, or `.` for a family, as
  actor's `child.<name>`.
- **Values are as Go prints them:** counts in decimal, PIDs as
  `PID.String()`, durations as `time.Duration.String()`.

## Later

Each comes with the need, or the module, that brings it:

- Each process's inspect map in `ListProcesses`, where a client now asks
  `GetProcess` for each; link totals by member metadata, if a node's
  links grow too many to send.
- Log levels, for a client to read and set; names, once a module implements
  `proc.Names`.
- `AllowCalls` and `AllowQueries` of some names with a label, for a node whose
  console may change one set of flags and not another.
- In leader, for a console's view of an election: its map with the vote,
  the voters and the quorum.

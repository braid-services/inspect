package inspect

import (
	"cmp"
	"context"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	inspectv1 "braid.services/inspect/proto/braid/inspect/v1"
	"braid.services/proc"
)

// MetadataKey is the membership metadata key under which a node publishes
// where its Inspector is served, as host:port: GetNode lists every member
// with its metadata, so a client that reaches one node's Inspector finds
// the others'.
const MetadataKey = "braid.inspect.addr"

const (
	defaultEventsKept  = 4096
	defaultMaxWatches  = 16
	defaultMaxInspects = 8
	defaultMaxLists    = 4
	defaultInspectWait = time.Second
	maxInspectWait     = 10 * time.Second
	maxCallWait        = 30 * time.Second
	watchBatch         = 256
	// A response of a list holds this many processes at most, and takes
	// this many bytes, unless one process alone takes more.
	chunkProcesses = 1000
	chunkBytes     = 256 << 10
	// maxSorted is the highest limit of a sorted list, whose processes the
	// node holds as it sorts.
	maxSorted = 1000
	// maxPIDs is how many PIDs a list may be of, when it names them.
	maxPIDs = 1000
	// maxQuestions is how many processes may have a query to answer at once,
	// those among them whose clients wait no more.
	maxQuestions = 64
)

// Option configures an Inspector.
type Option func(*Inspector)

// AllowActions lets clients Send to, Call and Exit every process of the node,
// which are PermissionDenied without it. Each action is logged, and is an
// event. AllowCalls allows less.
func AllowActions() Option { return func(in *Inspector) { in.actions = true } }

// AllowCalls lets clients Call the processes that have a label
// (proc.WithLabel) with messages of the types given, and do nothing more to
// them. A call is an action: it is logged, and is an event. It may be given
// several times, for other labels or more messages:
//
//	inspect.AllowCalls(flags.ProcessLabel, &flagsv1.Change{})
func AllowCalls(label string, messages ...proto.Message) Option {
	return func(in *Inspector) { in.calls.add(label, messages) }
}

// AllowQueries lets clients Query the processes that have a label with
// messages of the types given, which AllowActions does not. It is for messages
// that only ask: a query is not logged, nor is it an event. It may be given
// several times, as AllowCalls may.
func AllowQueries(label string, messages ...proto.Message) Option {
	return func(in *Inspector) { in.queries.add(label, messages) }
}

// WithCaller names who asked for a query or an action on the Inspector's port,
// from the ctx of its request: what the application's interceptors verified,
// such as an mTLS name or a token's subject. Without it, the caller is the
// gRPC peer's address. On a console's stream (ConnectTo), the caller is
// the one the console names, or the console's target if it names none.
func WithCaller(f func(context.Context) string) Option {
	return func(in *Inspector) {
		if f != nil {
			in.caller = f
		}
	}
}

// WithLogger sets where actions are logged. Default: slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(in *Inspector) {
		if l != nil {
			in.log = l
		}
	}
}

// KeepEvents sets how many of the node's latest events are kept for Watch.
// Default: 4096.
func KeepEvents(n int) Option {
	return func(in *Inspector) {
		if n > 0 {
			in.keep = n
		}
	}
}

// MaxWatches sets how many watches may run at once; one more is
// ResourceExhausted. Default: 16.
func MaxWatches(n int) Option {
	return func(in *Inspector) {
		if n > 0 {
			in.maxWatches = n
		}
	}
}

// MaxInspects sets how many processes may be asked at once what they say of
// themselves, or a Query, each taking a turn on its process's goroutine; one
// more is ResourceExhausted. As many queries may wait for their process to
// answer another. Default: 8.
func MaxInspects(n int) Option {
	return func(in *Inspector) {
		if n > 0 {
			in.maxInspects = n
		}
	}
}

// MaxLists sets how many lists of processes may be sent at once; one more is
// ResourceExhausted. Each holds the IDs of the node's processes until its
// client has read it. Default: 4.
func MaxLists(n int) Option {
	return func(in *Inspector) {
		if n > 0 {
			in.maxLists = n
		}
	}
}

// Inspector serves braid.inspect.v1.Inspector for one node. Its Hooks go in
// the node's Config, and once the node exists, Register serves it on a
// port, or ConnectTo on a console's stream, or both. Its methods are the
// RPCs, which may be called only after one of those.
type Inspector struct {
	inspectv1.UnimplementedInspectorServer
	node     atomic.Pointer[proc.Node]
	events   *ring
	actions  bool
	calls    grants // what Call is allowed without actions
	queries  grants
	caller   func(context.Context) string
	log      *slog.Logger
	keep     int
	watches  chan struct{} // a slot per watch running
	inspects chan struct{} // a slot per inspect call or query running
	asked    questions     // the queries that processes have yet to answer
	lists    chan struct{} // a slot per list being sent
	looks    chan struct{} // the one slot of a look at every mailbox
	// What New sets the semaphores to; their capacities.
	maxWatches, maxInspects, maxLists int
}

// New returns an Inspector, to give its Hooks to a node's Config and then
// Register it, or connect it to a console, for the node.
func New(opts ...Option) *Inspector {
	in := &Inspector{
		calls:       grants{},
		queries:     grants{},
		asked:       questions{of: map[proc.PID][]*question{}},
		caller:      peerAddr,
		log:         slog.Default(),
		keep:        defaultEventsKept,
		maxWatches:  defaultMaxWatches,
		maxInspects: defaultMaxInspects,
		maxLists:    defaultMaxLists,
	}
	for _, o := range opts {
		o(in)
	}
	in.events = newRing(in.keep)
	in.watches = make(chan struct{}, in.maxWatches)
	in.inspects = make(chan struct{}, in.maxInspects)
	in.lists = make(chan struct{}, in.maxLists)
	in.looks = make(chan struct{}, 1)
	return in
}

// Hooks are what turn the node's spawns, exits, links, members and dead
// letters into events. They only add to a bounded ring: they never block.
// List them in the node's Config.Hooks, beside any others.
func (in *Inspector) Hooks() proc.Hooks {
	h := hooks{events: in.events, asked: &in.asked}
	return proc.Hooks{
		OnSpawn: h.onSpawn, OnExit: h.onExit, OnDeadLetter: h.onDeadLetter,
		OnLinkUp: h.onLinkUp, OnLinkDown: h.onLinkDown,
		OnMemberUp: h.onMemberUp, OnMemberDown: h.onMemberDown,
	}
}

// Register serves the Inspector on r for node, whose Config.Hooks hold
// in's: once per registrar, as gRPC takes a service once. An Inspector
// serves one node: Register panics given none, or another than it was
// given before.
func (in *Inspector) Register(r grpc.ServiceRegistrar, node *proc.Node) {
	in.bind(node)
	inspectv1.RegisterInspectorServer(r, in)
}

// bind makes node the one in serves: it panics given none, or another
// than it was given before.
func (in *Inspector) bind(node *proc.Node) {
	if node == nil {
		panic("inspect: an Inspector needs a node")
	}
	if !in.node.CompareAndSwap(nil, node) && in.node.Load() != node {
		panic("inspect: an Inspector serves one node")
	}
}

// server says what the Inspector serves.
func (in *Inspector) server() *inspectv1.Server {
	v := versions()
	return &inspectv1.Server{
		Version:     v.inspect,
		ProcVersion: v.proc,
		Actions:     in.actions,
		EventsKept:  uint32(in.keep),
		MaxWatches:  uint32(in.maxWatches),
		MaxInspects: uint32(in.maxInspects),
		MaxLists:    uint32(in.maxLists),
		Calls:       allowedTo(in.calls),
		Queries:     allowedTo(in.queries),
	}
}

type moduleVersions struct{ inspect, proc string }

// versions are those of the modules the binary was built with.
var versions = sync.OnceValue(func() moduleVersions { return buildVersions(debug.ReadBuildInfo()) })

func buildVersions(bi *debug.BuildInfo, ok bool) moduleVersions {
	var v moduleVersions
	if !ok {
		return v
	}
	for _, m := range append([]*debug.Module{&bi.Main}, bi.Deps...) {
		version := m.Version
		if r := m.Replace; r != nil {
			version = cmp.Or(r.Version, "(devel)") // a directory, as a checkout is
		}
		switch m.Path {
		case "braid.services/inspect":
			v.inspect = version
		case "braid.services/proc":
			v.proc = version
		}
	}
	return v
}

// peerAddr is the default caller: the gRPC peer's address, or "" for a
// request that came by no connection.
func peerAddr(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok {
		return p.Addr.String()
	}
	return ""
}

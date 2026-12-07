// Package inspect serves a braid.services/proc node's processes, links,
// members and events over gRPC, as braid.inspect.v1's Inspector, and,
// where allowed, actions on its processes. Each node answers for itself
// and forwards nothing to another. A client connects to the Inspector of
// each node it reads: the application publishes each node's Inspector
// address in the node's membership metadata, under MetadataKey, and
// GetNode lists every member's metadata.
//
// An Inspector's hooks go in the node's Config. Once the node exists, the
// Inspector is registered, best on a gRPC server and port of its own:
//
//	in := inspect.New()
//	node, err := proc.NewNode(proc.Config{
//		// ...
//		Hooks: proc.JoinHooks(in.Hooks(), otherHooks),
//	})
//	// ...
//	in.Register(inspectServer, node)
//
// Watch follows the node's events from a client's position, and says when
// it skips any the node no longer holds. Send, Call and Exit are refused
// unless AllowActions allows them, and each is logged on the node with its
// caller (WithCaller). What clients cost the node is bounded: KeepEvents,
// MaxWatches, MaxInspects, and caps on pages and waits.
//
// A prerelease: the API and the wire may change before v0.1.0.
package inspect

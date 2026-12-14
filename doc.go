// Package inspect serves a braid.services/proc node's processes, links,
// members and events over gRPC, as braid.inspect.v1's Inspector, and, where
// allowed, queries of its processes and actions on them. Each node answers
// for itself and forwards nothing to another. A client connects to the
// Inspector of each node it reads: the application publishes each node's
// Inspector address in the node's membership metadata, under MetadataKey, and
// GetNode lists every member's metadata.
//
// An Inspector's hooks go in the node's Config. Once the node exists, the
// Inspector is registered, best on a gRPC server and port of its own:
//
//	in := inspect.New()
//	node, err := proc.NewNode(proc.Config{
//		// ...
//		Hooks: []proc.Hooks{in.Hooks(), otherHooks},
//	})
//	// ...
//	in.Register(inspectServer, node)
//
// For a console its network does not let in, the node connects out
// instead, with ConnectTo, and serves the same on a stream it opens,
// connecting again after a randomized backoff whenever the stream ends.
//
// Watch follows the node's events from a client's position, and says when
// it skips any the node no longer holds. Query, which asks a process, is
// refused but for the messages AllowQueries names. Send, Call and Exit are
// refused unless AllowActions allows them, or AllowCalls a Call, and each is
// logged on the node with its caller (WithCaller), whom the process is told
// (CallerKey). What clients cost the node is bounded: KeepEvents,
// MaxWatches, MaxInspects, MaxLists, and caps on waits.
//
// Until 1.0 a minor release may change the API and the wire; [CHANGES.md]
// says how to move.
//
// [CHANGES.md]: https://github.com/braid-services/inspect/blob/main/CHANGES.md
package inspect

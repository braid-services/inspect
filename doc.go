// Package inspect serves a braid.services/proc node's processes, links,
// members and events over gRPC, as braid.inspect.v1's Inspector, and,
// where allowed, actions on its processes. Each node answers for itself
// and forwards nothing to another.
//
// An Inspector's hooks go in the node's Config, and it is registered once
// the node exists:
//
//	in := inspect.New()
//	node, err := proc.NewNode(proc.Config{
//		// ...
//		Hooks: proc.JoinHooks(in.Hooks(), otherHooks),
//	})
//	// ...
//	in.Register(inspectServer, node)
//
// A prerelease: the API and the wire may change before v0.1.0.
package inspect

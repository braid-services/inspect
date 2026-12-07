package inspect

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime/debug"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"braid.services/proc"
)

func TestBuildVersions(t *testing.T) {
	if v := buildVersions(nil, false); v != (moduleVersions{}) {
		t.Fatalf("no build information: %+v", v)
	}
	bi := &debug.BuildInfo{
		Main: debug.Module{Path: "example.com/app", Version: "v1.0.0"},
		Deps: []*debug.Module{{Path: "braid.services/proc", Version: "v0.1.2"}, {Path: "braid.services/inspect", Version: "v0.1.0"}},
	}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "v0.1.0", proc: "v0.1.2"}) {
		t.Fatalf("%+v", v)
	}
	bi = &debug.BuildInfo{Main: debug.Module{Path: "braid.services/inspect", Version: "(devel)"}}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "(devel)"}) {
		t.Fatalf("%+v", v)
	}
	// A replace: what it names is what was built.
	bi = &debug.BuildInfo{Deps: []*debug.Module{
		{Path: "braid.services/proc", Version: "v0.1.2", Replace: &debug.Module{Path: "../proc"}},
		{Path: "braid.services/inspect", Version: "v0.1.0", Replace: &debug.Module{Path: "example.com/fork", Version: "v0.1.1"}},
	}}
	if v := buildVersions(bi, true); v != (moduleVersions{inspect: "v0.1.1", proc: "(devel)"}) {
		t.Fatalf("replaced: %+v", v)
	}
}

// How each error an action may end with reads over gRPC.
func TestActionStatus(t *testing.T) {
	for err, want := range map[error]codes.Code{
		proc.ErrNoProc:                        codes.NotFound,
		fmt.Errorf("x: %w", proc.ErrType):     codes.InvalidArgument,
		proc.ErrMailboxFull:                   codes.ResourceExhausted,
		context.DeadlineExceeded:              codes.DeadlineExceeded,
		&answerError{errors.New("x")}:         codes.Internal,
		context.Canceled:                      codes.Canceled,
		proc.ErrNodeStopped:                   codes.Unavailable,
		&proc.LinkError{Err: errors.New("x")}: codes.Unavailable,
		// A handler's error whose text is a sentinel's is still the handler's.
		&proc.RemoteError{Msg: proc.ErrNoProc.Error()}: codes.Unknown,
	} {
		st := status.Convert(actionStatus(err))
		if st.Code() != want {
			t.Errorf("%v: %v, want %v", err, st.Code(), want)
		}
		// Every error is inspect's, but a handler's own.
		if _, handler := err.(*proc.RemoteError); handler == strings.HasPrefix(st.Message(), "inspect: ") {
			t.Errorf("%v: message %q", err, st.Message())
		}
	}
}

// What of a client's goes into an event is cut to maxText, as text.
func TestClip(t *testing.T) {
	if got := clip("short"); got != "short" {
		t.Fatalf("%q", got)
	}
	long := strings.Repeat("€", maxText) // three bytes each: the cut splits one
	if got := clip(long); got != strings.Repeat("€", maxText/3)+"\uFFFD" || !utf8.ValidString(got) {
		t.Fatalf("%d bytes: %q", len(got), got[len(got)-8:])
	}
}

func TestErrText(t *testing.T) {
	if got := errText(nil); got != "" {
		t.Fatalf("nil: %q", got)
	}
	if got := errText(errors.New("cut \xff")); got != "cut \uFFFD" {
		t.Fatalf("%q", got)
	}
}

func TestTextMap(t *testing.T) {
	valid := map[string]string{"k": "v"}
	if got := textMap(valid); !maps.Equal(got, valid) || reflect.ValueOf(got).UnsafePointer() != reflect.ValueOf(valid).UnsafePointer() {
		t.Fatalf("a valid map is not passed as it is: %v", got)
	}
	if got := textMap(map[string]string{"k\xff": "v", "k": "v\xff"}); !maps.Equal(got, map[string]string{"k�": "v", "k": "v�"}) {
		t.Fatalf("%q", got)
	}
}

// A dead letter that could not be decoded, or that a peer's Policy refused,
// has no body, and no type.
func TestTypeName(t *testing.T) {
	if got := typeName(nil); got != "" {
		t.Fatalf("%q", got)
	}
}

// A request that came by no connection has no peer to name.
func TestPeerAddr(t *testing.T) {
	if got := peerAddr(context.Background()); got != "" {
		t.Fatalf("%q", got)
	}
}

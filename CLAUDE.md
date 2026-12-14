# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/inspect`, package `inspect`, is the Inspector of
braid.services/proc: a gRPC service each node serves for itself, with its
processes, links, members and events, and, where allowed, actions on its
processes.

It is ported from floatdrop/grpcproc v0.17.0's inspect package; grpcproc
is frozen: nothing is fixed there. What may come next is under "Later" in
[docs/DESIGN.md](docs/DESIGN.md).

## Working rules

- **One node, open.** The Inspector answers for its own node and forwards
  nothing to another; reading across nodes, history, users and the UI are
  a console's. This module runs inside an application's nodes, so what
  limits a console (the actions it may take, what it may cost a node) is
  enforced here.
- **A node's cost is bounded whatever a client asks.** Hooks run in
  constant time and never block; events go to one ring, whose memory does
  not grow with watchers; watches, inspect calls, queries and lists at once,
  and waits have caps. A client that asks for more is refused, not served at
  production traffic's expense.
- **Every promise is checked from outside**, by a test, and the ring's by
  the fuzzer on every run. One that rests on proc names the proc invariant
  it builds on. There is no model.
- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc, gRPC and
  protobuf**; for the tests, proc's `proctest`. What inspect needs of proc
  is changed there, in github.com/braid-services/proc, not worked around
  here.
- **Names on the wire say `braid`, names seen from Go say `inspect`:** the
  proto package `braid.inspect.v1`; error prefixes `inspect: `, but for
  a handler's error, which `Call` returns with its own text.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
buf lint && buf generate                             # after editing a .proto
go test -run '^$' -fuzz '^FuzzWatch$' -fuzztime 5m . # the ring and Watch
go test -run '^$' -fuzz '^FuzzTunnel$' -fuzztime 5m . # a console's stream
scripts/invariants.sh                                # every invariant of docs/INVARIANTS.md has a guard
scripts/bugs.sh                                      # each bug put back fails a test
scripts/bugs.sh fuzz 3m                              # and a fuzzer finds those of the ring, Watch and the stream
(c=$(mktemp -d) && trap 'rm -rf "$c"' EXIT && GOWORK=off GOCACHE=$c go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 .)  # mutation: operators flipped
ALLOW=testdata/mutation/equivalent.txt scripts/mutate.sh . /tmp/mutation  # mutation: statements and branches removed
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

Then coverage, which must stay at 100%; this prints the statements no
test runs, and nothing when there are none:

```sh
go test -count=1 -coverprofile=coverage.out . >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
```

To work on inspect with proc, a `go.work` (ignored by git) in this
directory with `use . ../proc` builds against the checkout beside it. gremlins copies the module alone, where that `go.work` cannot
build: each mutant then counts as killed, so it runs with `GOWORK=off`.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.

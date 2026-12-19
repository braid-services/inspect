#!/usr/bin/env bash
# Puts each bug listed below back, one at a time, with go test -overlay, and
# checks that it is caught. The tree is not touched. It
# exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug: the package's tests fail, and
#                               which did
#   scripts/bugs.sh fuzz [time] each bug of the ring and Watch, or of the
#                               tunnel: FuzzWatch, or FuzzTunnel, breaks
#                               the promise the bug must break, in one of
#                               20 replays of its seeds and the tracked
#                               corpus, or else, when they all pass, by
#                               fuzzing within time (default 10m), in a
#                               copy of the tree, each bug from the tracked
#                               corpus alone
#   scripts/bugs.sh list        the names of the bugs a fuzzer must find
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
case $mode in
tests | fuzz | list) ;;
*)
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list]" >&2
  exit 2
  ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^Fuzz(Watch|Tunnel)$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <name> <promises> <file> <perl substitution>: the file with the
# substitution made must build, and be caught: by a test that fails, or
# with fuzz, by the fuzz target $target breaking one of promises, a
# |-separated list; promises - is a bug of what no fuzz target runs, for
# the tests alone.
bug() {
  local name=$1 promises=$2 file=$tree/$3 expr=$4
  if [ "$mode" = list ]; then
    [ "$promises" = - ] || echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  [[ $mode != fuzz || $promises != - ]] || return 0
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  jq -n --arg file "$file" --arg bug "$tmp/$name.go" '{Replace: {($file): $bug}}' >"$tmp/overlay.json"
  # A fuzz target fails with the promises it saw broken, as a quoted list
  # of "Name: how"; any other failure is not a catch.
  local caught='--- FAIL'
  [ "$mode" != fuzz ] || caught="\"($promises): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's promise; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run "^$target\$" -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz "^$target\$" -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    (cd "$tree" && go test -race -count=1 -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    if [ "$mode" = fuzz ]; then
      grep -m1 -oE "\"($promises): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | sed -E 's/^"/       /; s/"$//'
    else
      sed -n 's/^--- FAIL: \([A-Za-z0-9_]*\).*/\1/p' "$tmp/$name.txt" | sort -u | paste -sd ' ' - | sed 's/^/       /'
    fi
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

events=events.go
tunnel=tunnel.go
server=server.go
actions=actions.go
query=query.go
inspect=inspect.go
convert=convert.go
top=top.go
target=FuzzWatch
# Watch(from) sends the event at from again.
bug cursorOffByOne 'InOrder|GapHonest' $events 's/\t\t\tpos = from\.GetSequence\(\)\n/\t\t\tpos = max(from.GetSequence(), 1) - 1\n/'
# A watch the node no longer holds the events of follows from the oldest
# held, and says nothing of what it skipped.
bug silentGap 'NoneMissed|GapFirst' $events 's/\t\t\tif err := send\(&inspectv1\.WatchResponse\{Kind: &inspectv1\.WatchResponse_Gap\{Gap: &inspectv1\.Gap\{Next: next\}\}\}\); err != nil \{\n\t\t\t\treturn err\n\t\t\t\}\n/\t\t\t_ = next\n/'
# A list begins before its position is read.
bug snapshotFirst - $server 's/next: &inspectv1\.ListProcessesResponse\{Position: in\.position\(n\)\}\}\n/next: &inspectv1.ListProcessesResponse{}}\n\tfirst := c.next\n/; s/(\tfor p := range ps \{\n)/$1\t\tif first.Position == nil {\n\t\t\tfirst.Position = in.position(n)\n\t\t}\n/'
# A hook waits for a watcher to take its event.
bug blockingHook - $events 's/\tclose\(r\.grown\)\n\tr\.grown = make\(chan struct\{\}\)\n/\tr.mu.Unlock()\n\tr.grown <- struct{}{}\n\tr.mu.Lock()\n/'
# An action runs without AllowActions.
bug actionsByDefault - $actions 's/\tif !in\.actions \{/\tif false \&\& !in.actions {/'
# AllowCalls allows its messages to every process.
bug callsOfAnyLabel - $query 's/\treturn gs\[grant\{p\.Label, body\.MessageName\(\)\}\]\n/\tfor g := range gs {\n\t\tif g.message == body.MessageName() {\n\t\t\treturn true\n\t\t}\n\t}\n\treturn false\n/'
# It allows every message to the processes of its label.
bug callsOfAnyMessage - $query 's/\treturn gs\[grant\{p\.Label, body\.MessageName\(\)\}\]\n/\tfor g := range gs {\n\t\tif g.label == p.Label {\n\t\t\treturn true\n\t\t}\n\t}\n\treturn false\n/'
# It allows Send and Exit too.
bug callsAllowActions - $actions 's/\tif !in\.actions \{/\tif !in.actions \&\& len(in.calls) == 0 {/'
# It allows a Query, which is not logged.
bug callsAllowQueries - $query 's/if !in\.queries\.allow/if !in.calls.allow(p, req.GetBody()) \&\& !in.queries.allow/'
# And so does AllowActions.
bug actionsAllowQueries - $query 's/if !in\.queries\.allow/if !in.actions \&\& !in.queries.allow/'
# A client is told that it may call with what it may query with.
bug queriesSaidAsCalls - $inspect 's/allowedTo\(in\.calls\)/allowedTo(in.queries)/'
# A query is logged, and is an event.
bug queryIsAnAction - $query 's/(\ta, err := encoded\(in\.asked\.call)/\t_ = in.act(ctx, \&inspectv1.Action{Method: "query", Target: p.PID.Proto()}, func(context.Context) error { return nil })\n$1/'
# A process is sent a query while it has one to answer.
bug queriesPileUp - $query 's/\tcase <-q\.turn:\n/\tdefault:\n/'
# The last of its line is sent it first.
bug lastInLineFirst - $query 's/close\(line\[0\]\.turn\)/close(line[len(line)-1].turn)/'
# A process is sent the query of a client that has given up already.
bug cancelledAsked - $query 's/\tcase <-q\.turn:\n\t\tif ctx\.Err\(\) == nil \{/\tcase <-q.turn:\n\t\tif true {/'
# A query whose client has given up is forgotten, though its process has it.
bug queryForgotten - $query 's/patient\{ctx, n\}/ctx/'
# Its process is not told the query's deadline.
bug queryDeadlineUntold - $query 's/patient\{ctx, n\}/patient{context.WithoutCancel(ctx), n}/'
# It waits for its answer once its node has stopped, for as long as its
# process runs.
bug queryOutlivesNode - $query 's/return p\.node\.Stopped\(\)/return nil/; s/\tif stopped\(p\.node\) \{/\tif false {/'
# However many wait for a process to answer the query before.
bug waitersUncapped - $query 's/case qs\.waiting == most:/case false:/'
# One that has waited is counted for good.
bug waitersKept - $query 's/\tqs\.waiting--\n//'
# However many processes have a query to answer.
bug questionsUncapped - $query 's/len\(line\) == 0 && len\(qs\.of\) == maxQuestions/false/'
# Those that wait for a process to answer the query before are counted as if
# they were asking it.
bug waitersCapped - $query 's/\tif err := (in\.asked\.put\([^\n]*\)); err != nil \{/\twaits, err := in.inspecting()\n\tif err != nil {\n\t\treturn nil, err\n\t}\n\terr = $1\n\twaits()\n\tif err != nil {/'
# A process whose query was one too many is sent no other.
bug refusedQueryKept - $query 's/\t\tin\.asked\.end\(p\.PID, q\)\n(\t\treturn nil, err\n)/$1/'
# So is one whose query met a panic in WithCaller's func.
bug callerPanicKept - $query 's/\tctx, _ = in\.told\(ctx\)\n//; s/\tdone, err := in\.inspecting\(\)\n/\tctx, _ = in.told(ctx)\n\tdone, err := in.inspecting()\n/'
# A panic in a hook is not told.
bug hookPanicHidden - $query 's/if a\.panicked != nil \{/if false {/'
# A query that its process cannot take is an event.
bug queryDeadLetters - $events 's/\tif h\.asked\.sent\(to, body\) \{/\tif false {/'
# So is nothing else that a process with a query to answer cannot take.
bug deadLettersHidden - $query 's/return len\(line\) > 0 && line\[0\]\.body == body/return len(line) > 0/'
# A process is not told who asked.
bug callerUntold - $actions 's/\treturn proc\.WithMetadata\(ctx, proc\.Metadata\{CallerKey: caller\}\), caller\n/\treturn ctx, caller\n/'
# A target on another node is looked up as one of this node.
bug remoteTarget - $server 's/\tif pid\.Node != n\.ID\(\)\.Name \{/\tif false \&\& pid.Node != n.ID().Name {/'
# A list goes on past the limit its client gave.
bug limitIgnored - $server 's/\t\tif listed == req\.GetLimit\(\)/\t\tif false \&\& listed == req.GetLimit()/'
# A response of a list holds however many processes there are.
bug unboundedList - $server 's/len\(c\.next\.Processes\) == chunkProcesses \|\| //'
# And however many bytes they take.
bug unboundedBytes - $server 's/ \|\| c\.size > 0 && c\.size\+bytes > chunkBytes-chunkOverhead//'
# A list reads every process as it begins, and holds them all.
bug listHeld - $server 's/\t\treturn n\.All\(\)\n/\t\treturn slices.Values(n.Processes())\n/'
# A list that names its PIDs is of every process.
bug pidsIgnored - $server 's/\tif len\(pids\) == 0 \{/\tif true {/'
# It reads every process for those it names.
bug pidsAmongAll - $server 's/for _, pid := range pids \{\n\t\t\tif p, runs := n\.Process\(pid\); runs && !yield\(p\) \{/for p := range n.All() {\n\t\t\tif slices.Contains(pids, p.PID) \&\& !yield(p) {/'
# It names one twice, and has it twice.
bug pidsTwice - $server 's/return slices\.Compact\(pids\), nil/return pids, nil/'
# It is in the order its PIDs came in.
bug pidsAsGiven - $server 's/\tslices\.SortFunc\(pids, .*?\n\t\}\)\n//s; s/\t"cmp"\n//'
# It names however many its client sends.
bug pidsUnbounded - $server 's/if len\(ps\) > maxPIDs \{/if false {/'
# The process that a response has no room for goes into the next as it was
# before that response was sent.
bug heldOver - $server 's/\t\t\tp, runs := n\.Process\(p\.PID\)\n.*?\t\t\tc\.tryPut\(p\)\n/\t\t\tc.tryPut(p)\n/s'
# Lists at once are not capped.
bug uncappedLists - $server 's/\tselect \{\n\tcase in\.lists <- struct\{\}\{\}:\n\t\tdefer func\(\) \{ <-in\.lists \}\(\)\n\tdefault:\n\t\treturn status\.Errorf\(codes\.ResourceExhausted, "inspect: %d lists run already", cap\(in\.lists\)\)\n\t\}\n//'
# The node looks at its mailboxes for every client that asks at once.
bug looksAtOnce - $server 's/\t\tselect \{\n\t\tcase in\.looks <- .*?\n\t\t\}\n//s; s/\t\t<-in\.looks\n//'
# It looks at them for one that does not ask.
bug mailboxesUnasked - $server 's/if req\.GetIncludeMailboxes\(\) \{/if true {/'
# The fullest mailbox is said to be the deepest.
bug fullestIsDeepest - $convert 's/Fullest: some\(m\.Fullest\)/Fullest: some(m.Deepest)/'
# A process with a long label makes its node too large to say anything.
bug longLabelsOfMailboxes - $convert 's/clip\(p\.Label\)/p.Label/'
# No process is shown as one with no PID.
bug noneIsSome - $convert 's/\t\tif p\.PID == \(proc\.PID\{\}\) \{/\t\tif false {/'
# A list that could not send one of its responses ends as a whole one.
bug partAsWhole - $server 's/(\n\t\t\tif err := c\.flush\(\); err != nil \{\n\t\t\t\treturn) err\n/$1 nil\n/; s/\n\treturn c\.flush\(\)\n/\n\t_ = c.flush()\n\treturn nil\n/'
# Nor does a sorted one say so.
bug sortedPartAsWhole - $server 's/(\n\t\t\t\tif err := c\.flush\(\); err != nil \{\n\t\t\t\t\treturn) err\n/$1 nil\n/; s/\n\t\treturn c\.flush\(\)\n/\n\t\t_ = c.flush()\n\t\treturn nil\n/'
# A sorted list holds as many processes as its client says.
bug sortedUnbounded - $server 's/limit == 0 \|\| limit > maxSorted/limit == 0/'
# A list sorted by what this Inspector does not know comes by PID.
bug orderUnknown - $server 's/\tcase !sorted && req\.GetOrder\(\) != inspectv1\.Order_ORDER_UNSPECIFIED:/\tcase false:/'
# A sorted list has processes with none of what it is sorted by.
bug zeroSorted - $top 's/much <= 0 \|\| //'
# It has the first processes that match, not those with the most.
bug firstFound - $top 's/if much > held\[0\]\.much \{/if false {/'
# A process that comes in for the last is taken for the last.
bug heapUnfixed - $top 's/\t\t\t\theap\.Fix\(&held, 0\)\n//'
# Processes with as much come in any order.
bug tiesAnyhow - $top 's/cmp\.Compare\(h\[j\]\.info\.PID\.ID, h\[i\]\.info\.PID\.ID\)/0/'
# A sorted list does not say that others follow.
bug moreUnsaid - $top 's/\t\t\tmore = true\n//'
# A list by the age of a call is by its age as each process was read, which
# is not what the list shows.
bug ageAsRead - $top 's/math\.MaxInt64 - p\.Calls\[0\]\.Since\.UnixNano\(\)[^\n]*/int64(time.Since(p.Calls[0].Since))/; s/\t"math"\n/\t"time"\n/'
# A list by the age of a message is by how many there are.
bug wrongOrder - $top 's/int64\(p\.Mailbox\.OldestAge\)/int64(p.Mailbox.Depth)/'
# Inspect calls at once are not capped.
bug uncappedInspects - $query 's/\tselect \{\n\tcase in\.inspects <- struct\{\}\{\}:\n.*?\n\t\}\n\}/\treturn func() {}, nil\n}/s'
# A query or an inspect call waits as long as its client says.
bug inspectsWaitLong - $query 's/min\((cmp\.Or\(.*?\)), maxInspectWait\)/$1/'
# Watches at once are not capped.
bug uncappedWatches - $events 's/\tselect \{\n\tcase in\.watches <- struct\{\}\{\}:\n\t\tdefer func\(\) \{ <-in\.watches \}\(\)\n\tdefault:\n\t\treturn status\.Errorf\(codes\.ResourceExhausted, "inspect: %d watches run already", cap\(in\.watches\)\)\n\t\}\n//'
# A watch outlives its node.
bug outlivesNode EndsWithNode $events 's/\t\tcase <-stop:\n\t\t\tstop = nil [^\n]*\n//'
# The kinds asked for are ignored.
bug kindsIgnored Kinds $events 's/len\(req\.GetKinds\(\)\) > 0 && !kinds/false \&\& !kinds/'
# A position of another incarnation is taken as this one's.
bug incarnationIgnored GapFirst $events 's/\t\tcase from\.GetIncarnation\(\) != inc:\n\t\t\tpos, gap = 0, true[^\n]*\n//'
# Exit takes proc's own reasons.
bug reservedReasons - $actions 's/\tcase slices\.Contains\(reserved, reason\):/\tcase false \&\& slices.Contains(reserved, reason):/'
# An action is not an event.
bug actionUnrecorded - $actions 's/\tin\.events\.add\(inspectv1\.EventKind_EVENT_KIND_ACTION, [^\n]*\n//'
# A handler's error reads as the sentinel its text names.
bug sentinelFirst - $actions 's/\tif re, ok := errors\.AsType\[\*proc\.RemoteError\]\(err\); ok \{\n\t\treturn status\.Error\(codes\.Unknown, re\.Msg\)\n\t\}\n//'
# An action is not logged.
bug actionUnlogged - $actions 's/\tin\.log\.LogAttrs\(.*?a\.GetError\(\)\)\)\n/\t_ = slog.LevelInfo\n/s'
# An Exit's reason goes into the ring whatever its length.
bug longReasons - $actions 's/\tcase len\(reason\) > maxText:\n\t\treturn nil, status\.Errorf\(codes\.InvalidArgument, "inspect: a reason of %d bytes, over %d", len\(reason\), maxText\)\n//'
# A call with no deadline of its own waits for ever.
bug callUnbounded - $actions 's/\tctx, cancel := context\.WithTimeout\(ctx, maxCallWait\)/\tctx, cancel := context.WithCancel(ctx)/'
# Text goes on the wire as it is, valid UTF-8 or not.
bug rawText - $convert 's/\{ return strings\.ToValidUTF8\(s, "\\uFFFD"\) \}/{ return strings.Clone(s) }/'
# The name that a process calls goes out as the application gave it.
bug rawCallName - $convert 's/Name: clip\(c\.Name\)/Name: c.Name/'
# So does the name of the node it calls.
bug rawCallNode - $convert 's/\t\tc\.To\.Node = clip\(c\.To\.Node\)\n//'
# A process does not show the calls it is waiting on.
bug callsHidden - $convert 's/\t\tCalls: +callsTo\(p\.Calls\),\n//'
# Or how many it has not answered.
bug unansweredHidden - $convert 's/\t\tUnanswered: +uint32\(p\.Unanswered\),\n//'
target=FuzzTunnel
# A watch's frames go out under the ID of the request taken last.
bug crossedAnswers Answered $tunnel 's/(\trunning map\[uint64\]context\.CancelFunc\n)/$1\tlatest  uint64\n/; s/(\tt\.running\[id\] = cancel\n)/$1\tt.latest = id\n/; s/return t\.sendLocked\(id, answer\(resp\)\)/t.mu.Lock()\n\t\t\tlatest := t.latest\n\t\t\tt.mu.Unlock()\n\t\t\treturn t.sendLocked(latest, answer(resp))/'
# A cancel ends no request.
bug cancelIgnored Cancelled $tunnel 's/\t\tif running \{\n\t\t\tcancel\(\)\n\t\t\}\n//'
# The waits before connecting again are drawn in whole seconds, so nodes
# whose streams ended together connect again together.
bug lockstepReconnect - $tunnel 's/\t\twait := jitter\(ceiling\)\n/\t\twait := jitter(ceiling\/time.Second) * time.Second\n/'
# The stream ends with ConnectTo's ctx, cut where its side would close.
bug quitCuts - $tunnel 's/context\.WithCancelCause\(context\.WithoutCancel\(ctx\)\)/context.WithCancelCause(ctx)/'
# A ctx already done dials, and a stream opens.
bug doneDials - $tunnel 's/\tif ctx\.Err\(\) != nil \{\n\t\treturn context\.Cause\(ctx\)\n\t\}\n//'
# The dial is blind to ConnectTo's ctx.
bug dialPastQuit - $tunnel 's/\t\tcase <-ctx\.Done\(\):\n\t\t\tcancel\(context\.Cause\(ctx\)\)\n//'
# So is the stream: it closes its side only once the node stops.
bug quitUnheard - $tunnel 's/\t\tcase <-quit\.Done\(\):\n\t\t\tcause, quitting = context\.Cause\(quit\), true\n//'
# The requests running go on once it is done, and the side stays open.
bug quitLeavesRequests - $tunnel 's/\t\tif quitting \{/\t\tif false \&\& quitting {/'
# The node does not tell the console it leaves, which then takes its cut
# for a death.
bug leavesUnsaid Left $tunnel 's/s\.Leave\(lctx, &inspectv1\.LeaveRequest\{Hello: hello\}\)/error(nil)/'
# The Hello does not say that the node leaves.
bug helloSilent Hello $tunnel 's/, Leaves: true//'
# A console that does not know Leave is logged as one that did not hear it.
bug unknownLeaveLogged - $tunnel 's/ \&\& status\.Code\(err\) != codes\.Unimplemented//'
# The Leave goes out before the Hello, of a stream the console knows nothing
# of yet.
bug leaveBeforeHello - $tunnel 's/if !<-greeted \|\|/if false \&\& !<-greeted ||/'
# The Leave waits for the requests to end, which one stuck sending never does.
bug leaveLate - $tunnel 's/if !<-greeted \|\|/if t.wg.Wait(); !<-greeted ||/'
# A Leave from a node whose stream was cut as it stopped, or as its Hello
# went out.
bug leaveAfterCut - $tunnel 's/if !<-greeted \|\| ctx\.Err\(\) != nil \{/if !<-greeted {/'
# A console that does not answer the Leave holds the node's stop for ever.
bug leaveUnbounded - $tunnel 's/context\.WithTimeout\(context\.WithoutCancel\(quit\), closeWait\)/context.WithTimeout(context.WithoutCancel(quit), time.Hour)/'
# A Leave the console has yet to answer holds the node though the console
# has ended the stream.
bug leaveNotMoot - $tunnel 's/\t\t\tstop\(\) \/\/ the console closed the stream[^\n]*\n//'
# A Leave cancelled as the stream is cut, for the console to miss.
bug cutLeaveMoot - $tunnel 's/ \&\& errors\.Is\(context\.Cause\(ctx\), io\.EOF\)//'
# A moot Leave is logged as one the console did not hear.
bug mootLeaveLogged - $tunnel 's/ \&\& !errors\.Is\(lctx\.Err\(\), context\.Canceled\)//'
# Every stream of a node has the same number, so a console takes the Leave
# of one for another's.
bug streamNumberFixed - $tunnel 's/Stream: rand\.Uint64\(\)/Stream: 1/'

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]

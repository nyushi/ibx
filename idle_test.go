package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func indexedServer(t *testing.T, d daemonServer) daemonServer {
	t.Helper()
	idx, err := newIdleIndex(d.root)
	if err != nil {
		t.Fatal(err)
	}
	d.index = idx
	return d
}

func TestIdleRecovery(t *testing.T) {
	d := stage2Server(t)
	run := func(args ...string) string { return d.stage2Run(t, "box", 0, nil, args...) }
	run("put", "--id", "a", "old")
	run("take", "--hold")
	run("put", "--id", "b", "next")
	d = indexedServer(t, d)
	run("release", "a")
	requireText(t, run("take", "--max", "1"), "old")
	run("put", "--id", "c", "latest")
	requireText(t, run("take", "--hold"), "next", "latest")
	run("ack", "b", "--note", "ready")
	d.index = nil
	requireText(t, run("list", "--done"), "ready")
	requireText(t, run("list", "--holding"), "latest")
}

func TestIdleWake(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	box := filepath.Join(d.root, "box")
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var out strings.Builder
	o := options{root: d.root, box: box, index: d.index, wake: d.wake, command: "wait", format: "tsv", poll: 1, invocation: invocation{ctx: ctx, stdout: &out, stderr: io.Discard}}
	done := make(chan error, 1)
	go func() { _, err := execute(o); done <- err }()
	for {
		d.index.mu.Lock()
		subscribed := d.index.box(box).changed != nil
		d.index.mu.Unlock()
		if subscribed {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("no subscription")
		}
		time.Sleep(time.Millisecond)
	}
	d.stage2Run(t, "box", 0, nil, "send", "hello")
	if err := <-done; err != nil || ctx.Err() != nil || !strings.Contains(out.String(), "hello") {
		t.Fatalf("wait: %q %v %v", out.String(), err, ctx.Err())
	}
	ch := d.index.watch(box)
	d.stage2Run(t, "box", 0, nil, "own", "claim", "--as", "alice")
	select {
	case <-ch:
	default:
		t.Fatal("missed owner wake")
	}
}

func TestIdleScheduled(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.stage2Run(t, "a", 0, nil, "send", "--at", "+200ms", "--id", "first", "first")
	d = indexedServer(t, d)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	o := options{root: d.root, index: d.index, wake: d.wake, invocation: invocation{ctx: ctx}}
	go func() { defer close(done); sweepNotifications(ctx, o) }()
	defer func() { cancel(); <-done }()
	for _, box := range []string{"a", "b"} {
		if box == "b" {
			d.stage2Run(t, box, 0, nil, "send", "--at", "+100ms", "--id", "second", "second")
		}
		out := d.stage2Run(t, box, 0, nil, "wait", "--timeout", "3")
		if out == "" {
			t.Fatal("missing delivery")
		}
	}
}

func TestIdleConcurrent(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	dir := filepath.Join(d.root, "box")
	if err := setup(dir, false); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	o := options{box: dir, index: d.index, root: d.root, maximum: 1, format: "tsv", invocation: invocation{ctx: d.stopping, stdout: io.Discard, stderr: io.Discard}}
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := storeMessage(o, fmt.Sprint(i), []byte("data"), true); err != nil {
				t.Error(err)
			}
			if _, err := take(o); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	o.maximum = 0
	if _, err := take(o); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(filepath.Join(dir, "done"))
	if err != nil || len(files) != 20 {
		t.Fatalf("done=%d, err=%v", len(files), err)
	}
}

func TestIdleRenewal(t *testing.T) {
	for _, tc := range []struct {
		ttl  float64
		want time.Duration
	}{{0, time.Second}, {30, 10 * time.Second}, {1800, time.Minute}} {
		if got := idleDelay(&owner{TTL: tc.ttl}); got != tc.want {
			t.Fatal(got)
		}
	}
}

func BenchmarkIdleDrain(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("exclusive=%t", enabled), func(b *testing.B) {
			root := b.TempDir()
			box := filepath.Join(root, "box")
			if err := setup(box, false); err != nil {
				b.Fatal(err)
			}
			o := options{root: root, box: box, maximum: 1, format: "tsv", invocation: invocation{ctx: context.Background(), stdout: io.Discard}}
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				for j := 0; j < 200; j++ {
					if err := os.WriteFile(filepath.Join(box, "pending", fmt.Sprintf("%03d.msg", j)), []byte("msg"), 0600); err != nil {
						b.Fatal(err)
					}
				}
				if enabled {
					var err error
					o.index, err = newIdleIndex(root)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for j := 0; j < 200; j++ {
					if n, err := take(o); err != nil || n != 1 {
						b.Fatalf("n=%d err=%v", n, err)
					}
				}
			}
		})
	}
}

func TestIdleStreamOwner(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.stage2Run(t, "box", 0, nil, "own", "claim", "--as", "alice")
	path := filepath.Join(d.root, "box")
	read := func() int64 {
		rec, err := readOwner(path)
		if err != nil || rec == nil {
			t.Fatalf("owner: %v", err)
		}
		return rec.RenewedAt
	}
	start := read()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	o := options{box: path, root: d.root, command: "stream", index: d.index, as: "alice", poll: 1, invocation: invocation{stdout: io.Discard, stderr: io.Discard, ctx: ctx}}
	done := make(chan error, 1)
	go func() { _, err := execute(o); done <- err }()
	for read() == start {
		if ctx.Err() != nil {
			t.Fatal("stream did not renew")
		}
		time.Sleep(time.Millisecond)
	}
	renewed := read()
	time.Sleep(1200 * time.Millisecond)
	if read() != renewed {
		t.Fatal("unexpected idle owner write")
	}
	d.stage2Run(t, "box", 0, nil, "own", "pass", "--as", "alice", "--to", "bob")
	select {
	case err := <-done:
		if e, ok := err.(*exitError); !ok || e.code != 5 {
			t.Fatalf("expected ownership loss, got %v", err)
		}
	case <-ctx.Done():
		t.Fatal("stream missed handoff")
	}
}

func TestIdleRegistry(t *testing.T) {
	d := stage2Server(t)
	d.stage2Run(t, "old", 0, nil, "put", "one")
	d = indexedServer(t, d)
	o := options{root: d.root, index: d.index}
	old := filepath.Join(d.root, "old")
	boxes, scheduled := o.sweepBoxes()
	if len(boxes) != 1 || len(scheduled) != 1 || scheduled[0] != old {
		t.Fatalf("startup: %v %v", boxes, scheduled)
	}
	d.stage2Run(t, "new", 0, nil, "send", "--at", "+1h", "later")
	boxes, scheduled = o.sweepBoxes()
	if len(boxes) != 2 || len(scheduled) != 1 || scheduled[0] != filepath.Join(d.root, "new") {
		t.Fatalf("scheduled: %v %v", boxes, scheduled)
	}
	if _, scheduled = o.sweepBoxes(); len(scheduled) != 0 {
		t.Fatalf("unexpected rescan: %v", scheduled)
	}
}

func TestIdleExplicitPoll(t *testing.T) {
	o, err := parse([]string{"--box", "box", "stream", "--poll", "0.5"}, invocation{cwd: t.TempDir()})
	if err != nil || !o.explicitPoll || o.poll != 0.5 {
		t.Fatalf("poll: %v %v %v", o.explicitPoll, o.poll, err)
	}
}

func TestScheduledConflictWake(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.stage2Run(t, "box", 0, nil, "put", "--id", "x", "old")
	o := options{root: d.root, box: filepath.Join(d.root, "box"), index: d.index, wake: d.wake}
	d.index.markScheduled(o.box)
	o.sweepBoxes()
	for len(d.wake) > 0 {
		<-d.wake
	}
	_, err := publishScheduled(&o, scheduledEntry{id: "x"})
	if err != errSkip {
		t.Fatal(err)
	}
	// Take before deliverScheduled handles the conflict.
	d.stage2Run(t, "box", 0, nil, "take")
	select {
	case <-d.wake:
	default:
		t.Fatal("missed retry wake")
	}
}

func TestShortLease(t *testing.T) {
	for _, ttl := range []float64{0.3, 1, 2} {
		if delay := idleDelay(&owner{TTL: ttl}); delay > sleepDuration(ttl)/3 {
			t.Errorf("ttl %v delay %v", ttl, delay)
		}
	}
}

func TestRunLeaseWake(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.stage2Run(t, "box", 0, nil, "own", "claim", "--as", "a")
	ch := d.index.watch(filepath.Join(d.root, "box"))
	d.stage2Run(t, "box", 0, nil, "own", "run", "--as", "a", "--ttl", "0.3", "--", "/bin/true")
	select {
	case <-ch:
	default:
		t.Fatal("stream missed TTL change")
	}
}

func TestIdleScheduledTakeDuringSweep(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.stage2Run(t, "box", 0, nil, "send", "--at", "+0s", "--id", "same", "scheduled")
	d.stage2Run(t, "box", 0, nil, "put", "--id", "same", "pending")
	<-d.wake

	o := options{root: d.root, index: d.index}
	_, scheduled := o.sweepBoxes()
	if len(scheduled) != 1 {
		t.Fatalf("scheduled boxes: %v", scheduled)
	}
	o.box = scheduled[0]
	found, err := scheduledEntries(o.box)
	if err != nil || len(found) != 1 {
		t.Fatalf("scheduled entries: %v, error: %v", found, err)
	}
	if _, err := publishScheduled(&o, found[0]); err != errSkip {
		t.Fatalf("publication should encounter the pending copy: %v", err)
	}
	eq(t, d.stage2Run(t, "box", 0, nil, "take"), "same\tpending\n")
	select {
	case <-d.wake:
	default:
		t.Fatal("take did not wake scheduler while the box was being scanned")
	}
}

func TestIdleCachesEmptyPending(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	o := options{box: filepath.Join(d.root, "box"), index: d.index}
	if err := setup(o.box, false); err != nil {
		t.Fatal(err)
	}
	if _, err := o.pendingEntries(); err != nil {
		t.Fatal(err)
	}
	d.index.mu.Lock()
	cached := d.index.box(o.box).pending
	d.index.mu.Unlock()
	if cached == nil || len(cached) != 0 {
		t.Fatalf("empty pending scan was not cached: %#v", cached)
	}
	d.stage2Run(t, "box", 0, nil, "put", "--id", "item", "new")
	eq(t, d.stage2Run(t, "box", 0, nil, "take"), "item\tnew\n")
	d.index.mu.Lock()
	cached = d.index.box(o.box).pending
	d.index.mu.Unlock()
	if cached == nil || len(cached) != 0 {
		t.Fatalf("last take did not retain an empty snapshot: %#v", cached)
	}
}

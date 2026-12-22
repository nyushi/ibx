package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func checkNoOpens(t *testing.T, paths ...string) func() {
	t.Helper()
	fd, e := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { syscall.Close(fd) })
	for _, p := range paths {
		if _, e = syscall.InotifyAddWatch(fd, p, syscall.IN_OPEN); e != nil {
			t.Fatal(e)
		}
	}
	return func() {
		t.Helper()
		var buf [4096]byte
		if n, e := syscall.Read(fd, buf[:]); e != syscall.EAGAIN {
			t.Errorf("unexpected open events (%d bytes, %v) under %s", n, e, paths[0])
		}
	}
}

func TestExclusiveScan(t *testing.T) {
	d := indexedServer(t, stage2Server(t))
	d.initJobs()
	d.stage2Run(t, "a", 0, nil, "list")
	var paths []string
	for i := 0; i < 32; i++ {
		p := filepath.Join(d.root, fmt.Sprint(i))
		if e := os.Mkdir(p, 0700); e != nil {
			t.Fatal(e)
		}
		paths = append(paths, p)
	}
	check := checkNoOpens(t, paths...)
	d.stage2Run(t, "", 0, nil, "status")
	check()
	d.stage2Run(t, "", 0, nil, "own", "list", "--as", "me")
	check()
}

func TestExclusiveParity(t *testing.T) {
	plain := stage2Server(t)
	plain.initJobs()
	for _, b := range []string{"a", "a/box", "a-2", "old"} {
		plain.stage2Run(t, b, 0, nil, "own", "claim", "--as", "me")
	}
	d := indexedServer(t, plain)
	d.index.watch(filepath.Join(d.root, "ghost"))
	d.stage2Run(t, "", 0, nil, "archive", "old")
	d.stage2Run(t, "new", 0, nil, "own", "claim", "--as", "me")
	for _, args := range [][]string{{"status"}, {"boxes"}, {"boxes", "--all"}, {"own", "list", "--as", "me"}} {
		eq(t, d.stage2Run(t, "", 0, nil, args...), plain.stage2Run(t, "", 0, nil, args...))
	}
}

func TestExclusiveJobs(t *testing.T) {
	d := indexedServer(t, jobFixture(t, map[string]any{}))
	jobScript(t, d, "exit 1")
	jobSet(t, d, "watch")
	now := time.Now()
	tick := func(at time.Time) { d.jobTick(context.Background(), at); d.jobWait() }
	tick(now)
	d.initJobs()
	tick(now.Add(time.Second))
	check := checkNoOpens(t, filepath.Join(d.root, "jobs"))
	tick(now.Add(2 * time.Second))
	check()
	tick(now.Add(5 * time.Second))
	var state jobState
	if e := readJobJSON(d.jobFile("watch", ".state.json"), &state); e != nil || state.ConsecutiveFailures != 2 || state.NextRun.Sub(now) < 9*time.Second {
		t.Fatal(state, e)
	}
	d.stage2Invoke(t, 0, nil, "job", "rm", "watch")
	tick(now.Add(time.Minute))
	if _, e := os.Stat(d.jobFile("watch", ".state.json")); !os.IsNotExist(e) {
		t.Fatal(e)
	}
}

func TestExclusiveSweep(t *testing.T) {
	d := stage2Server(t)
	jobWrite(t, filepath.Join(d.root, "ibx.json"), `{"notify_cmd":"touch first"}`, 0600)
	var paths []string
	for i := 0; i < 24; i++ {
		b := filepath.Join(d.root, fmt.Sprint(i))
		if e := setup(b, false); e != nil {
			t.Fatal(e)
		}
		paths = append(paths, filepath.Join(b, "state"), filepath.Join(b, "pending"))
	}
	b := filepath.Join(d.root, "0")
	jobWrite(t, statePath(b), `{"retry_at":"2099-01-01T00:00:00Z"}`, 0600)
	d = indexedServer(t, d)
	o := options{root: d.root, index: d.index}
	o.sweepBoxes()
	check := checkNoOpens(t, paths...)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	sweepNotifications(ctx, o)
	check()
	d.stage2Run(t, "0", 0, nil, "send", "hello")
	jobAwaitFile(t, filepath.Join(d.root, "first"))
}

func TestExclusiveReplacement(t *testing.T) {
	d := indexedServer(t, jobFixture(t, map[string]any{}))
	d.initJobs()
	jobScript(t, d, `if [ "$1" = old ]; then touch started; exec /bin/sleep 15; fi
printf new`)
	jobSet(t, d, "watch", "--", "probe", "old")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); d.runJobs(ctx) }()
	defer func() { cancel(); <-done }()
	jobAwaitFile(t, filepath.Join(d.root, "started"))
	jobSet(t, d, "watch", "--once")
	jobAwaitFile(t, filepath.Join(d.root, "box", "pending"))
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, e := os.Stat(d.jobFile("watch", ".json")); os.IsNotExist(e) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	if got := jobBodies(t, d, "box"); len(got) != 1 || got[0] != "new" {
		t.Fatal(got)
	}
}

func TestExclusivePendingSymlink(t *testing.T) {
	d := stage2Server(t)
	target := t.TempDir()
	for _, name := range []string{"linked", "broken"} {
		box := filepath.Join(d.root, name)
		if err := os.Mkdir(box, 0700); err != nil {
			t.Fatal(err)
		}
		if name == "broken" {
			target = filepath.Join(target, "missing")
		}
		if err := os.Symlink(target, filepath.Join(box, "pending")); err != nil {
			t.Fatal(err)
		}
	}
	for _, server := range []daemonServer{d, indexedServer(t, d)} {
		eq(t, server.stage2Run(t, "", 0, nil, "boxes"), "linked\t0\t\n")
	}
}

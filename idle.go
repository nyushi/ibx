package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Only enabled for a root with one writer (the daemon). Files remain authoritative.
// Never acquire a filesystem lock while holding mu.
type idleIndex struct {
	mu    sync.Mutex
	boxes map[string]*idleBox
}

type idleBox struct {
	exists, archived bool
	changed          chan struct{}
	scheduled        bool    // may have scheduled files
	pending          []entry // immutable sorted snapshot, nil means unknown
	revision         uint64
}

func newIdleIndex(root string) (*idleIndex, error) {
	idx := &idleIndex{boxes: make(map[string]*idleBox)}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() {
		return idx, err
	}
	err = walkBoxes(root, func(box string) {
		idx.boxes[box] = &idleBox{scheduled: true, exists: true, archived: archived(box)}
	}, func(box string) {
		// Reuse the startup directory read. Non-empty queues stay lazy.
		if b := idx.boxes[box]; b != nil {
			b.pending = []entry{}
		}
	})
	return idx, err
}

func (idx *idleIndex) box(path string) *idleBox {
	b := idx.boxes[path]
	if b == nil {
		b = &idleBox{}
		idx.boxes[path] = b
	}
	return b
}

// Subscribe BEFORE checking the queue. Closing the channel wakes all current
// readers; only the normal locked rename decides which reader takes a message.
func (idx *idleIndex) watch(path string) <-chan struct{} {
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.box(path)
	if b.changed == nil {
		b.changed = make(chan struct{})
	}
	return b.changed
}

func (idx *idleIndex) signal(path string) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.box(path)
	if b.changed != nil {
		close(b.changed)
		b.changed = nil
	}
}

// Called under the pending lock, immediately after publication or removal.
func (idx *idleIndex) update(path, removed string) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	b := idx.box(path)
	b.revision++
	if removed != "" && len(b.pending) > 0 && b.pending[0].id == removed {
		b.pending = b.pending[1:]
	} else {
		b.pending = nil
	}
	if removed == "" && b.changed != nil {
		close(b.changed)
		b.changed = nil
	}
}

func (o options) pendingEntries() ([]entry, error) {
	idx := o.index
	dir := filepath.Join(o.box, "pending")
	if idx == nil {
		return entries(dir)
	}
	idx.mu.Lock()
	b := idx.box(o.box)
	snapshot, revision := b.pending, b.revision
	idx.mu.Unlock()
	if snapshot != nil {
		return snapshot, nil
	}
	es, err := entries(dir)
	if err == nil {
		if es == nil {
			es = []entry{}
		}
		idx.mu.Lock()
		// A publication or removal during the scan invalidates its snapshot.
		if b.revision == revision {
			b.pending = es
		}
		idx.mu.Unlock()
	}
	return es, err
}

func (idx *idleIndex) markScheduled(path string) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.box(path).scheduled = true
}

func (idx *idleIndex) hasScheduled(path string) bool {
	if idx == nil {
		return true
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return idx.box(path).scheduled
}

// Both background passes share a single directory walk in compatibility mode.
// In exclusive mode the scheduler consumes dirty bits before doing I/O, so
// a concurrent send can always request another pass.
func (o options) sweepBoxes() (boxes, scheduled []string) {
	if o.index == nil {
		if err := eachBox(o.root, func(box string) { boxes = append(boxes, box) }); err != nil {
			fmt.Fprintln(os.Stderr, "box scan:", err)
		}
		return boxes, boxes
	}
	idx := o.index
	idx.mu.Lock()
	for path, b := range idx.boxes {
		if !b.exists || filepath.IsAbs(relativeBox(o.root, path)) {
			continue
		}
		boxes = append(boxes, path)
		if b.scheduled {
			scheduled = append(scheduled, path)
			b.scheduled = false
		}
	}
	idx.mu.Unlock()
	sort.Strings(boxes)
	return boxes, scheduled
}

// Register only after setup succeeds. A watch alone does not create a box.
func (idx *idleIndex) setup(path string, holding bool) error {
	if err := setup(path, holding); err != nil || idx == nil {
		return err
	}
	idx.mu.Lock()
	b := idx.box(path)
	exists := b.exists
	idx.mu.Unlock()
	if !exists {
		archive := archived(path)
		children, e := os.ReadDir(filepath.Join(path, "pending"))
		idx.mu.Lock()
		if !b.exists {
			b.archived = archive
			b.exists = true
			if e == nil && len(children) == 0 {
				b.pending = []entry{}
			}
		}
		idx.mu.Unlock()
	}
	return nil
}

func (o options) isArchived(path string) bool {
	if o.index == nil {
		return archived(path)
	}
	o.index.mu.Lock()
	defer o.index.mu.Unlock()
	return o.index.box(path).archived
}

func (o options) eachBox(visit func(string)) error {
	if o.index == nil {
		return eachBox(o.root, visit)
	}
	var boxes []string
	o.index.mu.Lock()
	for path, b := range o.index.boxes {
		if b.exists && !filepath.IsAbs(relativeBox(o.root, path)) {
			boxes = append(boxes, strings.ReplaceAll(path, "/", "\x00"))
		}
	}
	o.index.mu.Unlock()
	// WalkDir compares path components: a/box precedes a-2.
	sort.Strings(boxes)
	for _, box := range boxes {
		visit(strings.ReplaceAll(box, "\x00", "/"))
	}
	return nil
}

func idleDelay(rec *owner) time.Duration {
	ttl := sleepDuration(rec.TTL)
	if ttl <= 0 {
		return time.Second
	}
	return max(time.Nanosecond, min(time.Minute, ttl/3))
}

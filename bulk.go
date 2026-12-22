package main

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func absolute(dir, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(dir, path)
}

func (o options) bulkOwner() bool {
	return o.command == "own" && (o.sub == "list" || o.sub == "pass-all" || o.sub == "drop-all")
}

func eachBox(root string, visit func(string)) error {
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() {
		return err
	}
	return walkBoxes(root, visit, nil)
}

func walkBoxes(path string, visit func(string), empty func(string)) error {
	children, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	if empty != nil && len(children) == 0 && filepath.Base(path) == "pending" {
		empty(filepath.Dir(path))
	}
	for _, child := range children {
		if child.Name() != "pending" {
			continue
		}
		isDir := child.IsDir()
		if child.Type()&fs.ModeSymlink != 0 {
			info, e := os.Stat(filepath.Join(path, "pending"))
			isDir = e == nil && info.IsDir()
		}
		if isDir {
			visit(path)
		}
		break
	}
	for _, child := range children {
		if child.IsDir() {
			if err := walkBoxes(filepath.Join(path, child.Name()), visit, empty); err != nil {
				return err
			}
		}
	}
	return nil
}

func relativeBox(root, box string) string {
	rel, e := filepath.Rel(root, box)
	if e != nil || rel == ".." || strings.HasPrefix(rel, "../") {
		return box
	}
	return rel
}

func bulkOwner(o options) (int, error) {
	code := 0
	var outputErr error
	err := o.eachBox(func(box string) {
		if outputErr != nil || o.isArchived(box) {
			return
		}
		path := relativeBox(o.root, box)
		var rec *owner
		var unread int
		// Read the record atomically, including for boxes whose lock cannot
		// be opened. A matching owner must get a result for those boxes too.
		rec, e := readOwner(box)
		if e == nil && (rec == nil || rec.Name != o.as) {
			return
		}
		switch {
		case e != nil:
		case o.sub == "list":
			e = locked(box, func() error {
				var err error
				rec, err = readOwner(box)
				if err != nil || rec == nil || rec.Name != o.as {
					return err
				}
				es, err := entries(filepath.Join(box, "pending"))
				unread = len(es)
				return err
			})
			if e == nil && rec != nil && rec.Name == o.as {
				if o.format == "json" {
					outputErr = json.NewEncoder(o.stdout).Encode(struct {
						Box    string `json:"box"`
						Owner  string `json:"owner"`
						Unread int    `json:"unread"`
					}{path, o.as, unread})
				} else {
					_, outputErr = fmt.Fprintf(o.stdout, "%s\t%d\n", path, unread)
				}
				return
			}
		default:
			perBox := o
			perBox.box, perBox.stdout = box, io.Discard
			if o.sub == "pass-all" {
				_, e = ownPass(perBox)
			} else {
				_, e = ownDrop(perBox)
			}
		}
		if o.sub == "list" {
			if e != nil {
				code = 1
				_, outputErr = fmt.Fprintf(o.stderr, "%s: %v\n", path, e)
			}
			return
		}
		result := "ok"
		if e != nil {
			code = 1
			result = e.Error()
		}
		_, outputErr = fmt.Fprintf(o.stdout, "%s\t%s\n", path, result)
	})
	if outputErr != nil {
		return 1, outputErr
	}
	return code, err
}

// Resolve existing symlinks even when the box itself has yet to be created.
func resolveBoxPath(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err == nil || !os.IsNotExist(err) {
		return resolved, err
	}
	if _, statErr := os.Lstat(path); !os.IsNotExist(statErr) {
		return "", err
	}
	parent := filepath.Dir(path)
	if parent == path {
		return "", err
	}
	resolved, err = resolveBoxPath(parent)
	return filepath.Join(resolved, filepath.Base(path)), err
}

func checkBoxRoot(root, box string) error {
	resolvedRoot, err := resolveBoxPath(root)
	if err != nil {
		return usageError(fmt.Sprintf("cannot resolve box %q within root %q: %v", box, root, err))
	}
	resolvedBox, err := resolveBoxPath(box)
	if err != nil {
		return usageError(fmt.Sprintf("cannot resolve box %q within root %q: %v", box, root, err))
	}
	rel, err := filepath.Rel(resolvedRoot, resolvedBox)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return usageError(fmt.Sprintf("box %q is outside root %q", box, root))
	}
	return nil
}

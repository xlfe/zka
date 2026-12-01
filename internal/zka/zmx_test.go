package zka

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestZMXHiddenSocketIsUnknown(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "zka-zmx-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	identity, err := zmxNamespace(dir)
	if err != nil {
		t.Fatal(err)
	}
	sock, err := net.Listen("unix", filepath.Join(dir, "hidden"))
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	inventory := zmxInventory{dir: dir, identity: identity, active: map[string]bool{"visible": true}}
	for name, want := range map[string]zmxLiveness{"visible": zmxAlive, "hidden": zmxUnknown, "absent": zmxGone} {
		if got := inventory.status(name); got != want {
			t.Errorf("%s liveness = %v, want %v", name, got, want)
		}
	}
}

func TestZMXNamespaceRejectsUnsafePaths(t *testing.T) {
	dir := t.TempDir()
	unsafe := filepath.Join(dir, "unsafe")
	if err := os.Mkdir(unsafe, 0750); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{unsafe, link, filepath.Join(dir, "missing"), "relative"} {
		if _, err := zmxNamespace(path); err == nil {
			t.Errorf("accepted unsafe namespace %s", path)
		}
	}
}

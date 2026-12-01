package zka

import (
	"bufio"
	"context"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type zmxLiveness uint8

const (
	zmxUnknown zmxLiveness = iota
	zmxAlive
	zmxGone
)

type zmxInventory struct {
	dir      string
	identity os.FileInfo
	active   map[string]bool
}

func zmxNamespace(dir string) (os.FileInfo, error) {
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("zmx.socket_dir must be an absolute path")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode() != os.ModeDir|0700 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return nil, fmt.Errorf("zmx socket directory %q must be owned by the effective UID with mode 0700", dir)
	}
	return info, nil
}

func zmxEnvironment(environment []string, dir string) []string {
	result := make([]string, 0, len(environment)+1)
	for _, entry := range environment {
		if !strings.HasPrefix(entry, "ZMX_") {
			result = append(result, entry)
		}
	}
	return append(result, "ZMX_DIR="+dir)
}

func runZMX(ctx context.Context, runner CommandRunner, cfg Config, args ...string) (string, string, error) {
	if _, err := zmxNamespace(cfg.ZMX.SocketDir); err != nil {
		return "", "", err
	}
	if configured, ok := runner.(configuredCommandRunner); ok {
		return configured.RunConfigured(ctx, cfg.ZMX.Command, args, commandOptions{Environment: zmxEnvironment(os.Environ(), cfg.ZMX.SocketDir)})
	}
	return "", "", fmt.Errorf("zmx command runner cannot set the managed environment")
}

func listZMXSessions(ctx context.Context, runner CommandRunner, cfg Config) (zmxInventory, error) {
	dir := cfg.ZMX.SocketDir
	before, err := zmxNamespace(dir)
	if err != nil {
		return zmxInventory{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, _, err := runZMX(callCtx, runner, cfg, "list", "--short")
	if err != nil {
		return zmxInventory{}, err
	}
	after, err := zmxNamespace(dir)
	if err != nil || !os.SameFile(before, after) {
		return zmxInventory{}, fmt.Errorf("zmx socket directory changed during discovery")
	}
	result := zmxInventory{dir: dir, identity: before, active: map[string]bool{}}
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 0 {
			result.active[fields[0]] = true
		}
	}
	return result, scanner.Err()
}

func (inventory zmxInventory) checkNamespace() error {
	current, err := zmxNamespace(inventory.dir)
	if err != nil {
		return err
	}
	if !os.SameFile(current, inventory.identity) {
		return fmt.Errorf("zmx socket directory changed since discovery")
	}
	return nil
}

func (inventory zmxInventory) status(name string) zmxLiveness {
	if inventory.checkNamespace() != nil {
		return zmxUnknown
	}
	if inventory.active[name] {
		return zmxAlive
	}
	if name == "" || name == "." || name == ".." || filepath.Base(name) != name {
		return zmxUnknown
	}
	_, err := os.Lstat(filepath.Join(inventory.dir, name))
	if !os.IsNotExist(err) {
		return zmxUnknown
	}
	if inventory.checkNamespace() != nil {
		return zmxUnknown
	}
	return zmxGone
}

func zmxSessionExists(ctx context.Context, cfg Config, name string) (bool, error) {
	inventory, err := listZMXSessions(ctx, ExecRunner{}, cfg)
	if err != nil {
		return false, err
	}
	switch inventory.status(name) {
	case zmxAlive:
		return true, nil
	case zmxGone:
		return false, nil
	default:
		return false, fmt.Errorf("zmx session %q is unreachable; retry once the backend responds", name)
	}
}

func (active zmxInventory) countAbsent(workspaces iter.Seq[*Workspace], listedBefore time.Time) (int, int) {
	establishedCount, absentCount := 0, 0
	for workspace := range workspaces {
		if workspace.RemoteHost != "" || workspace.DeletionPending {
			continue
		}
		for _, pane := range workspace.Panes {
			if !pane.BackendCreated || pane.BackendDead || pane.Retiring() || pane.Proposed() || !pane.UpdatedAt.Before(listedBefore) {
				continue
			}
			establishedCount++
			if active.status(pane.Backend.Ref) == zmxGone {
				absentCount++
			}
		}
	}
	return establishedCount, absentCount
}

func zmxAbsenceDeferred(established, absent int) bool {
	return absent >= 3 || (absent > 0 && absent == established)
}

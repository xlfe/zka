package zka

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
)

func TestRemoteAuthenticationRequiresExplicitRetry(t *testing.T) {
	for _, mode := range []string{"refused", "timeout", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			d, modePath, attemptsPath := authenticationTestDaemon(t, mode)
			api := NewAPI(d.paths)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			if mode == "cancelled" {
				go func() {
					// Cancel only after the helper has begun the signing attempt.
					for ctx.Err() == nil {
						if data, _ := os.ReadFile(attemptsPath); len(data) != 0 {
							cancel()
							return
						}
						time.Sleep(time.Millisecond)
					}
				}()
			}
			if err := api.RemoteCall(ctx, "origin.test", "list", nil, nil); err == nil {
				t.Fatal("unanswered authentication succeeded")
			}
			// Local API cancellation may return before the daemon releases its call.
			deadline := time.Now().Add(time.Second)
			for d.remotes.credentialTransportStatusForHost("origin.test").State != "authentication_required" && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			assertAuthenticationRequired(t, d)
			assertSSHAttempts(t, attemptsPath, "authenticate\n")

			// Keep a durable provider claim active and exercise both recovery and
			// direct background callers, which used to recreate discarded clients.
			d.mu.Lock()
			d.state.Workspaces[remoteWorkspaceIDForTest] = &Workspace{
				ID: remoteWorkspaceIDForTest, RemoteHost: "origin.test",
				CredentialClaim: &CredentialClaim{ProviderSource: "remote", OwnerNodeID: d.state.Node.ID},
			}
			d.mu.Unlock()
			background, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			for range 5 {
				d.reconnectCredentialProviders(background)
				if _, err := d.remotes.Call(background, "origin.test", "list", nil); err == nil {
					t.Fatal("background call cleared authentication failure")
				}
				if err := api.RemoteCallBackground(background, "origin.test", "list", nil, nil); err == nil {
					t.Fatal("background API call cleared authentication failure")
				}
			}
			assertSSHAttempts(t, attemptsPath, "authenticate\n")

			if err := os.WriteFile(modePath, []byte("success"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := api.RemoteCall(background, "origin.test", "list", nil, nil); err != nil {
				t.Fatalf("explicit reconnect: %v", err)
			}
			if err := api.RemoteCallBackground(background, "origin.test", "list", nil, nil); err != nil {
				t.Fatalf("reuse established control session: %v", err)
			}
			assertSSHAttempts(t, attemptsPath, "authenticate\nauthenticate\n")
		})
	}
}

func TestRemoteBackgroundStartupOnlyReusesSSH(t *testing.T) {
	for _, master := range []bool{false, true} {
		name := "missing_master"
		if master {
			name = "existing_master"
		}
		t.Run(name, func(t *testing.T) {
			d, modePath, attemptsPath := authenticationTestDaemon(t, "success")
			if master {
				if err := os.WriteFile(modePath+".master", nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := d.remotes.Call(ctx, "origin.test", "list", nil)
			if master && err != nil {
				t.Fatalf("authenticated master was not reused: %v", err)
			}
			if !master {
				if err == nil {
					t.Fatal("missing master unexpectedly succeeded")
				}
				assertAuthenticationRequired(t, d)
				_, _ = d.remotes.Call(ctx, "origin.test", "list", nil)
			}
			assertSSHAttempts(t, attemptsPath, "reuse\n")
		})
	}
}

func TestRemoteDisconnectDoesNotAuthenticateAgain(t *testing.T) {
	for _, mode := range []string{"drop", "drop-reuse"} {
		t.Run(mode, func(t *testing.T) {
			d, _, attemptsPath := authenticationTestDaemon(t, mode)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := NewAPI(d.paths).RemoteCall(ctx, "origin.test", "list", nil, nil)
			if mode == "drop-reuse" {
				if err != nil {
					t.Fatalf("recovery via authenticated master: %v", err)
				}
			} else {
				if err == nil {
					t.Fatal("reconnected without authenticated master")
				}
				assertAuthenticationRequired(t, d)
				_, _ = d.remotes.Call(ctx, "origin.test", "list", nil)
			}
			assertSSHAttempts(t, attemptsPath, "authenticate\nreuse\n")
		})
	}
}

func authenticationTestDaemon(t *testing.T, mode string) (*Daemon, string, string) {
	t.Helper()
	root := testRoot(t)
	modePath, attemptsPath := filepath.Join(root, "mode"), filepath.Join(root, "attempts")
	if err := os.WriteFile(modePath, []byte(mode), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO_WANT_ZKA_SSH_HELPER", "authentication")
	t.Setenv("GORACE", os.Getenv("GORACE")+" atexit_sleep_ms=0")
	t.Setenv("ZKA_TEST_SSH_MODE", modePath)
	t.Setenv("ZKA_TEST_SSH_ATTEMPTS", attemptsPath)
	d, err := newTestDaemon(t, root, quietRunner())
	if err != nil {
		t.Fatal(err)
	}
	d.config.SSH.Command = os.Args[0]
	d.config.SSH.Options = []string{"-test.run=TestZKASSHHelperProcess", "--", "-o", "ControlMaster=auto", "-o", "ProxyCommand=custom-proxy"}
	serveTestDaemon(t, d)
	return d, modePath, attemptsPath
}

func assertSSHAttempts(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("SSH attempts = %q, %v; want %q", got, err, want)
	}
}

func assertAuthenticationRequired(t *testing.T, d *Daemon) {
	t.Helper()
	status := d.remotes.credentialTransportStatusForHost("origin.test")
	if status.State != "authentication_required" || !status.NextRetryAt.IsZero() || !strings.Contains(status.LastError, "zka workspace list --origin origin.test") {
		t.Fatalf("transport state = %#v", status)
	}
}

// Simulate an SSH client and count the attempts that would ask an agent to
// sign. A reuse-only invocation cannot authenticate when the master is gone.
func runAuthenticationSSHHelper() {
	modePath := os.Getenv("ZKA_TEST_SSH_MODE")
	data, _ := os.ReadFile(modePath)
	mode := string(data)
	reuse := slices.Contains(os.Args, "ProxyCommand=false")
	host := "origin.test"
	for i := 1; i+1 < len(os.Args); i++ {
		if os.Args[i] == "--" {
			host = os.Args[i+1]
		}
	}
	master := modePath + ".master"
	if host != "origin.test" {
		master += "." + host
	}
	if slices.Contains(os.Args, "check") {
		if !reuse {
			os.Exit(3)
		}
		if _, err := os.Stat(master); err != nil {
			os.Exit(255)
		}
		os.Exit(0)
	}
	paneChannel := slices.Contains(os.Args, "remote-attach")
	attempt := "authenticate\n"
	if reuse {
		if !slices.Equal(os.Args[1:5], []string{"-o", "ControlMaster=no", "-o", "ProxyCommand=false"}) {
			os.Exit(3)
		}
		attempt = "reuse\n"
	}
	if paneChannel && reuse {
		if os.Remove(modePath+".drop-before-pane") == nil {
			_ = os.Remove(master)
		}
		attempt = "pane " + os.Args[len(os.Args)-5] + " " + os.Args[len(os.Args)-3] + "\n"
	}
	f, err := os.OpenFile(os.Getenv("ZKA_TEST_SSH_ATTEMPTS"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		os.Exit(3)
	}
	_, _ = io.WriteString(f, attempt)
	_ = f.Close()
	if reuse {
		if _, err := os.Stat(master); err != nil {
			_, _ = io.WriteString(os.Stderr, "kex_exchange_identification: Connection closed by remote host\n")
			os.Exit(255)
		}
	} else {
		switch mode {
		case "shared", "shared-wait":
			for mode == "shared-wait" && host == "origin.test" {
				time.Sleep(20 * time.Millisecond)
				data, _ := os.ReadFile(modePath)
				mode = string(data)
			}
			if err := os.WriteFile(master, nil, 0600); err != nil {
				os.Exit(3)
			}
		case "refused":
			_, _ = io.WriteString(os.Stderr, "sign_and_send_pubkey: signing failed: agent refused operation\n")
			os.Exit(255)
		case "timeout", "cancelled":
			for {
				time.Sleep(time.Hour)
			}
		}
	}
	if strings.HasPrefix(mode, "shared") {
		go func() {
			for {
				if _, err := os.Stat(master); err != nil {
					os.Exit(255)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	if paneChannel {
		if !reuse {
			os.Exit(3)
		}
		for {
			time.Sleep(time.Hour)
		}
	}
	session, err := yamux.Server(newStdioConn(os.Stdin, os.Stdout), remoteYamuxConfig())
	if err != nil {
		os.Exit(3)
	}
	control, err := session.AcceptStream()
	if err != nil {
		os.Exit(3)
	}
	encoder, reader := json.NewEncoder(control), bufio.NewReader(control)
	payload, _ := json.Marshal(remoteServerHello{Node: Host{ID: remoteWorkspaceIDForTest}})
	_ = encoder.Encode(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "hello", Payload: payload})
	_, _ = readRemoteEnvelope(reader)
	if !reuse && strings.HasPrefix(mode, "drop") {
		if mode == "drop-reuse" {
			_ = os.WriteFile(modePath+".master", nil, 0600)
		}
		_, _ = io.WriteString(os.Stderr, "client_loop: send disconnect: connection reset\n")
		os.Exit(255)
	}
	_ = encoder.Encode(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "client_hello_ack"})
	for {
		request, err := readRemoteEnvelope(reader)
		if err != nil {
			os.Exit(0)
		}
		if request.Op == "pane_readiness" {
			_, err := os.Stat(modePath + ".unready")
			ready := err != nil
			payload, _ := json.Marshal(paneReadinessResponse{BackendReady: ready, ClientReady: ready})
			_ = encoder.Encode(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "response", ID: request.ID, Payload: payload})
			continue
		}
		_ = encoder.Encode(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "response", ID: request.ID, Payload: json.RawMessage(`[]`)})
	}
}

func TestRemotePanesShareExplicitAuthenticationAfterMasterLoss(t *testing.T) {
	d, modePath, attemptsPath := authenticationTestDaemon(t, "shared")
	cfg := d.config
	kittyLog := modePath + ".kitty"
	t.Setenv("ZKA_TEST_KITTY_LOG", kittyLog)
	cfg.Kitty.KittenCommand = os.Args[0]
	configPath := filepath.Join(filepath.Dir(modePath), "provider.json")
	writeRemoteAttachRegressionConfig(t, configPath, cfg)
	t.Setenv("ZKA_CONFIG", configPath)
	t.Setenv("KITTY_LISTEN_ON", "unix:/test")
	t.Setenv("KITTY_WINDOW_ID", "42")

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	api := NewAPI(d.paths)
	if err := api.RemoteCall(ctx, "origin.test", "list", nil, nil); err != nil {
		t.Fatal(err)
	}
	type paneRun struct {
		cancel context.CancelFunc
		done   chan error
		key    string
		output *syncBuffer
	}
	var panes []paneRun
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	first := createTestWorkspace(t, d, 2)
	second := createTestWorkspaceNamed(t, d, "second")
	for i, workspace := range []*Workspace{first, second} {
		workspace, attachment := readyWorkspaceAttachment(t, d, workspace, fmt.Sprintf("local%d", i))
		for _, pane := range workspace.SortedPanes() {
			paneCtx, closePane := context.WithCancel(ctx)
			run := paneRun{cancel: closePane, done: make(chan error, 1),
				key: workspace.ID + " " + pane.ID, output: &syncBuffer{}}
			panes = append(panes, run)
			workers.Go(func() {
				code, err := runRemotePaneWithContext(paneCtx, []string{"--origin", "origin.test", "--workspace",
					workspace.ID, "--pane", pane.ID, "--attachment", attachment.ID}, d.paths, nil, io.Discard, run.output)
				if err == nil && code != 130 {
					err = fmt.Errorf("pane exited with code %d", code)
				}
				run.done <- err
			})
		}
	}
	attempts := func() string {
		raw, _ := os.ReadFile(attemptsPath)
		return string(raw)
	}
	wait := func(condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(12 * time.Second)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatalf("condition not met, SSH attempts:\n%s", attempts())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	for _, pane := range panes {
		wait(func() bool { return strings.Contains(attempts(), "pane "+pane.key+"\n") })
	}
	readyCount := func() int {
		raw, _ := os.ReadFile(kittyLog)
		return strings.Count(string(raw), "id:42 zka_ready=1\n")
	}
	wait(func() bool { return readyCount() == 3 })
	if err := os.WriteFile(modePath, []byte("shared-wait"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(modePath + ".master"); err != nil {
		t.Fatal(err)
	}
	wait(func() bool {
		for _, pane := range panes {
			if !strings.Contains(pane.output.String(), "Waiting for SSH transport") {
				return false
			}
		}
		return true
	})
	notices := 0
	for _, pane := range panes {
		notices += strings.Count(pane.output.String(), "zka workspace list --origin origin.test")
	}
	if notices != 1 || strings.Count(attempts(), "authenticate\n") != 1 {
		t.Fatalf("outage produced %d notices or extra authentication:\n%s", notices, attempts())
	}
	panes[2].cancel()
	if err := <-panes[2].done; err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for range 2 {
		workers.Go(func() { results <- api.RemoteCall(ctx, "origin.test", "list", nil, nil) })
	}
	wait(func() bool { return strings.Count(attempts(), "authenticate\n") == 2 })
	if err := api.RemoteCall(ctx, "other.test", "list", nil, nil); err != nil {
		t.Fatalf("other alias was blocked: %v", err)
	}
	time.Sleep(8200 * time.Millisecond)
	for _, pane := range panes[:2] {
		select {
		case err := <-pane.done:
			t.Fatalf("pane exited while authentication was pending: %v", err)
		default:
		}
	}
	if strings.Count(attempts(), "authenticate\n") != 3 {
		t.Fatalf("explicit calls did not coalesce:\n%s", attempts())
	}
	if err := os.WriteFile(modePath+".unready", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(modePath, []byte("shared"), 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	for _, pane := range panes[:2] {
		wait(func() bool { return strings.Count(attempts(), "pane "+pane.key+"\n") == 2 })
	}
	for _, pane := range panes[:2] {
		wait(func() bool { return strings.Contains(pane.output.String(), "Remote pane readiness failed") })
	}
	if err := os.Remove(modePath + ".unready"); err != nil {
		t.Fatal(err)
	}
	for _, pane := range panes[:2] {
		wait(func() bool { return strings.Count(attempts(), "pane "+pane.key+"\n") >= 3 })
	}
	wait(func() bool { return readyCount() == 5 })
	if strings.Count(attempts(), "pane "+panes[2].key+"\n") != 1 ||
		strings.Count(attempts(), "authenticate\n") != 3 {
		t.Fatalf("unexpected reconnect attempts:\n%s", attempts())
	}
}

func TestRemotePaneTransportRequiresReusableMaster(t *testing.T) {
	d, modePath, attemptsPath := authenticationTestDaemon(t, "success")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	api := NewAPI(d.paths)
	if err := api.RemoteCall(ctx, "origin.test", "list", nil, nil); err != nil {
		t.Fatal(err)
	}
	status, err := api.paneTransport(ctx, paneTransportRequest{Host: "origin.test", Preflight: true})
	if err != nil || status.State != "multiplexing_unavailable" || !strings.Contains(status.Notice, "ControlPath") {
		t.Fatalf("status without a master = %#v, %v", status, err)
	}
	if err := os.WriteFile(modePath+".master", nil, 0600); err != nil {
		t.Fatal(err)
	}
	status, err = api.paneTransport(ctx, paneTransportRequest{Host: "origin.test", Preflight: true})
	if err != nil || status.State != "ready" {
		t.Fatalf("status with master = %#v, %v", status, err)
	}
	if err := os.WriteFile(modePath+".drop-before-pane", nil, 0600); err != nil {
		t.Fatal(err)
	}
	args := remotePaneSSHArgs(d.config.SSH.Options, "origin.test", "workspace", "pane", "attachment")
	cmd := exec.CommandContext(ctx, d.config.SSH.Command, args...)
	if err := cmd.Run(); processExitCode(err) != 255 {
		t.Fatalf("master vanished before opening the channel: %v", err)
	}
	status, err = api.paneTransport(ctx, paneTransportRequest{Host: "origin.test", After: status.Probe})
	if err != nil || status.State == "ready" {
		t.Fatalf("status after losing master = %#v, %v", status, err)
	}
	assertSSHAttempts(t, attemptsPath, "authenticate\npane workspace pane\n")
}

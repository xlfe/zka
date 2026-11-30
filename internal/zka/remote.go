package zka

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"net/netip"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"
)

type remoteEnvelope struct {
	Protocol     string          `json:"protocol"`
	Version      int             `json:"version"`
	Type         string          `json:"type"`
	ID           string          `json:"id,omitempty"`
	Op           string          `json:"op,omitempty"`
	Capabilities []string        `json:"capabilities,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	Error        string          `json:"error,omitempty"`
}

type remoteDaemonRequest struct {
	Host                string          `json:"host"`
	Op                  string          `json:"op"`
	Payload             json.RawMessage `json:"payload,omitempty"`
	CallerSSHAuthSock   string          `json:"caller_ssh_auth_sock,omitempty"`
	AllowAuthentication bool            `json:"allow_authentication,omitempty"`
}

type paneReadinessRequest struct {
	Workspace  string `json:"workspace"`
	Attachment string `json:"attachment"`
	Pane       string `json:"pane"`
}

type paneReadinessResponse struct {
	BackendReady bool `json:"backend_ready"`
	BackendDead  bool `json:"backend_dead,omitempty"`
	ClientReady  bool `json:"client_ready"`
}

type RemoteManager struct {
	daemon           *Daemon
	mu               sync.Mutex
	clients          map[string]*remoteClient
	terminalFailures map[string]credentialTransportView
	closed           bool
	paneTransports   sync.Map
}

func (m *RemoteManager) credentialTransportStatus() credentialTransportView {
	m.mu.Lock()
	defer m.mu.Unlock()
	status := credentialTransportView{State: "idle"}
	if len(m.clients) == 0 && len(m.terminalFailures) == 0 {
		return status
	}
	for _, failure := range m.terminalFailures {
		if credentialTransportSeverity(failure.State) > credentialTransportSeverity(status.State) {
			status = failure
		}
	}
	for _, client := range m.clients {
		client.mu.Lock()
		candidate := credentialTransportView{State: "retrying", Attempts: client.retryAttempts, NextRetryAt: client.nextRetryAt}
		if client.connected {
			if client.credentialReady {
				candidate.State = "ready"
			} else {
				candidate.State = "degraded"
				candidate.LastError = client.credentialError
			}
		}
		if client.terminal != nil {
			candidate.State = remoteFailureState(client.terminal)
			candidate.LastError = client.terminal.Error()
		} else if client.lastFailure != nil {
			candidate.LastError = client.lastFailure.Error()
		}
		client.mu.Unlock()
		if credentialTransportSeverity(candidate.State) > credentialTransportSeverity(status.State) {
			status = candidate
		}
	}
	return status
}

func (m *RemoteManager) credentialTransportStatusForHost(host string) credentialTransportView {
	m.mu.Lock()
	client := m.clients[host]
	terminal := m.terminalFailures[host]
	m.mu.Unlock()
	if client == nil {
		if terminal.State != "" {
			return terminal
		}
		return credentialTransportView{State: "idle"}
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	status := credentialTransportView{State: "retrying", Attempts: client.retryAttempts, NextRetryAt: client.nextRetryAt}
	if client.connected {
		if client.credentialReady {
			status.State = "ready"
		} else {
			status.State = "degraded"
			status.LastError = client.credentialError
		}
	}
	if client.terminal != nil {
		status.State = remoteFailureState(client.terminal)
		status.LastError = client.terminal.Error()
	} else if client.lastFailure != nil {
		status.LastError = client.lastFailure.Error()
	}
	return status
}

func credentialTransportSeverity(state string) int {
	return map[string]int{"idle": 0, "ready": 1, "retrying": 2, "degraded": 3, "authentication_required": 4, "terminal": 5}[state]
}

func NewRemoteManager(daemon *Daemon) *RemoteManager {
	return &RemoteManager{daemon: daemon, clients: map[string]*remoteClient{}, terminalFailures: map[string]credentialTransportView{}}
}

func (m *RemoteManager) Close() {
	m.mu.Lock()
	m.closed = true
	for _, client := range m.clients {
		client.stop()
	}
	m.mu.Unlock()
}

func (m *RemoteManager) client(ctx context.Context, host string, allowAuthentication bool) (*remoteClient, error) {
	if err := validateSSHHost(host); err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, context.Canceled
		}
		if existing := m.clients[host]; existing != nil {
			existing.mu.Lock()
			replace := allowAuthentication && !existing.connected &&
				(existing.terminal != nil || !existing.allowAuthentication || existing.everConnected)
			if !replace && !existing.stopping {
				if allowAuthentication {
					existing.explicitCalls++
				}
				existing.mu.Unlock()
				m.mu.Unlock()
				return existing, nil
			}
			existing.stopping = true
			existing.mu.Unlock()
			m.mu.Unlock()
			existing.stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-existing.done:
			}
			m.removeStoppedClient(existing)
			continue
		}
		if failure, ok := m.terminalFailures[host]; ok && !allowAuthentication {
			m.mu.Unlock()
			return nil, errors.New(failure.LastError)
		}
		delete(m.terminalFailures, host)
		client := newRemoteClient(m, host)
		client.allowAuthentication = allowAuthentication
		if allowAuthentication {
			client.explicitCalls = 1
		}
		m.clients[host] = client
		m.mu.Unlock()
		if !m.daemon.startWorker(func(ctx context.Context) { defer close(client.done); client.supervise(ctx) }) {
			close(client.done)
		}
		return client, nil
	}
}

func (m *RemoteManager) removeStoppedClient(client *remoteClient) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clients[client.host] == client {
		client.mu.Lock()
		if client.terminal != nil {
			m.terminalFailures[client.host] = credentialTransportView{
				State: remoteFailureState(client.terminal), LastError: client.terminal.Error(),
			}
		}
		client.mu.Unlock()
		delete(m.clients, client.host)
	}
}

func (m *RemoteManager) Call(ctx context.Context, host, op string, payload any) (result json.RawMessage, resultErr error) {
	return m.call(ctx, host, op, payload, false)
}

// call grants at most one fresh SSH authentication attempt to an explicit
// user request. Recovery and internal callers use Call, which only reuses SSH.
func (m *RemoteManager) call(ctx context.Context, host, op string, payload any, allowAuthentication bool) (result json.RawMessage, resultErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode remote request: %w", err)
	}
	client, err := m.client(ctx, host, allowAuthentication)
	if err != nil {
		return nil, err
	}
	if allowAuthentication {
		defer func() { m.releaseExplicitClient(client, resultErr) }()
	}
	for {
		result, callErr := client.call(ctx, op, raw)
		if !errors.Is(callErr, errRemoteDisconnected) {
			if callErr == nil {
				callErr = m.cacheResult(host, op, result)
			}
			return result, callErr
		}
		select {
		case <-ctx.Done():
			return nil, client.contextError(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (m *RemoteManager) releaseExplicitClient(client *remoteClient, callErr error) {
	m.mu.Lock()
	client.mu.Lock()
	client.explicitCalls--

	abandonInitial := m.clients[client.host] == client && client.allowAuthentication && client.explicitCalls == 0 &&
		!client.everConnected && !client.stopping &&
		(errors.Is(callErr, context.Canceled) || errors.Is(callErr, context.DeadlineExceeded))
	if abandonInitial {
		client.stopping = true
		client.terminal = remoteAuthenticationRequired(client.host, callErr)
		client.signalStateLocked()
	}
	client.mu.Unlock()
	m.mu.Unlock()
	if abandonInitial {
		client.stop()
		<-client.done
		m.removeStoppedClient(client)
	}
}

func (m *RemoteManager) cacheResult(host, op string, result json.RawMessage) error {
	switch op {
	case "list":
		var workspaces []*Workspace
		if err := json.Unmarshal(result, &workspaces); err != nil {
			return fmt.Errorf("decode remote workspace list from %s: %w", host, err)
		}
		return m.daemon.cacheRemoteSnapshot(host, workspaces)
	case "get", "update_attachment", "update_manifest", "detach_attachment", "recreate_credential_backends", "seen", "rename_workspace", "close_panes", "create_workspace":
		var workspace Workspace
		if err := json.Unmarshal(result, &workspace); err != nil {
			return fmt.Errorf("decode remote workspace response from %s: %w", host, err)
		}
		_, err := m.daemon.cacheRemoteWorkspace(host, &workspace)
		return err
	case "commit_move":
		var response moveCommitResponse
		if err := json.Unmarshal(result, &response); err != nil {
			return fmt.Errorf("decode remote move response from %s: %w", host, err)
		}
		_, err := m.daemon.cacheRemoteWorkspace(host, response.Workspace)
		return err
	case "allocate_pane":
		var response allocatePaneResponse
		if err := json.Unmarshal(result, &response); err != nil {
			return fmt.Errorf("decode remote pane allocation from %s: %w", host, err)
		}
		_, err := m.daemon.cacheRemoteWorkspace(host, response.Workspace)
		return err
	case "kill_workspace":
		var response workspaceDeletionResponse
		if err := json.Unmarshal(result, &response); err != nil {
			return fmt.Errorf("decode remote workspace deletion from %s: %w", host, err)
		}
		if response.DeletedWorkspaceID != "" {
			if err := validateRemoteWorkspaceID(response.DeletedWorkspaceID); err != nil {
				return fmt.Errorf("reject remote workspace deletion from %s: %w", host, err)
			}
			m.daemon.evictRemoteWorkspace(host, response.DeletedWorkspaceID)
		}
	}
	return nil
}

func (m *RemoteManager) cacheEvent(host, op string, payload json.RawMessage) {
	switch op {
	case "snapshot":
		var workspaces []*Workspace
		if err := json.Unmarshal(payload, &workspaces); err != nil {
			m.daemon.logger.Printf("decode remote workspace snapshot from %s: %v", host, err)
			return
		}
		if err := m.daemon.cacheRemoteSnapshot(host, workspaces); err != nil {
			m.daemon.logger.Printf("reject remote workspace snapshot from %s: %v", host, err)
		}
	case "workspace":
		var workspace Workspace
		if err := json.Unmarshal(payload, &workspace); err != nil {
			m.daemon.logger.Printf("decode remote workspace event from %s: %v", host, err)
			return
		}
		if _, err := m.daemon.cacheRemoteWorkspace(host, &workspace); err != nil {
			m.daemon.logger.Printf("reject remote workspace event from %s: %v", host, err)
		}
	case "deleted_workspace":
		var response workspaceDeletionResponse
		if err := json.Unmarshal(payload, &response); err != nil {
			m.daemon.logger.Printf("decode remote workspace deletion from %s: %v", host, err)
			return
		}
		if err := validateRemoteWorkspaceID(response.DeletedWorkspaceID); err != nil {
			m.daemon.logger.Printf("reject remote workspace deletion from %s: %v", host, err)
			return
		}
		m.daemon.evictRemoteWorkspace(host, response.DeletedWorkspaceID)
	}
}

var errRemoteDisconnected = errors.New("remote SSH control connection disconnected")
var errRemoteAuthenticationRequired = errors.New("remote SSH authentication required")

func remoteAuthenticationRequired(host string, cause error) error {
	return fmt.Errorf("%w for %s; reconnect explicitly with `zka workspace list --origin %s`: %v", errRemoteAuthenticationRequired, host, host, cause)
}

func remoteFailureState(err error) string {
	if errors.Is(err, errRemoteAuthenticationRequired) {
		return "authentication_required"
	}
	return "terminal"
}

const maxSSHStderr = 8 << 10

type boundedTailBuffer struct {
	mu        sync.Mutex
	data      []byte
	truncated bool
}

func (b *boundedTailBuffer) Write(p []byte) (int, error) {
	written := len(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= maxSSHStderr {
		b.data = append(b.data[:0], p[len(p)-maxSSHStderr:]...)
		b.truncated = true
		return written, nil
	}
	if overflow := len(b.data) + len(p) - maxSSHStderr; overflow > 0 {
		copy(b.data, b.data[overflow:])
		b.data = b.data[:len(b.data)-overflow]
		b.truncated = true
	}
	b.data = append(b.data, p...)
	return written, nil
}

func (b *boundedTailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	detail := string(b.data)
	if b.truncated {
		return fmt.Sprintf("[SSH stderr truncated; showing last %d bytes]\n%s", maxSSHStderr, detail)
	}
	return detail
}

type remoteClient struct {
	manager *RemoteManager
	host    string

	mu                  sync.Mutex
	writeMu             sync.Mutex
	stdin               io.WriteCloser
	encoder             *json.Encoder
	session             *yamux.Session
	process             *exec.Cmd
	connected           bool
	credentialReady     bool
	credentialError     string
	everConnected       bool
	allowAuthentication bool
	explicitCalls       int
	stopping            bool
	done                chan struct{}
	cancel              context.CancelFunc
	terminal            error
	lastFailure         error
	retryAttempts       int
	nextRetryAt         time.Time
	stateCh             chan struct{}
	pending             map[string]chan remoteEnvelope
	sequence            atomic.Uint64
	stopCh              chan struct{}
	stopOnce            sync.Once
}

func newRemoteClient(manager *RemoteManager, host string) *remoteClient {
	return &remoteClient{manager: manager, host: host, stateCh: make(chan struct{}), pending: map[string]chan remoteEnvelope{}, stopCh: make(chan struct{}), done: make(chan struct{})}
}

func (c *remoteClient) stop() {
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.mu.Lock()
		if c.cancel != nil {
			c.cancel()
		}
		if c.process != nil && c.process.Process != nil {
			_ = c.process.Process.Kill()
		}
		c.mu.Unlock()
	})
}

func (c *remoteClient) signalStateLocked() {
	close(c.stateCh)
	c.stateCh = make(chan struct{})
}

func (c *remoteClient) supervise(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()
	backoff := 250 * time.Millisecond
	allowAuthentication := c.allowAuthentication
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		default:
		}
		freshAuthentication := allowAuthentication
		allowAuthentication = false
		cmd, stdin, stdout, stderr, err := c.startSSH(ctx, freshAuthentication)
		if err != nil {
			failure := fmt.Errorf("start SSH control connection to %s: %w", c.host, err)
			if remoteStartTerminal(err) {
				c.setTerminal(failure)
				return
			}
			c.disconnected(failure)
			if !c.waitToRetry(ctx, backoff) {
				return
			}
			backoff = nextRemoteBackoff(backoff)
			continue
		}
		session, err := yamux.Client(newStdioConn(stdout, stdin), remoteYamuxConfig())
		if err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			failure := fmt.Errorf("start remote multiplexed session to %s: %w", c.host, err)
			c.setTerminal(failure)
			return
		}
		control, err := session.Open()
		if err != nil {
			_ = session.Close()
			_ = cmd.Process.Kill()
			waitErr := cmd.Wait()
			failure := fmt.Errorf("open remote control stream to %s: %w; %v", c.host, err, sshConnectionError(c.host, waitErr, stderr.String()))
			c.setTerminal(remoteAuthenticationRequired(c.host, failure))
			return
		}
		c.mu.Lock()
		c.process, c.stdin, c.session = cmd, control, session
		c.encoder = json.NewEncoder(chunkedWriter{w: control})
		c.mu.Unlock()
		readerDone := make(chan struct{})
		if !c.manager.daemon.startWorker(func(workerCtx context.Context) {
			defer close(readerDone)
			c.readLoop(workerCtx, control)
		}) {
			close(readerDone)
		}
		if !c.manager.daemon.startWorker(func(workerCtx context.Context) {
			c.acceptCredentialStreams(workerCtx, session)
		}) {
			_ = session.Close()
		}
		waitErr := cmd.Wait()
		_ = session.Close()
		<-readerDone
		c.mu.Lock()
		wasConnected := c.connected
		terminal := c.terminal
		c.mu.Unlock()
		if terminal != nil {
			return
		}
		failure := sshConnectionError(c.host, waitErr, stderr.String())
		c.disconnected(failure)
		if wasConnected {
			backoff = 250 * time.Millisecond
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-c.stopCh:
			return
		default:
		}
		c.manager.daemon.logger.Printf("%v", failure)
		if !wasConnected && (!freshAuthentication || remoteSSHAuthenticationFailure(stderr.String())) {
			c.setTerminal(remoteAuthenticationRequired(c.host, failure))
			return
		}
		if remoteSSHTerminal(waitErr, stderr.String()) {
			c.setTerminal(failure)
			return
		}
		if !c.waitToRetry(ctx, backoff) {
			return
		}
		backoff = nextRemoteBackoff(backoff)
	}
}

func (c *remoteClient) waitToRetry(ctx context.Context, backoff time.Duration) bool {
	delay := remoteBackoffDelay(backoff)
	c.mu.Lock()
	c.retryAttempts++
	c.nextRetryAt = time.Now().UTC().Add(delay)
	c.signalStateLocked()
	c.mu.Unlock()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-c.stopCh:
		return false
	case <-timer.C:
		return true
	}
}

func nextRemoteBackoff(backoff time.Duration) time.Duration {
	if backoff >= 30*time.Second {
		return 30 * time.Second
	}
	backoff *= 2
	if backoff > 30*time.Second {
		return 30 * time.Second
	}
	return backoff
}

func remoteBackoffDelay(backoff time.Duration) time.Duration {
	if backoff <= 0 {
		backoff = 250 * time.Millisecond
	}
	half := backoff / 2
	return half + time.Duration(rand.Int63n(int64(half)+1))
}

func remoteStartTerminal(err error) bool {
	var execErr *exec.Error
	return errors.As(err, &execErr) || errors.Is(err, fs.ErrNotExist)
}

func remoteSSHTerminal(waitErr error, stderr string) bool {
	detail := strings.ToLower(stderr)
	if sshExitCode(waitErr) == 127 || strings.Contains(detail, "zka: command not found") || strings.Contains(detail, "zka: not found") {
		return true
	}
	return remoteSSHAuthenticationFailure(stderr) ||
		strings.Contains(detail, "host key verification failed") ||
		strings.Contains(detail, "remote host identification has changed") ||
		strings.Contains(detail, "no matching host key type")
}

func remoteSSHAuthenticationFailure(stderr string) bool {
	detail := strings.ToLower(stderr)
	return strings.Contains(detail, "permission denied") ||
		strings.Contains(detail, "authentication failed") ||
		strings.Contains(detail, "no supported authentication methods") ||
		strings.Contains(detail, "sign_and_send_pubkey: signing failed")
}

func (c *remoteClient) startSSH(ctx context.Context, allowAuthentication bool) (*exec.Cmd, io.WriteCloser, io.ReadCloser, *boundedTailBuffer, error) {
	args := remoteSSHOptions(c.manager.daemon.config.SSH.Options, allowAuthentication)
	args = append(args, "-T", "--", c.host, "exec", "zka", "remote-control")
	cmd := exec.CommandContext(ctx, c.manager.daemon.config.SSH.Command, args...)
	stderr := &boundedTailBuffer{}
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, nil, nil, err
	}
	c.mu.Lock()
	c.process = cmd
	select {
	case <-c.stopCh:
		_ = cmd.Process.Kill()
	default:
	}
	c.mu.Unlock()
	return cmd, stdin, stdout, stderr, nil
}

func (c *remoteClient) readLoop(ctx context.Context, input io.Reader) {
	reader := bufio.NewReaderSize(input, 64<<10)
	first := true
	for {
		message, err := readRemoteEnvelope(reader)
		if err != nil {
			return
		}
		if message.Protocol != remoteProtocolName || message.Version != remoteProtocolVersion {
			c.setTerminal(fmt.Errorf("remote %s uses incompatible protocol %q version %d (local requires %d; upgrade zka on both machines)", c.host, message.Protocol, message.Version, remoteProtocolVersion))
			return
		}
		if first {
			first = false
			if message.Type != "hello" {
				c.setTerminal(fmt.Errorf("remote %s did not send a hello", c.host))
				return
			}
			var serverHello remoteServerHello
			if err := json.Unmarshal(message.Payload, &serverHello); err != nil || serverHello.Node.ID == "" {
				c.setTerminal(fmt.Errorf("remote %s sent an invalid node identity", c.host))
				return
			}
			if c.manager.daemon.config.credentialsEnabled() {
				expected := c.manager.daemon.config.SSH.ExpectedNodeIDs[c.host]
				if expected == "" {
					c.setTerminal(fmt.Errorf("remote %s is not pinned in ssh.expected_node_ids", c.host))
					return
				}
				if serverHello.Node.ID != expected {
					c.setTerminal(fmt.Errorf("remote %s node id mismatch: got %s, expected %s", c.host, serverHello.Node.ID, expected))
					return
				}
			}
			payload, err := json.Marshal(remoteClientHello{Node: c.manager.daemon.state.Node})
			if err != nil {
				c.setTerminal(fmt.Errorf("encode remote client hello: %w", err))
				return
			}
			c.writeMu.Lock()
			err = c.encoder.Encode(remoteEnvelope{
				Protocol: remoteProtocolName, Version: remoteProtocolVersion,
				Type: "client_hello", Payload: payload,
			})
			c.writeMu.Unlock()
			if err != nil {
				return
			}
			c.mu.Lock()
			if c.stopping {
				c.mu.Unlock()
				return
			}
			c.connected = true
			c.credentialReady = false
			c.credentialError = "credential provider identity handshake is pending"
			c.everConnected = true
			c.terminal = nil
			c.retryAttempts = 0
			c.nextRetryAt = time.Time{}
			c.signalStateLocked()
			c.mu.Unlock()
			continue
		}
		switch message.Type {
		case "client_hello_ack":
			c.mu.Lock()
			c.credentialReady = message.Error == ""
			c.credentialError = message.Error
			// A complete application handshake proves the replacement SSH
			// connection is usable; until then preserve the prior failure so a
			// caller deadline is not stripped of the reconnect cause.
			c.lastFailure = nil
			c.signalStateLocked()
			c.mu.Unlock()
		case "response":
			c.mu.Lock()
			waiter := c.pending[message.ID]
			delete(c.pending, message.ID)
			c.mu.Unlock()
			if waiter != nil {
				waiter <- message
			}
		case "event":
			c.manager.cacheEvent(c.host, message.Op, message.Payload)
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

func (c *remoteClient) disconnected(cause error) {
	c.mu.Lock()
	c.connected = false
	c.credentialReady = false
	c.credentialError = ""
	c.lastFailure = cause
	c.process, c.stdin, c.encoder, c.session = nil, nil, nil, nil
	for id, waiter := range c.pending {
		delete(c.pending, id)
		waiter <- remoteEnvelope{Error: errRemoteDisconnected.Error()}
	}
	c.signalStateLocked()
	c.mu.Unlock()
}

func (c *remoteClient) acceptCredentialStreams(ctx context.Context, session *yamux.Session) {
	for {
		stream, err := session.AcceptStreamWithContext(ctx)
		if err != nil {
			return
		}
		if !c.manager.daemon.startWorker(func(workerCtx context.Context) {
			defer stream.Close()
			c.manager.daemon.handleCredentialStream(workerCtx, c.host, stream)
		}) {
			_ = stream.Close()
			return
		}
	}
}

func (c *remoteClient) setTerminal(err error) {
	c.mu.Lock()
	var process *os.Process
	if c.process != nil {
		process = c.process.Process
	}
	c.terminal = err
	c.nextRetryAt = time.Time{}
	c.lastFailure = err
	c.connected = false
	for id, waiter := range c.pending {
		delete(c.pending, id)
		waiter <- remoteEnvelope{Error: err.Error()}
	}
	c.signalStateLocked()
	c.mu.Unlock()
	if process != nil {
		_ = process.Kill()
	}
}

func (c *remoteClient) call(ctx context.Context, op string, payload json.RawMessage) (json.RawMessage, error) {
	for {
		c.mu.Lock()
		if c.terminal != nil {
			err := c.terminal
			c.mu.Unlock()
			return nil, err
		}
		if c.connected && c.encoder != nil {
			id := fmt.Sprintf("%d", c.sequence.Add(1))
			waiter := make(chan remoteEnvelope, 1)
			c.pending[id] = waiter
			encoder := c.encoder
			c.mu.Unlock()
			message := remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "request", ID: id, Op: op, Payload: payload}
			c.writeMu.Lock()
			err := encoder.Encode(message)
			c.writeMu.Unlock()
			if err != nil {
				c.mu.Lock()
				delete(c.pending, id)
				c.mu.Unlock()
				return nil, errRemoteDisconnected
			}
			select {
			case response := <-waiter:
				if response.Error == errRemoteDisconnected.Error() {
					return nil, errRemoteDisconnected
				}
				if response.Error != "" {
					return nil, errors.New(response.Error)
				}
				return response.Payload, nil
			case <-ctx.Done():
				c.mu.Lock()
				delete(c.pending, id)
				c.mu.Unlock()
				return nil, c.contextError(ctx.Err())
			case <-c.stopCh:
				return nil, context.Canceled
			}
		}
		stateCh := c.stateCh
		c.mu.Unlock()
		select {
		case <-stateCh:
		case <-ctx.Done():
			return nil, c.contextError(ctx.Err())
		case <-c.stopCh:
			return nil, context.Canceled
		}
	}
}

func (c *remoteClient) contextError(cause error) error {
	c.mu.Lock()
	lastFailure := c.lastFailure
	c.mu.Unlock()
	if lastFailure == nil {
		return cause
	}
	return fmt.Errorf("remote SSH control connection to %s: %w; last failure: %v", c.host, cause, lastFailure)
}

func sshConnectionError(host string, waitErr error, stderr string) error {
	status := sshExitCode(waitErr)
	summary := fmt.Sprintf("SSH control connection to %s exited", host)
	if status >= 0 {
		summary = fmt.Sprintf("%s with status %d", summary, status)
	} else if waitErr != nil {
		summary = fmt.Sprintf("%s: %v", summary, waitErr)
	}
	if detail := strings.TrimSpace(stderr); detail != "" {
		return fmt.Errorf("%s: %s", summary, detail)
	}
	return errors.New(summary)
}

func sshExitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func validateSSHHost(host string) error {
	if strings.TrimSpace(host) == "" || strings.HasPrefix(host, "-") {
		return fmt.Errorf("invalid SSH host alias %q", host)
	}
	for _, r := range host {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-@%", r) {
			continue
		}
		return fmt.Errorf("invalid SSH host alias %q", host)
	}
	return nil
}

func readRemoteEnvelope(reader *bufio.Reader) (remoteEnvelope, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		line = append(line, fragment...)
		if len(line) > remoteProtocolMax {
			return remoteEnvelope{}, fmt.Errorf("remote protocol message exceeds %d bytes", remoteProtocolMax)
		}
		if err == nil {
			break
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return remoteEnvelope{}, err
	}
	var message remoteEnvelope
	if err := json.Unmarshal(line, &message); err != nil {
		return remoteEnvelope{}, fmt.Errorf("decode remote protocol message: %w", err)
	}
	return message, nil
}

type remoteControlWriter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (w *remoteControlWriter) send(message remoteEnvelope) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.enc.Encode(message)
}

func runRemoteControl(ctx context.Context, paths Paths, stdin io.Reader, stdout io.Writer) error {
	return runRemoteControlSession(ctx, paths, stdin, stdout, nil, "")
}

func runRemoteControlSession(ctx context.Context, paths Paths, stdin io.Reader, stdout io.Writer, session *yamux.Session, sshConnection string) error {
	api := NewAPI(paths)
	node, err := api.Node(ctx)
	if err != nil {
		return err
	}
	helloPayload, err := json.Marshal(remoteServerHello{Node: node})
	if err != nil {
		return err
	}
	writer := &remoteControlWriter{enc: json.NewEncoder(chunkedWriter{w: stdout})}
	if err := writer.send(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "hello", Capabilities: []string{"workspace-snapshots", "events", "two-phase-move", "revocation", "workspace-lifecycle", "stream-mux-v1", "credential-bundles-v3", "topology-replica-v1", "workspace-create"}, Payload: helloPayload}); err != nil {
		return err
	}
	var credentialTargets *credentialTargetSession
	var credentialProvider Host
	credentialIdentityErr := errors.New("credential provider identity handshake has not completed")
	defer func() {
		if credentialTargets != nil {
			credentialTargets.close()
		}
	}()
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		streamRemoteEvents(watchCtx, api, writer)
	}()
	reader := bufio.NewReaderSize(stdin, 64<<10)
	for {
		message, err := readRemoteEnvelope(reader)
		if errors.Is(err, io.EOF) {
			cancel()
			<-watchDone
			return nil
		}
		if err != nil {
			cancel()
			<-watchDone
			return err
		}
		if message.Type == "client_hello" {
			if session == nil || credentialTargets != nil || message.Protocol != remoteProtocolName || message.Version != remoteProtocolVersion {
				continue
			}
			var hello remoteClientHello
			if json.Unmarshal(message.Payload, &hello) != nil || hello.Node.ID == "" {
				continue
			}
			cfg, configErr := LoadConfig()
			credentialIdentityErr = configErr
			if credentialIdentityErr == nil && !cfg.credentialsEnabled() {
				credentialIdentityErr = errors.New("credential bundles are not configured on the target")
			}
			if credentialIdentityErr == nil {
				credentialIdentityErr = authenticateCredentialProvider(cfg, hello.Node, sshConnection)
			}
			if credentialIdentityErr == nil {
				targets, targetErr := newCredentialTargetSession(ctx, paths, session, hello.Node)
				if targetErr != nil {
					credentialIdentityErr = targetErr
				} else {
					credentialTargets = targets
					credentialProvider = hello.Node
				}
			}
			ack := remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "client_hello_ack"}
			if credentialIdentityErr != nil {
				ack.Error = credentialIdentityErr.Error()
			}
			if err := writer.send(ack); err != nil {
				return err
			}
			continue
		}
		response := remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "response", ID: message.ID}
		if message.Protocol != remoteProtocolName || message.Version != remoteProtocolVersion || message.Type != "request" {
			response.Error = "incompatible remote request"
		} else if message.Op == "credentials_claim" && credentialIdentityErr != nil {
			response.Error = credentialIdentityErr.Error()
		} else {
			dispatchCtx := ctx
			if credentialProvider.ID != "" {
				dispatchCtx = context.WithValue(ctx, credentialProviderContextKey{}, credentialProvider)
			}
			response.Payload, err = dispatchRemoteControl(dispatchCtx, api, message.Op, message.Payload)
			if err != nil {
				response.Error = err.Error()
				response.Payload = nil
			}
		}
		if err := writer.send(response); err != nil {
			cancel()
			<-watchDone
			return err
		}
	}
}

type credentialProviderContextKey struct{}

func authenticatedCredentialProvider(ctx context.Context) Host {
	provider, _ := ctx.Value(credentialProviderContextKey{}).(Host)
	return provider
}

func authenticateCredentialProvider(cfg Config, claimed Host, sshConnection string) error {
	providerName := ""
	var provider CredentialProviderConfig
	for name, configured := range cfg.Credentials.Providers {
		if configured.NodeID == claimed.ID {
			providerName, provider = name, configured
			break
		}
	}
	if providerName == "" {
		return fmt.Errorf("credential provider node %s is not configured", claimed.ID)
	}
	// The node allowlist is mandatory. Source-address restrictions are an
	// optional additional constraint for fixed hosts; omitting them permits a
	// provider to roam without weakening the fail-closed unknown-node rule.
	if len(provider.SSHSourceAddresses) == 0 {
		return nil
	}
	// SSH_CONNECTION is populated by sshd for this authenticated session.
	fields := strings.Fields(sshConnection)
	if len(fields) != 4 {
		return fmt.Errorf("SSH_CONNECTION is unavailable; cannot bind credential provider node %s to the SSH session", claimed.ID)
	}
	source, err := netip.ParseAddr(fields[0])
	if err != nil {
		return fmt.Errorf("invalid SSH client address %q", fields[0])
	}
	source = source.Unmap()
	for _, configured := range provider.SSHSourceAddresses {
		network, parseErr := parseCredentialSourceNetwork(configured)
		if parseErr == nil && network.Contains(source) {
			return nil
		}
	}
	return fmt.Errorf("credential provider %q node %s is not allowed from SSH source address %s", providerName, claimed.ID, source)
}

func streamRemoteEvents(ctx context.Context, api API, writer *remoteControlWriter) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	changes := make(chan struct{}, 1)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	go func() {
		_ = api.WatchAttention(watchCtx, func(AttentionSnapshot) error {
			select {
			case changes <- struct{}{}:
			default:
			}
			return nil
		})
	}()
	seen := map[string]string{}
	first := true
	for {
		workspaces, err := authoritativeWorkspaces(ctx, api)
		if err == nil {
			if first {
				payload, _ := json.Marshal(workspaces)
				if writer.send(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "event", Op: "snapshot", Payload: payload}) != nil {
					return
				}
				for _, workspace := range workspaces {
					seen[workspace.ID] = remoteWorkspaceFingerprint(workspace)
				}
				first = false
			}
			current := map[string]bool{}
			for _, workspace := range workspaces {
				current[workspace.ID] = true
				fingerprint := remoteWorkspaceFingerprint(workspace)
				if seen[workspace.ID] == fingerprint {
					continue
				}
				seen[workspace.ID] = fingerprint
				payload, _ := json.Marshal(workspace)
				if writer.send(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "event", Op: "workspace", Payload: payload}) != nil {
					return
				}
			}
			for id := range seen {
				if current[id] {
					continue
				}
				delete(seen, id)
				payload, _ := json.Marshal(workspaceDeletionResponse{DeletedWorkspaceID: id})
				if writer.send(remoteEnvelope{Protocol: remoteProtocolName, Version: remoteProtocolVersion, Type: "event", Op: "deleted_workspace", Payload: payload}) != nil {
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changes:
		case <-ticker.C:
		}
	}
}

func remoteWorkspaceFingerprint(workspace *Workspace) string {
	return fmt.Sprintf("%d:%s:%s", workspace.Revision, workspace.UpdatedAt.Format(time.RFC3339Nano), workspace.Attention)
}

func dispatchRemoteControl(ctx context.Context, api API, op string, raw json.RawMessage) (json.RawMessage, error) {
	var value any
	switch op {
	case "list":
		workspaces, err := authoritativeWorkspaces(ctx, api)
		value = workspaces
		if err != nil {
			return nil, err
		}
	case "create_workspace":
		var req createWorkspaceRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		// Deliberately unsanitised: the request carries no host-local Kitty
		// identity (contrast allocate_pane below), createWorkspace pins the
		// origin to this node, an empty shell resolves to this origin's
		// configured shell, and pane directories are validated as
		// origin-absolute. The creation key makes a replay after a dropped
		// response return the workspace it already created.
		workspace, err := api.CreateWorkspace(ctx, req)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "get":
		var req refRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		workspace, err := api.Workspace(ctx, req.Ref)
		if err == nil && workspace.RemoteHost != "" {
			err = fmt.Errorf("workspace %q is not authoritative on this host", req.Ref)
		}
		value = workspace
		if err != nil {
			return nil, err
		}
	case "register_attachment":
		var req attachmentRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		attachment, err := api.RegisterAttachment(ctx, req.Workspace, req.Attachment)
		value = attachment
		if err != nil {
			return nil, err
		}
	case "allocate_pane":
		var req allocatePaneRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		// Deliberately sanitised. Endpoint and WindowID are attachment-local
		// Kitty identities belonging to the *requesting* host; forwarding them
		// would make this origin schedule pane admission against a Kitty that
		// lives on someone else's machine.
		result, err := api.AllocatePane(ctx, allocatePaneRequest{
			Workspace: req.Workspace, Key: req.Key, CWD: req.CWD,
			InheritFromPane: req.InheritFromPane,
		})
		value = result
		if err != nil {
			return nil, err
		}
	case "reconcile_backends":
		var req backendReconcileRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		result, err := api.ReconcileBackends(ctx, req.Workspace)
		value = result
		if err != nil {
			return nil, err
		}
	case "update_attachment":
		var req attachmentUpdateRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.UpdateAttachment(ctx, req)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "update_manifest":
		var req manifestUpdateRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.UpdateManifest(ctx, req)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "rename_workspace":
		var req renameWorkspaceRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.RenameWorkspace(ctx, req)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "close_panes":
		var req closePanesRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.ClosePanes(ctx, req)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "kill_workspace":
		var req killWorkspaceRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		killAPI := api
		killAPI.client.Timeout = 15 * time.Second
		result, err := killAPI.KillWorkspace(ctx, req.WorkspaceID)
		value = result
		if err != nil {
			return nil, err
		}
	case "commit_move":
		var req moveCommitRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		result, err := api.CommitMove(ctx, req)
		value = result
		if err != nil {
			return nil, err
		}
	case "detach_attachment":
		var req attachmentRefRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.DetachAttachment(ctx, req.Workspace, req.Attachment)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "recreate_credential_backends":
		var req refRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Ref); err != nil {
			return nil, err
		}
		workspace, err := api.RecreateCredentialBackends(ctx, req.Ref)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "credentials_claim":
		var req workspaceCredentialRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		req.Provider = authenticatedCredentialProvider(ctx)
		req.ProviderSource = "remote"
		if req.Provider.ID == "" {
			return nil, fmt.Errorf("credential provider identity is unavailable")
		}
		status, err := api.ClaimWorkspaceCredentials(ctx, req)
		value = status
		if err != nil {
			return nil, err
		}
	case "credentials_release":
		var req workspaceCredentialRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		status, err := api.ReleaseWorkspaceCredentials(ctx, req.Workspace)
		value = status
		if err != nil {
			return nil, err
		}
	case "credentials_status":
		var req workspaceCredentialRequest
		if len(raw) != 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				return nil, err
			}
		}
		status, err := api.CredentialStatus(ctx, req.Workspace)
		value = status
		if err != nil {
			return nil, err
		}
	case "seen":
		var req workspacePaneRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.Seen(ctx, req.Workspace, req.Pane)
		value = workspace
		if err != nil {
			return nil, err
		}
	case "pane_readiness":
		var req paneReadinessRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		if err := requireAuthoritative(ctx, api, req.Workspace); err != nil {
			return nil, err
		}
		workspace, err := api.Workspace(ctx, req.Workspace)
		if err != nil {
			return nil, err
		}
		pane := workspace.Panes[req.Pane]
		if pane == nil {
			return nil, fmt.Errorf("unknown pane %q", req.Pane)
		}
		attachment := workspace.Attachments[req.Attachment]
		if attachment == nil {
			return nil, fmt.Errorf("unknown attachment %q", req.Attachment)
		}
		value = paneReadinessResponse{
			BackendReady: pane.BackendReady,
			BackendDead:  pane.BackendDead,
			ClientReady:  clientHeartbeatFresh(attachment.ClientHeartbeats[req.Pane], time.Now().UTC()),
		}
	default:
		return nil, fmt.Errorf("unknown remote operation %q", op)
	}
	return json.Marshal(value)
}

func clientHeartbeatFresh(heartbeat, now time.Time) bool {
	age := now.Sub(heartbeat)
	return !heartbeat.IsZero() && age >= -time.Second && age <= 6*time.Second
}

func authoritativeWorkspaces(ctx context.Context, api API) ([]*Workspace, error) {
	workspaces, err := api.Workspaces(ctx)
	if err != nil {
		return nil, err
	}
	result := workspaces[:0]
	for _, workspace := range workspaces {
		if workspace.RemoteHost == "" {
			result = append(result, workspace)
		}
	}
	return result, nil
}

func requireAuthoritative(ctx context.Context, api API, ref string) error {
	workspace, err := api.Workspace(ctx, ref)
	if err != nil {
		return err
	}
	if workspace.RemoteHost != "" {
		return fmt.Errorf("workspace %q is not authoritative on this host", ref)
	}
	return nil
}

func validateRemoteWorkspaceID(id string) error {
	if len(id) != 32 {
		return fmt.Errorf("workspace id %q must be 32 lowercase hexadecimal characters", id)
	}
	for _, character := range id {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return fmt.Errorf("workspace id %q must be 32 lowercase hexadecimal characters", id)
		}
	}
	return nil
}

func validateRemoteWorkspaceCollision(host, workspaceID string, existing *Workspace) error {
	if existing == nil {
		return nil
	}
	if existing.RemoteHost == "" {
		return fmt.Errorf("remote %s workspace %q conflicts with an authoritative local workspace", host, workspaceID)
	}
	if existing.RemoteHost != host {
		return fmt.Errorf("remote %s workspace %q conflicts with a workspace cached from %s", host, workspaceID, existing.RemoteHost)
	}
	return nil
}

func (d *Daemon) cacheRemoteWorkspace(host string, remote *Workspace) (*Workspace, error) {
	if remote == nil {
		return nil, fmt.Errorf("remote %s returned an empty workspace", host)
	}
	if err := validateRemoteWorkspaceID(remote.ID); err != nil {
		return nil, fmt.Errorf("reject remote workspace from %s: %w", host, err)
	}
	d.mu.Lock()
	clone := remote.Clone()
	clone.RemoteHost = host
	normalizeWorkspace(clone)
	var changedKittyPanes []string
	var transitionedPanes []string
	var pendingDetaches []string
	var revokedEndpoints []string
	var deletingEndpoints []string
	var topologyEndpoints []string
	var admissionEndpoints []string
	existing := d.state.Workspaces[clone.ID]
	if err := validateRemoteWorkspaceCollision(host, clone.ID, existing); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if existing != nil {
		topologyChanged := existing.Topology.Generation != clone.Topology.Generation ||
			existing.Topology.Digest != clone.Topology.Digest
		for paneID, pane := range clone.Panes {
			if previous := existing.Panes[paneID]; previous != nil {
				if pane.Notifications == nil {
					pane.Notifications = map[string]NotificationRecord{}
				}
				for key, record := range previous.Notifications {
					if _, present := pane.Notifications[key]; !present {
						pane.Notifications[key] = record
					}
				}
				if previous.State != pane.State {
					transitionedPanes = append(transitionedPanes, paneID)
					changedKittyPanes = append(changedKittyPanes, paneID)
				} else if previous.Title != pane.Title {
					changedKittyPanes = append(changedKittyPanes, paneID)
				}
				// The origin cannot persist a provider's Unix Kitty endpoint.
				// Preserve the binding supplied locally by admit_pane while the
				// same proposal is still pending, or a routine origin snapshot can
				// orphan it again before its admission capture commits.
				if pane.Proposed() && previous.Proposed() && previous.Admission.Endpoint != "" {
					attachmentID := attachmentIDForEndpointLocked(existing, previous.Admission.Endpoint)
					if localAttachment := existing.Attachments[attachmentID]; attachmentID != "" && isLocalUnixAttachment(localAttachment, d.state.Node.ID) {
						pane.Admission.Endpoint = previous.Admission.Endpoint
						pane.Admission.AttachmentID = attachmentID
						pane.Admission.WindowID = previous.Admission.WindowID
						pane.Admission.MissingSince = previous.Admission.MissingSince
						admissionEndpoints = append(admissionEndpoints, pane.Admission.Endpoint)
					}
				}
			}
		}
		for id, localAttachment := range existing.Attachments {
			if !isLocalUnixAttachment(localAttachment, d.state.Node.ID) {
				continue
			}
			if authoritative := clone.Attachments[id]; authoritative != nil {
				local := localAttachment.Clone()
				local.Role = authoritative.Role
				local.Revoked = authoritative.Revoked
				local.ClientHeartbeats = authoritative.ClientHeartbeats
				for paneID := range local.Views {
					pane := clone.Panes[paneID]
					if pane == nil || pane.Retiring() {
						delete(local.Views, paneID)
					}
				}
				if authoritative.Status == AttachmentDetached && local.Status != AttachmentDetached {
					local.Revoked = true
				}
				if !local.Revoked {
					local.RevocationClosed = false
				}
				if local.Revoked && !local.RevocationClosed && local.Status != AttachmentDetached {
					revokedEndpoints = append(revokedEndpoints, local.Endpoint)
				}
				// A detached attachment has no Kitty view left to reconcile.
				// Resurrecting it to Preparing here would also stop the
				// pendingDetaches re-send below from ever converging the origin.
				if local.Status != AttachmentDetached &&
					(topologyChanged || local.AppliedTopologyGeneration != clone.Topology.Generation ||
						local.AppliedTopologyDigest != clone.Topology.Digest) {
					local.Status = AttachmentPreparing
					local.ReconcileStatus = "pending"
					local.ReconcileTargetGeneration = clone.Topology.Generation
					topologyEndpoints = append(topologyEndpoints, local.Endpoint)
				}
				if local.Status == AttachmentDetached && authoritative.Status != AttachmentDetached {
					pendingDetaches = append(pendingDetaches, id)
				}
				clone.Attachments[id] = local
			} else {
				clone.Attachments[id] = localAttachment.Clone()
			}
			if clone.DeletionPending && localAttachment.Status != AttachmentDetached {
				deletingEndpoints = append(deletingEndpoints, localAttachment.Endpoint)
			}
		}
	}
	// An origin can release or re-grant a claim this node provides without ever
	// calling back here; the refreshed mirror is the only notice the provider
	// gets. Treat a claim of ours that vanished or changed generation as the
	// release it is, and retire the reuse state behind it.
	invalidatePIVBGeneration, invalidatePIVB := uint64(0), false
	if existing != nil && existing.CredentialClaim != nil &&
		existing.CredentialClaim.PIVB != nil && existing.CredentialClaim.OwnerNodeID == d.state.Node.ID {
		if clone.CredentialClaim == nil {
			invalidatePIVB = true
		} else if clone.CredentialClaim.Generation != existing.CredentialClaim.Generation {
			invalidatePIVBGeneration, invalidatePIVB = clone.CredentialClaim.Generation, true
		}
	}
	d.state.Workspaces[clone.ID] = clone
	cache := d.state.Remotes[host]
	if cache == nil {
		cache = &RemoteCache{Host: host, Workspaces: map[string]*Workspace{}}
		d.state.Remotes[host] = cache
	}
	cache.Workspaces[clone.ID] = remote.Clone()
	cache.UpdatedAt = time.Now().UTC()
	cache.LastError = ""
	_ = d.store.Save(d.state)
	result := clone.Clone()
	d.mu.Unlock()
	if invalidatePIVB {
		d.invalidatePIVBReuse(result.ID, invalidatePIVBGeneration)
	}
	if existing != nil {
		sort.Strings(changedKittyPanes)
		sort.Strings(transitionedPanes)
		if len(changedKittyPanes) != 0 {
			d.scheduleKittyState(result, changedKittyPanes...)
		}
		if len(transitionedPanes) != 0 {
			d.startWorker(func(ctx context.Context) {
				for _, paneID := range transitionedPanes {
					d.afterRemoteTransitionNotification(ctx, result, paneID)
				}
			})
		}
		for _, attachmentID := range pendingDetaches {
			attachmentID := attachmentID
			d.startWorker(func(ctx context.Context) {
				remoteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, _ = d.remotes.Call(remoteCtx, host, "detach_attachment", attachmentRefRequest{Workspace: result.ID, Attachment: attachmentID})
				cancel()
			})
		}
		for _, endpoint := range revokedEndpoints {
			d.scheduleCapture(endpoint)
		}
		for _, endpoint := range deletingEndpoints {
			endpoint := endpoint
			d.startWorker(func(ctx context.Context) {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_ = d.kitty.CloseWorkspace(callCtx, endpoint, result.ID)
				cancel()
			})
		}
		for _, endpoint := range sortedEndpointSet(topologyEndpoints) {
			d.scheduleTopologyReconcile(endpoint)
		}
		for _, endpoint := range sortedEndpointSet(admissionEndpoints) {
			d.schedulePaneAdmission(endpoint)
		}
	}
	return result, nil
}

func (d *Daemon) cacheRemoteSnapshot(host string, workspaces []*Workspace) error {
	present := map[string]bool{}
	d.mu.Lock()
	for index, workspace := range workspaces {
		if workspace == nil {
			d.mu.Unlock()
			return fmt.Errorf("remote %s snapshot contains an empty workspace at index %d", host, index)
		}
		if err := validateRemoteWorkspaceID(workspace.ID); err != nil {
			d.mu.Unlock()
			return fmt.Errorf("reject remote workspace snapshot from %s: %w", host, err)
		}
		if present[workspace.ID] {
			d.mu.Unlock()
			return fmt.Errorf("remote %s snapshot contains duplicate workspace %q", host, workspace.ID)
		}
		if err := validateRemoteWorkspaceCollision(host, workspace.ID, d.state.Workspaces[workspace.ID]); err != nil {
			d.mu.Unlock()
			return err
		}
		present[workspace.ID] = true
	}
	d.mu.Unlock()
	for _, workspace := range workspaces {
		if _, err := d.cacheRemoteWorkspace(host, workspace); err != nil {
			return err
		}
	}
	d.mu.Lock()
	staleSet := map[string]bool{}
	if cache := d.state.Remotes[host]; cache != nil {
		for id := range cache.Workspaces {
			if !present[id] {
				staleSet[id] = true
			}
		}
	}
	for id, workspace := range d.state.Workspaces {
		if workspace.RemoteHost == host && !present[id] {
			staleSet[id] = true
		}
	}
	d.mu.Unlock()
	for id := range staleSet {
		d.evictRemoteWorkspace(host, id)
	}
	return nil
}

func (d *Daemon) evictRemoteWorkspace(host, workspaceID string) {
	if workspaceID == "" {
		return
	}
	d.mu.Lock()
	var endpoints []string
	evicted := false
	workspace := d.state.Workspaces[workspaceID]
	if workspace != nil && workspace.RemoteHost == host {
		for _, attachment := range workspace.Attachments {
			if attachment.Node.ID == d.state.Node.ID && attachment.Status != AttachmentDetached && strings.HasPrefix(attachment.Endpoint, "unix:") {
				attachment.Status = AttachmentDetached
				attachment.Views = map[string]RuntimeView{}
				endpoints = append(endpoints, attachment.Endpoint)
			}
		}
		delete(d.state.Workspaces, workspaceID)
		evicted = true
	}
	if cache := d.state.Remotes[host]; cache != nil {
		delete(cache.Workspaces, workspaceID)
		cache.UpdatedAt = time.Now().UTC()
	}
	_ = d.store.Save(d.state)
	d.mu.Unlock()
	if evicted {
		_ = d.store.RemoveWorkspaceSessions(workspaceID)
	}
	for _, endpoint := range endpoints {
		endpoint := endpoint
		d.startWorker(func(ctx context.Context) {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = d.kitty.CloseWorkspace(callCtx, endpoint, workspaceID)
			cancel()
		})
	}
}

package zka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Daemon struct {
	mu                       sync.Mutex
	lifeMu                   sync.Mutex
	attentionMu              sync.Mutex
	captureMu                sync.Mutex
	projectionMu             sync.Mutex
	topologyMu               sync.Mutex
	cleanupMu                sync.Mutex
	credentialMu             sync.Mutex
	credentialSessionStateMu sync.Mutex
	credentialMigrationMu    sync.Mutex
	wg                       sync.WaitGroup

	paths    Paths
	store    *Store
	state    StateData
	config   Config
	runner   CommandRunner
	proc     processTree
	kitty    KittyClient
	desktop  DesktopNotifier
	logger   *log.Logger
	sshAgent sshAgentInfo

	providerEnvironment       []string
	providerEnvironmentIssues []string
	credentialSessionGate     chan struct{}
	credentialSessionOwner    credentialSessionOwner
	credentialSessionProbe    func(map[string]string) error

	ctx                   context.Context
	cancel                context.CancelFunc
	listener              net.Listener
	watcher               *net.UnixConn
	cardLeaseListener     net.Listener
	cardLease             *smartCardLease
	conns                 map[net.Conn]struct{}
	started               bool
	closed                bool
	workerErr             error
	events                chan WatcherEvent
	capturing             map[string]bool
	captureAgain          map[string]bool
	admitting             map[string]bool
	admitAgain            map[string]bool
	reconciling           map[string]bool
	reconcileAgain        map[string]bool
	deferredReconcile     map[string]bool
	captureHold           map[string]int
	captureHoldUntil      map[string]time.Time
	projectionPending     map[string]map[string]string
	projectionInFlight    map[string]map[string]string
	projectionRunning     map[string]bool
	backoff               map[string]*endpointBackoff
	topologyOps           map[string]*sync.Mutex
	cleaning              map[string]bool
	cleanups              map[string]*sync.Mutex
	deleted               map[string]string
	remotes               *RemoteManager
	attentionSubs         map[chan struct{}]struct{}
	credentialSSHSources  map[string]string
	credentialOpenPGP     map[string]*credentialOpenPGPManifest
	credentialActive      map[string]int
	credentialNotices     map[string]credentialNoticeState
	credentialWindowState map[string]*credentialWindowNoticeState
	credentialTransports  map[string]incomingCredentialTransport
	credentialClaims      map[string]*sync.Mutex
	credentialRoutes      map[string]*credentialRouteListener
	credentialRoutePaths  map[string]string
	credentialInteractive func() bool
}

func NewDaemon(paths Paths, runner CommandRunner, logger *log.Logger) (*Daemon, error) {
	if paths.AgentDir == "" && paths.RuntimeDir != "" {
		paths.AgentDir = filepath.Join(paths.RuntimeDir, "agents")
	}
	if paths.CardLeaseSocket == "" && paths.RuntimeDir != "" {
		paths.CardLeaseSocket = filepath.Join(paths.RuntimeDir, "card-lease.sock")
	}
	if runner == nil {
		runner = ExecRunner{}
	}
	if logger == nil {
		logger = log.New(os.Stderr, "zkad: ", log.LstdFlags)
	}
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	providerEnvironment, providerEnvironmentIssues := sanitizeProviderEnvironment(paths, os.Environ())
	providerSSHSocket := environmentValue(providerEnvironment, "SSH_AUTH_SOCK")
	store := NewStore(paths)
	store.SetLogger(logger)
	state, err := store.Load()
	if err != nil {
		return nil, err
	}
	if state.Node.ID == "" {
		state.Node.ID, err = randomID()
		if err != nil {
			return nil, err
		}
	}
	if state.Node.Name == "" {
		state.Node.Name, _ = os.Hostname()
		if state.Node.Name == "" {
			state.Node.Name = "localhost"
		}
	}
	state.Node.Platform = runtime.GOOS + "/" + runtime.GOARCH
	now := time.Now().UTC()
	sweptNotifications := 0
	for _, workspace := range state.Workspaces {
		normalizeWorkspace(workspace)
		// A reservation can only be owned by a live worker, and at process start
		// there are none, so anything still marked in flight was lost to a crash
		// or a kill. Convert it to a retryable failure rather than a phantom
		// that is neither delivered nor retried.
		sweptNotifications += sweepInFlightNotifications(workspace, now)
		for _, pane := range workspace.Panes {
			if pane.State == StateWorking || pane.State == StateBlocked {
				pane.State = StateUnknown
				pane.Evidence = Evidence{Source: "zkad", Event: "daemon_restart", Detail: "fresh agent evidence required", Timestamp: now}
				pane.UpdatedAt = now
			}
			pane.BackendStart = false
		}
		workspace.RecomputeAttention()
		for _, attachment := range workspace.Attachments {
			// Client readiness is a live assertion made by each zmx attach
			// process. A restarted daemon must wait for a fresh heartbeat.
			attachment.ClientHeartbeats = map[string]time.Time{}
		}
	}
	if err := store.Save(state); err != nil {
		return nil, err
	}
	if sweptNotifications > 0 {
		logger.Printf("recovered %d notification(s) reserved before shutdown", sweptNotifications)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &Daemon{
		paths:  paths,
		store:  store,
		state:  state,
		config: cfg,
		runner: runner,
		proc:   procFS{},
		kitty: KittyClient{
			Runner:  runner,
			Command: cfg.Kitty.KittenCommand,
		},
		logger:                    logger,
		sshAgent:                  newSSHAgentInfo(cfg, providerSSHSocket),
		providerEnvironment:       append([]string(nil), providerEnvironment...),
		providerEnvironmentIssues: append([]string(nil), providerEnvironmentIssues...),
		credentialSessionGate:     make(chan struct{}, 1),
		credentialSessionProbe:    probeGraphicalCredentialSession,
		ctx:                       ctx,
		cancel:                    cancel,
		events:                    make(chan WatcherEvent, 128),
		capturing:                 map[string]bool{},
		captureAgain:              map[string]bool{},
		admitting:                 map[string]bool{},
		admitAgain:                map[string]bool{},
		reconciling:               map[string]bool{},
		reconcileAgain:            map[string]bool{},
		deferredReconcile:         map[string]bool{},
		captureHold:               map[string]int{},
		captureHoldUntil:          map[string]time.Time{},
		projectionPending:         map[string]map[string]string{},
		projectionInFlight:        map[string]map[string]string{},
		projectionRunning:         map[string]bool{},
		backoff:                   map[string]*endpointBackoff{},
		topologyOps:               map[string]*sync.Mutex{},
		cleaning:                  map[string]bool{},
		cleanups:                  map[string]*sync.Mutex{},
		deleted:                   map[string]string{},
		conns:                     map[net.Conn]struct{}{},
		attentionSubs:             map[chan struct{}]struct{}{},
		credentialSSHSources:      map[string]string{},
		credentialOpenPGP:         map[string]*credentialOpenPGPManifest{},
		credentialActive:          map[string]int{},
		credentialNotices:         map[string]credentialNoticeState{},
		credentialWindowState:     map[string]*credentialWindowNoticeState{},
		credentialTransports:      map[string]incomingCredentialTransport{},
		credentialClaims:          map[string]*sync.Mutex{},
		credentialRoutes:          map[string]*credentialRouteListener{},
		credentialRoutePaths:      map[string]string{},
		cardLease:                 newSmartCardLease(),
	}
	d.credentialSessionGate <- struct{}{}
	store.SetOnSave(d.signalAttention)
	// Constructor injection rather than a setter: d exists by this point, so
	// there is no window in which the notifier can receive a button press
	// without a handler to route it to.
	if cfg.Headless {
		// No session bus will ever exist here; a no-op notifier keeps the
		// D-Bus dial-and-backoff loop out of the journal entirely.
		d.desktop = noopDesktopNotifier{}
	} else {
		d.desktop = newDBusNotifier(logger, d.handleDesktopAction)
	}
	d.remotes = NewRemoteManager(d)
	return d, nil
}

// Start owns every long-lived worker and returns only after both local sockets
// are bound. Close is idempotent and Wait joins all workers.
func (d *Daemon) Start() error {
	d.lifeMu.Lock()
	if d.closed {
		d.lifeMu.Unlock()
		return fmt.Errorf("daemon has already been closed")
	}
	if d.started {
		d.lifeMu.Unlock()
		return nil
	}
	ln, err := listenUnix(d.paths.Socket)
	if err != nil {
		d.lifeMu.Unlock()
		return err
	}
	watcher, err := listenUnixgram(d.paths.WatcherSocket)
	if err != nil {
		_ = ln.Close()
		d.lifeMu.Unlock()
		return err
	}
	cardLeaseListener, err := listenUnix(d.paths.CardLeaseSocket)
	if err != nil {
		_ = watcher.Close()
		_ = ln.Close()
		d.lifeMu.Unlock()
		return err
	}
	d.listener = ln
	d.watcher = watcher
	d.cardLeaseListener = cardLeaseListener
	d.started = true
	d.logger.Printf("listening on %s", d.paths.Socket)
	d.startWorkerLocked(func(ctx context.Context) { d.acceptLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.watcherReadLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.topologyLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.backendReconcileLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.notificationRetryLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.credentialRouteLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.credentialProviderReconnectLoop(ctx) })
	d.startWorkerLocked(func(ctx context.Context) { d.cardLeaseLoop(ctx) })
	d.lifeMu.Unlock()
	d.resumeLifecycleCleanup()
	d.resumeTopologyReconciliation()
	return nil
}

func (d *Daemon) Close() error {
	d.lifeMu.Lock()
	if d.closed {
		d.lifeMu.Unlock()
		return nil
	}
	d.closed = true
	d.cancel()
	if d.listener != nil {
		_ = d.listener.Close()
	}
	if d.watcher != nil {
		_ = d.watcher.Close()
	}
	if d.cardLeaseListener != nil {
		_ = d.cardLeaseListener.Close()
	}
	for conn := range d.conns {
		_ = conn.Close()
	}
	d.remotes.Close()
	d.lifeMu.Unlock()
	d.closeAllCredentialRoutes()
	// After the unlock and before the join: the notifier's signal goroutine
	// calls startWorker, which takes lifeMu. Shutting it down while holding
	// lifeMu would deadlock, and startWorker's closed check does not help
	// because it acquires the lock before observing it.
	d.desktop.Shutdown()
	d.wg.Wait()
	_ = os.Remove(d.paths.WatcherSocket)
	return nil
}

func (d *Daemon) Wait() error {
	d.wg.Wait()
	d.lifeMu.Lock()
	defer d.lifeMu.Unlock()
	return d.workerErr
}

func (d *Daemon) Serve(ctx context.Context) error {
	if err := d.Start(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-d.ctx.Done():
	}
	_ = d.Close()
	return d.Wait()
}

func (d *Daemon) startWorker(work func(context.Context)) bool {
	d.lifeMu.Lock()
	defer d.lifeMu.Unlock()
	return d.startWorkerLocked(work)
}

func (d *Daemon) startWorkerLocked(work func(context.Context)) bool {
	if d.closed {
		return false
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		work(d.ctx)
	}()
	return true
}

func (d *Daemon) failWorker(err error) {
	if err == nil {
		return
	}
	d.lifeMu.Lock()
	if d.workerErr == nil {
		d.workerErr = err
		d.logger.Printf("worker failed: %v", err)
		d.cancel()
		if d.listener != nil {
			_ = d.listener.Close()
		}
		if d.watcher != nil {
			_ = d.watcher.Close()
		}
		for conn := range d.conns {
			_ = conn.Close()
		}
	}
	d.lifeMu.Unlock()
}

// Kept private for tests and short-lived asynchronous transitions.
func (d *Daemon) waitBackground() { _ = d.Wait() }

func (d *Daemon) acceptLoop(ctx context.Context) {
	for {
		conn, err := d.listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			d.failWorker(fmt.Errorf("accept daemon connection: %w", err))
			return
		}
		client := conn
		d.lifeMu.Lock()
		if d.closed {
			d.lifeMu.Unlock()
			_ = client.Close()
			return
		}
		d.conns[client] = struct{}{}
		d.lifeMu.Unlock()
		d.startWorker(func(workerCtx context.Context) { d.handleConn(workerCtx, client) })
	}
}

func (d *Daemon) handleConn(ctx context.Context, conn net.Conn) {
	defer func() {
		_ = conn.Close()
		d.lifeMu.Lock()
		delete(d.conns, conn)
		d.lifeMu.Unlock()
	}()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	dec := json.NewDecoder(io.LimitReader(conn, maxProtocolMessage))
	var req request
	if err := dec.Decode(&req); err != nil {
		d.writeResponse(conn, nil, fmt.Errorf("decode request: %w", err))
		return
	}
	if req.Version != daemonProtocolVersion {
		d.writeResponse(conn, nil, fmt.Errorf("unsupported protocol %d (daemon requires %d; upgrade and restart all zka peers)", req.Version, daemonProtocolVersion))
		return
	}
	_ = conn.SetDeadline(time.Time{})
	if req.Op == "watch_attention" {
		d.watchAttention(ctx, conn)
		return
	}
	callDeadline := time.Now().Add(60 * time.Second)
	if req.DeadlineUnixNano > 0 {
		requestDeadline := time.Unix(0, req.DeadlineUnixNano)
		if requestDeadline.Before(callDeadline) {
			callDeadline = requestDeadline
		}
	}
	callCtx, cancel := context.WithDeadline(ctx, callDeadline)
	defer cancel()
	if operationNeedsLocalPeer(req.Op) {
		callCtx = contextWithLocalPeer(callCtx, conn)
	}
	if req.Op == "remote_call" {
		var remote remoteDaemonRequest
		if json.Unmarshal(req.Payload, &remote) == nil && remote.AllowAuthentication {
			// Explicit SSH authentication belongs to the callers still waiting
			// on this socket. EOF cancels their request immediately.
			go func() {
				var unused [1]byte
				_, _ = conn.Read(unused[:])
				cancel()
			}()
		}
	}
	data, err := d.dispatch(callCtx, req.Op, req.Payload)
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	d.writeResponse(conn, data, err)
}

func operationNeedsLocalPeer(op string) bool {
	switch op {
	case "credential_session_refresh", "credential_provider_diagnostics", "credentials_activate_local", "remote_call", "pane_process_event":
		return true
	default:
		return false
	}
}

func (d *Daemon) writeResponse(w io.Writer, data any, callErr error) {
	res := response{Version: daemonProtocolVersion, OK: callErr == nil}
	if callErr != nil {
		res.Error = callErr.Error()
	} else if data != nil {
		res.Data, _ = json.Marshal(data)
	}
	_ = json.NewEncoder(w).Encode(res)
}

type PaneSpec struct {
	CWD           string        `json:"cwd,omitempty"`
	Title         string        `json:"title,omitempty"`
	LaunchOptions launchOptions `json:"launch_options,omitempty"`
}

type createWorkspaceRequest struct {
	Name  string     `json:"name,omitempty"`
	Shell []string   `json:"shell,omitempty"`
	Panes []PaneSpec `json:"panes"`
	// Topology, when non-empty, makes creation a headless genesis: the desired
	// topology and manifest are installed atomically with the panes, so the
	// workspace is attachable before any Kitty has ever displayed it.
	Topology  []GenesisOSWindow `json:"topology,omitempty"`
	FocusPane *int              `json:"focus_pane,omitempty"`
	// CreationKey deduplicates replays of the same birth request: the caller
	// generates it once per command invocation, the daemon persists it on the
	// workspace, and a request carrying an already-seen key returns that
	// workspace instead of a name collision. The remote-call retry loop
	// replays the identical payload after an SSH drop, which is exactly the
	// window this closes. Empty means no deduplication.
	CreationKey string `json:"creation_key,omitempty"`
}

type refRequest struct {
	Ref string `json:"ref"`
}

type workspacePaneRequest struct {
	Workspace string `json:"workspace"`
	Pane      string `json:"pane,omitempty"`
	CWD       string `json:"cwd,omitempty"`
	// Endpoint and WindowID identify the Kitty window this pane belongs to, so
	// admission can be decided from evidence rather than from a timer.
	Endpoint string `json:"endpoint,omitempty"`
	WindowID int64  `json:"window_id,omitempty"`
	// InheritFromPane names the pane the user was looking at when this one was
	// opened, so the new pane can start in that shell's current directory.
	InheritFromPane string `json:"inherit_from_pane,omitempty"`
}

type preparePaneResponse struct {
	Workspace *Workspace `json:"workspace"`
	Pane      *Pane      `json:"pane"`
	Create    bool       `json:"create"`
}

type allocatePaneResponse struct {
	Workspace *Workspace `json:"workspace"`
	Pane      *Pane      `json:"pane"`
}

type allocatePaneRequest struct {
	Workspace string `json:"workspace"`
	Key       string `json:"key,omitempty"`
	CWD       string `json:"cwd,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	WindowID  int64  `json:"window_id,omitempty"`
	// InheritFromPane names the pane the user was looking at. For a remote
	// workspace this is the only usable cwd signal: the requesting host's own
	// directory is meaningless on the origin.
	InheritFromPane string `json:"inherit_from_pane,omitempty"`
}

// admitPaneRequest asks the daemon to commit a freshly tagged pane into the
// desired topology from a real Kitty capture.
type admitPaneRequest struct {
	Workspace string `json:"workspace"`
	Pane      string `json:"pane"`
	Endpoint  string `json:"endpoint,omitempty"`
}

type backendReconcileRequest struct {
	Workspace string `json:"workspace,omitempty"`
}

type backendReconcileResponse struct {
	Marked    []string `json:"marked,omitempty"`
	Recovered []string `json:"recovered,omitempty"`
	Deleted   []string `json:"deleted,omitempty"`
}

type attachmentRequest struct {
	Workspace  string     `json:"workspace"`
	Attachment Attachment `json:"attachment"`
}

type attachmentRefRequest struct {
	Workspace  string `json:"workspace"`
	Attachment string `json:"attachment"`
}

type topologyReconcileRequest struct {
	Workspace  string `json:"workspace"`
	Attachment string `json:"attachment,omitempty"`
}

type topologyAdoptRequest struct {
	Workspace  string `json:"workspace"`
	Attachment string `json:"attachment,omitempty"`
	Confirm    string `json:"confirm,omitempty"`
}

type topologyAdoptResponse struct {
	Workspace       *Workspace `json:"workspace,omitempty"`
	DesiredDigest   string     `json:"desired_digest"`
	CandidateDigest string     `json:"candidate_digest"`
	DesiredShape    string     `json:"desired_shape"`
	CandidateShape  string     `json:"candidate_shape"`
	ConfirmToken    string     `json:"confirm_token,omitempty"`
	Applied         bool       `json:"applied"`
}

type attachmentUpdateRequest struct {
	Workspace          string                 `json:"workspace"`
	Attachment         string                 `json:"attachment"`
	ExpectedRevision   uint64                 `json:"expected_revision,omitempty"`
	TopologyGeneration uint64                 `json:"topology_generation,omitempty"`
	TopologyDigest     string                 `json:"topology_digest,omitempty"`
	ObservedTopology   []Node                 `json:"observed_topology,omitempty"`
	Status             AttachmentStatus       `json:"status,omitempty"`
	Views              map[string]RuntimeView `json:"views,omitempty"`
	Error              string                 `json:"error,omitempty"`
}

type attachmentPaneReadyRequest struct {
	Workspace  string `json:"workspace"`
	Attachment string `json:"attachment"`
	Pane       string `json:"pane"`
	Ready      bool   `json:"ready"`
}

type manifestUpdateRequest struct {
	Workspace                string                  `json:"workspace"`
	Attachment               string                  `json:"attachment"`
	Intent                   topologyUpdateIntent    `json:"intent,omitempty"`
	ExpectedRevision         uint64                  `json:"expected_revision,omitempty"`
	BaseTopologyGeneration   uint64                  `json:"base_topology_generation,omitempty"`
	BaseTopologyDigest       string                  `json:"base_topology_digest,omitempty"`
	VerifyTopologyGeneration uint64                  `json:"verify_topology_generation,omitempty"`
	SourceStatus             AttachmentStatus        `json:"source_status,omitempty"`
	SourceReconcileStatus    TopologyReconcileStatus `json:"source_reconcile_status,omitempty"`
	SourceAppliedGeneration  uint64                  `json:"source_applied_generation,omitempty"`
	SourceAppliedDigest      string                  `json:"source_applied_digest,omitempty"`
	ConfirmedTopologyDigest  string                  `json:"confirmed_topology_digest,omitempty"`
	Manifest                 Manifest                `json:"manifest"`
	Views                    map[string]RuntimeView  `json:"views"`
}

type topologyUpdateIntent string

const (
	topologyUpdateUserCapture topologyUpdateIntent = "user-capture"
	topologyUpdateAdmission   topologyUpdateIntent = "pane-admission"
	topologyUpdateVerify      topologyUpdateIntent = "reconcile-verification"
	topologyUpdateGenesis     topologyUpdateIntent = "genesis"
	topologyUpdateOperator    topologyUpdateIntent = "operator-adopt"
)

func populateManifestSource(req *manifestUpdateRequest, workspace *Workspace, attachment *Attachment, intent topologyUpdateIntent) {
	req.Intent = intent
	req.BaseTopologyGeneration = workspace.Topology.Generation
	req.BaseTopologyDigest = workspace.Topology.Digest
	req.SourceStatus = attachment.Status
	req.SourceReconcileStatus = attachment.ReconcileStatus
	req.SourceAppliedGeneration = attachment.AppliedTopologyGeneration
	req.SourceAppliedDigest = attachment.AppliedTopologyDigest
}

type renameWorkspaceRequest struct {
	Workspace        string `json:"workspace"`
	Name             string `json:"name"`
	ExpectedRevision uint64 `json:"expected_revision,omitempty"`
}

type closePanesRequest struct {
	Workspace              string                 `json:"workspace"`
	Attachment             string                 `json:"attachment"`
	ExpectedRevision       uint64                 `json:"expected_revision"`
	BaseTopologyGeneration uint64                 `json:"base_topology_generation,omitempty"`
	BaseTopologyDigest     string                 `json:"base_topology_digest,omitempty"`
	Panes                  []string               `json:"panes"`
	Manifest               Manifest               `json:"manifest"`
	Views                  map[string]RuntimeView `json:"views"`
}

type killWorkspaceRequest struct {
	WorkspaceID string `json:"workspace_id"`
}

type workspaceDeletionResponse struct {
	DeletedWorkspaceID string   `json:"deleted_workspace_id"`
	Name               string   `json:"name"`
	Remaining          []string `json:"remaining,omitempty"`
}

type moveCommitRequest struct {
	Workspace        string `json:"workspace"`
	Destination      string `json:"destination"`
	ExpectedRevision uint64 `json:"expected_revision"`
}

type moveCommitResponse struct {
	Workspace *Workspace  `json:"workspace"`
	Previous  *Attachment `json:"previous,omitempty"`
}

func decodePayload(raw json.RawMessage, out any) error {
	if len(raw) == 0 {
		return fmt.Errorf("missing request payload")
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("invalid request payload: %w", err)
	}
	return nil
}

func (d *Daemon) dispatch(ctx context.Context, op string, raw json.RawMessage) (any, error) {
	switch op {
	case "ping":
		return map[string]any{"pid": os.Getpid(), "schema_version": stateSchemaVersion, "protocol_version": daemonProtocolVersion, "remote_protocol_version": remoteProtocolVersion, "node": d.state.Node}, nil
	case "node":
		return d.state.Node, nil
	case "ssh_agent":
		return d.sshAgent, nil
	case "sway_ipc":
		return probeSwayIPC(ctx, d.runner, d.config.Focus.SwayCommand)
	case "create_workspace":
		var req createWorkspaceRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.createWorkspace(req)
	case "delete_workspace":
		var req refRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return nil, d.deleteWorkspace(req.Ref)
	case "get_workspace":
		var req refRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.getWorkspace(req.Ref)
	case "list_workspaces":
		return d.listWorkspaces(), nil
	case "attention_snapshot":
		return d.attentionSnapshot(), nil
	case "pause_attention":
		return d.setAttentionPaused(true)
	case "resume_attention":
		return d.setAttentionPaused(false)
	case "toggle_attention":
		return d.toggleAttentionPaused()
	case "prepare_pane":
		var req workspacePaneRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.preparePane(req)
	case "allocate_pane":
		var req allocatePaneRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.allocatePane(req)
	case "reconcile_backends":
		var req backendReconcileRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.reconcileBackends(ctx, req.Workspace)
	case "admit_pane":
		var req admitPaneRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.admitPane(ctx, req)
	case "reconcile_topology":
		var req topologyReconcileRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.reconcileTopology(ctx, req)
	case "adopt_layout":
		var req topologyAdoptRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.adoptLayout(ctx, req)
	case "register_attachment":
		var req attachmentRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.registerAttachment(req.Workspace, req.Attachment)
	case "get_attachment":
		var req attachmentRefRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.getAttachment(req.Workspace, req.Attachment)
	case "update_attachment":
		var req attachmentUpdateRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.updateAttachment(req)
	case "set_attachment_pane_ready":
		var req attachmentPaneReadyRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.setAttachmentPaneReady(req)
	case "credentials_claim":
		var req workspaceCredentialRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.claimWorkspaceCredentials(ctx, req)
	case "credentials_release":
		var req workspaceCredentialRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.releaseWorkspaceCredentials(req.Workspace)
	case "credentials_activate_local":
		var req workspaceCredentialRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.activateLocalCredentialBundle(ctx, req.Workspace, req.Bundle, req.IfUnclaimed, d.callerSSHSocket(ctx, req.CallerSSHAuthSock), req.OwnerAttachmentID, req.WindowSeconds)
	case "recreate_credential_backends":
		var req refRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.recreateCredentialBackends(ctx, req.Ref)
	case "credential_session_refresh":
		var req credentialSessionRefreshRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.refreshCredentialSession(ctx, req), nil
	case "credential_provider_diagnostics":
		return d.credentialProviderDiagnostics(ctx), nil
	case "credentials_endpoint":
		var req workspaceCredentialRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.pivbEndpoint(req.Workspace)
	case "credentials_status":
		var req workspaceCredentialRequest
		if len(raw) != 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				return nil, err
			}
		}
		if req.Workspace != "" {
			status, err := d.workspaceCredentialStatus(req.Workspace)
			if err != nil {
				return nil, err
			}
			all := d.allCredentialStatuses()
			for _, candidate := range all.Workspaces {
				if candidate.WorkspaceID == status.WorkspaceID {
					status = candidate
					break
				}
			}
			return credentialStatusResponse{Transport: all.Transport, Workspaces: []workspaceCredentialStatus{status}, ActiveOperations: all.ActiveOperations}, nil
		}
		return d.allCredentialStatuses(), nil
	case "credentials_transport_session":
		var req credentialTransportSessionRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return nil, d.setIncomingCredentialTransport(req)
	case "update_manifest":
		var req manifestUpdateRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.updateManifest(req)
	case "rename_workspace":
		var req renameWorkspaceRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.renameWorkspace(req)
	case "close_panes":
		var req closePanesRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.closePanes(ctx, req)
	case "kill_workspace":
		var req killWorkspaceRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.killWorkspace(ctx, req.WorkspaceID)
	case "commit_move":
		var req moveCommitRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.commitMove(req)
	case "detach_attachment":
		var req attachmentRefRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.detachAttachment(req.Workspace, req.Attachment)
	case "event":
		var event Event
		if err := decodePayload(raw, &event); err != nil {
			return nil, err
		}
		return d.applyEvent(ctx, event)
	case "pane_process_event":
		var event Event
		if err := decodePayload(raw, &event); err != nil {
			return nil, err
		}
		return d.applyEvent(ctx, event)
	case "seen":
		var req workspacePaneRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.markSeen(req.Workspace, req.Pane)
	case "pane_transport":
		var req paneTransportRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		return d.remotes.paneTransport(ctx, req)
	case "remote_call":
		var req remoteDaemonRequest
		if err := decodePayload(raw, &req); err != nil {
			return nil, err
		}
		if req.Op == "credentials_claim" {
			req.CallerSSHAuthSock = d.callerSSHSocket(ctx, req.CallerSSHAuthSock)
			var claim workspaceCredentialRequest
			if err := decodePayload(req.Payload, &claim); err != nil {
				return nil, err
			}
			manifest, err := buildCredentialBundleManifestForSocket(ctx, d.config, claim.Bundle, d.providerRunner(), d.credentialSSHSocketForCaller(req.CallerSSHAuthSock))
			if err != nil {
				return nil, err
			}
			claim.Manifest = manifest
			req.Payload, err = json.Marshal(claim)
			if err != nil {
				return nil, err
			}
		}
		result, err := d.remotes.call(ctx, req.Host, req.Op, json.RawMessage(req.Payload), req.AllowAuthentication)
		if err == nil {
			d.reconcileCredentialProviderSources(req, result)
		}
		return result, withSSHAgentMismatchHint(err, d.sshAgent, req.CallerSSHAuthSock)
	default:
		return nil, unknownDaemonOperationError(op)
	}
}

func (d *Daemon) callerSSHSocket(ctx context.Context, legacy string) string {
	peer := localPeerFromContext(ctx)
	if peer.Err != nil {
		return legacy
	}
	socket := peer.Environment["SSH_AUTH_SOCK"]
	if pathWithin(d.paths.AgentDir, socket) {
		return ""
	}
	return socket
}

func (d *Daemon) createWorkspace(req createWorkspaceRequest) (*Workspace, error) {
	if len(req.Panes) == 0 {
		req.Panes = []PaneSpec{{}}
	}
	if err := validateGenesisRequest(&req); err != nil {
		return nil, err
	}
	if len(req.Shell) == 0 {
		req.Shell = append([]string(nil), d.config.Shell.Command...)
	}
	if len(req.Shell) == 0 || req.Shell[0] == "" {
		return nil, fmt.Errorf("workspace shell must not be empty")
	}
	id, err := randomID()
	if err != nil {
		return nil, err
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		req.Name = "workspace-" + shortID(id)
	}
	if err := validateName(req.Name); err != nil {
		return nil, err
	}
	if req.CreationKey != "" && validateRemoteWorkspaceID(req.CreationKey) != nil {
		return nil, fmt.Errorf("creation key %q must be 32 lowercase hexadecimal characters", req.CreationKey)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if req.CreationKey != "" {
		for _, existing := range d.state.Workspaces {
			if existing.RemoteHost == "" && existing.CreationKey == req.CreationKey {
				// A replayed birth after a dropped response returns the
				// workspace it already created instead of a name collision.
				return existing.Clone(), nil
			}
		}
	}
	for _, existing := range d.state.Workspaces {
		if existing.RemoteHost == "" && existing.Name == req.Name {
			return nil, fmt.Errorf("workspace name %q already exists", req.Name)
		}
	}
	now := time.Now().UTC()
	workspace := &Workspace{
		ID: id, Name: req.Name, CreationKey: req.CreationKey, Origin: d.state.Node, Revision: 1,
		Shell: append([]string(nil), req.Shell...), Panes: map[string]*Pane{},
		Attachments: map[string]*Attachment{}, Attention: StateUnknown,
		CreatedAt: now, UpdatedAt: now,
	}
	paneIDs := make([]string, 0, len(req.Panes))
	for position, spec := range req.Panes {
		// Genesis panes are admitted from the outset: they define the workspace
		// rather than joining an existing topology.
		pane, paneErr := newPane(workspace.ID, position, spec, PaneAdmitted, now)
		if paneErr != nil {
			return nil, paneErr
		}
		workspace.Panes[pane.ID] = pane
		paneIDs = append(paneIDs, pane.ID)
	}
	workspace.RecomputeAttention()
	if len(req.Topology) != 0 {
		// The workspace is not yet in d.state, so a failed install persists
		// nothing at all.
		if err := installGenesisTopology(workspace, req, paneIDs); err != nil {
			return nil, err
		}
	}
	d.state.Workspaces[workspace.ID] = workspace
	if err := d.store.Save(d.state); err != nil {
		delete(d.state.Workspaces, workspace.ID)
		return nil, err
	}
	return workspace.Clone(), nil
}

func newPane(workspaceID string, position int, spec PaneSpec, phase PaneLifecycle, now time.Time) (*Pane, error) {
	id, err := randomID()
	if err != nil {
		return nil, err
	}
	title := spec.Title
	if title == "" {
		title = "shell"
	}
	return &Pane{
		ID: id, Position: position, Backend: BackendRef{Kind: "zmx", Ref: backendName(workspaceID, id)},
		CWD: spec.CWD, Title: title, State: StateUnknown,
		LaunchOptions: spec.LaunchOptions.clone(),
		Phase:         phase, PhaseAt: now,
		Evidence:      Evidence{Source: "zka", Event: "pane_created", Timestamp: now},
		Notifications: map[string]NotificationRecord{}, CreatedAt: now, UpdatedAt: now,
	}, nil
}

func (d *Daemon) deleteWorkspace(ref string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(ref)
	if err != nil {
		return err
	}
	if workspace.RemoteHost != "" {
		return d.forgetRemoteWorkspaceLocked(workspace)
	}
	if len(workspace.Attachments) != 0 {
		return fmt.Errorf("workspace %q has attachments and cannot be rollback-deleted", workspace.Name)
	}
	for _, pane := range workspace.Panes {
		if pane.BackendCreated || pane.BackendStart {
			return fmt.Errorf("workspace %q has a started backend and cannot be rollback-deleted", workspace.Name)
		}
	}
	delete(d.state.Workspaces, workspace.ID)
	if err := d.store.Save(d.state); err != nil {
		d.state.Workspaces[workspace.ID] = workspace
		return err
	}
	return d.store.RemoveWorkspaceSessions(workspace.ID)
}

// forgetRemoteWorkspaceLocked removes only this daemon's cached copy of a
// remote workspace. The origin remains authoritative and is never contacted;
// reconnecting to it may therefore cache the workspace again later.
func (d *Daemon) forgetRemoteWorkspaceLocked(workspace *Workspace) error {
	for _, attachment := range workspace.Attachments {
		if attachment != nil && attachment.Node.ID == d.state.Node.ID &&
			strings.HasPrefix(attachment.Endpoint, "unix:") && attachment.Status != AttachmentDetached {
			return fmt.Errorf("workspace %q is attached on this machine; detach it before forgetting", workspace.Name)
		}
	}
	if err := d.store.RemoveWorkspaceSessions(workspace.ID); err != nil {
		return fmt.Errorf("remove generated sessions for workspace %q: %w", workspace.Name, err)
	}

	host := workspace.RemoteHost
	cache, cachePresent := d.state.Remotes[host]
	if cache == nil {
		delete(d.state.Remotes, host)
	} else {
		updated := *cache
		if cache.Workspaces != nil {
			updated.Workspaces = make(map[string]*Workspace, len(cache.Workspaces))
			for id, cached := range cache.Workspaces {
				if id != workspace.ID {
					updated.Workspaces[id] = cached
				}
			}
		}
		if len(updated.Workspaces) == 0 {
			delete(d.state.Remotes, host)
		} else {
			d.state.Remotes[host] = &updated
		}
	}
	delete(d.state.Workspaces, workspace.ID)
	if err := d.store.Save(d.state); err != nil {
		d.state.Workspaces[workspace.ID] = workspace
		if cachePresent {
			d.state.Remotes[host] = cache
		} else {
			delete(d.state.Remotes, host)
		}
		return err
	}
	d.closeDesktopNotifications(context.Background(), workspace, "")
	return nil
}

func (d *Daemon) getWorkspace(ref string) (*Workspace, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(ref)
	if err != nil {
		return nil, err
	}
	return workspace.Clone(), nil
}

func (d *Daemon) listWorkspaces() []*Workspace {
	d.mu.Lock()
	defer d.mu.Unlock()
	result := make([]*Workspace, 0, len(d.state.Workspaces))
	for _, workspace := range d.state.Workspaces {
		result = append(result, workspace.Clone())
	}
	sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.Before(result[j].CreatedAt) })
	return result
}

func (d *Daemon) resolveWorkspaceLocked(ref string) (*Workspace, error) {
	if workspace := d.state.Workspaces[ref]; workspace != nil {
		return workspace, nil
	}
	var found *Workspace
	for _, workspace := range d.state.Workspaces {
		if workspace.Name == ref || strings.HasPrefix(workspace.ID, ref) {
			if found != nil {
				return nil, fmt.Errorf("workspace reference %q is ambiguous", ref)
			}
			found = workspace
		}
	}
	if found == nil {
		return nil, fmt.Errorf("unknown workspace %q", ref)
	}
	return found, nil
}

func resolvePaneLocked(workspace *Workspace, ref string) (*Pane, error) {
	if ref == "" {
		if len(workspace.Panes) == 1 {
			for _, pane := range workspace.Panes {
				return pane, nil
			}
		}
		return nil, fmt.Errorf("workspace %q has %d panes; specify --pane", workspace.Name, len(workspace.Panes))
	}
	if pane := workspace.Panes[ref]; pane != nil {
		return pane, nil
	}
	var found *Pane
	for _, pane := range workspace.Panes {
		if strings.HasPrefix(pane.ID, ref) {
			if found != nil {
				return nil, fmt.Errorf("pane reference %q is ambiguous", ref)
			}
			found = pane
		}
	}
	if found == nil {
		return nil, fmt.Errorf("unknown pane %q", ref)
	}
	return found, nil
}

func (d *Daemon) preparePane(req workspacePaneRequest) (preparePaneResponse, error) {
	// Resolved before the lock: inheritance reads /proc and stats directories,
	// and no syscall may run under the global mutex.
	if req.Pane == "" {
		req.CWD = d.inheritedCWD(req.Workspace, req.InheritFromPane, req.CWD)
	}
	// A new backend receives stable credential paths on first exec. Refuse to
	// reserve its start until those paths are published, so an eager shell can
	// never observe ENOENT and a failed preflight remains safely retryable.
	if err := d.preparePaneCredentialRoutes(d.ctx, req.Workspace, req.Pane); err != nil {
		return preparePaneResponse{}, err
	}
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		d.mu.Unlock()
		return preparePaneResponse{}, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		d.mu.Unlock()
		return preparePaneResponse{}, err
	}
	admission := PaneAdmission{Endpoint: req.Endpoint, WindowID: req.WindowID}
	admission.AttachmentID = attachmentIDForEndpointLocked(workspace, req.Endpoint)
	var pane *Pane
	if req.Pane == "" {
		// A locally opened Kitty window is identified by endpoint and window
		// id, which makes a retried prepare idempotent.
		key := ""
		if req.Endpoint != "" && req.WindowID > 0 {
			key = "kitty:" + req.Endpoint + ":" + strconv.FormatInt(req.WindowID, 10)
		}
		pane, _, err = allocatePaneLocked(workspace, key, req.CWD, admission)
		if err != nil {
			d.mu.Unlock()
			return preparePaneResponse{}, err
		}
	} else {
		pane, err = resolvePaneLocked(workspace, req.Pane)
		if err != nil {
			d.mu.Unlock()
			return preparePaneResponse{}, err
		}
		if pane.Proposed() && req.Endpoint != "" {
			pane.Admission.Endpoint = req.Endpoint
			pane.Admission.WindowID = req.WindowID
			pane.Admission.AttachmentID = admission.AttachmentID
		}
	}
	create := !pane.BackendCreated && !pane.BackendStart
	if create {
		pane.BackendStart = true
		pane.UpdatedAt = time.Now().UTC()
	}
	workspace.UpdatedAt = time.Now().UTC()
	if err := d.store.Save(d.state); err != nil {
		d.mu.Unlock()
		return preparePaneResponse{}, err
	}
	response := preparePaneResponse{Workspace: workspace.Clone(), Pane: pane.Clone(), Create: create}
	proposed := pane.Proposed()
	d.mu.Unlock()
	if proposed {
		d.schedulePaneAdmission(req.Endpoint)
	}
	return response, nil
}

// inheritedCWD resolves the directory a new pane should start in. It snapshots
// the source pane under the lock and then does every filesystem lookup
// unlocked, because holding the global mutex across a syscall is exactly the
// shape that produced a previous update storm.
//
// Only the authoritative daemon resolves. A replica caches the origin's panes,
// but their pids belong to the origin's process table -- reading /proc for them
// locally would either miss or, worse, name an unrelated local process.
func (d *Daemon) inheritedCWD(workspaceRef, sourcePaneID, requested string) string {
	if sourcePaneID == "" {
		return requested
	}
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(workspaceRef)
	if err != nil || workspace.RemoteHost != "" {
		d.mu.Unlock()
		return requested
	}
	source := workspace.Panes[sourcePaneID]
	if source == nil {
		d.mu.Unlock()
		return requested
	}
	snapshot := source.Clone()
	workspaceID := workspace.ID
	d.mu.Unlock()
	return inheritedPaneCWD(d.proc, workspaceID, snapshot, requested)
}

func attachmentIDForEndpointLocked(workspace *Workspace, endpoint string) string {
	if endpoint == "" {
		return ""
	}
	for _, attachment := range workspace.Attachments {
		if attachment.Endpoint == endpoint {
			return attachment.ID
		}
	}
	return ""
}

func allocatePaneLocked(workspace *Workspace, key, cwd string, admission PaneAdmission) (*Pane, bool, error) {
	if key != "" {
		for _, pane := range workspace.Panes {
			// Only a still-proposed pane may be deduplicated. Kitty window ids
			// restart at 1 after a Kitty restart, so an admitted pane holding
			// the same key must not swallow a genuinely new allocation.
			if pane.AllocationKey != key || !pane.Proposed() {
				continue
			}
			if pane.CWD == "" && cwd != "" {
				pane.CWD = cwd
				pane.UpdatedAt = time.Now().UTC()
				workspace.UpdatedAt = pane.UpdatedAt
			}
			return pane, false, nil
		}
	}
	position := 0
	for _, existing := range workspace.Panes {
		if existing.Position >= position {
			position = existing.Position + 1
		}
	}
	now := time.Now().UTC()
	pane, err := newPane(workspace.ID, position, PaneSpec{CWD: cwd}, PaneProposed, now)
	if err != nil {
		return nil, false, err
	}
	pane.AllocationKey = key
	admission.RequestedAt = now
	pane.Admission = admission
	workspace.Panes[pane.ID] = pane
	workspace.Revision++
	workspace.UpdatedAt = now
	return pane, true, nil
}

func (d *Daemon) allocatePane(req allocatePaneRequest) (allocatePaneResponse, error) {
	req.CWD = d.inheritedCWD(req.Workspace, req.InheritFromPane, req.CWD)
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		d.mu.Unlock()
		return allocatePaneResponse{}, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		d.mu.Unlock()
		return allocatePaneResponse{}, err
	}
	admission := PaneAdmission{
		Endpoint: req.Endpoint, WindowID: req.WindowID,
		AttachmentID: attachmentIDForEndpointLocked(workspace, req.Endpoint),
	}
	pane, _, err := allocatePaneLocked(workspace, req.Key, req.CWD, admission)
	if err != nil {
		d.mu.Unlock()
		return allocatePaneResponse{}, err
	}
	workspace.RecomputeAttention()
	if err := d.store.Save(d.state); err != nil {
		d.mu.Unlock()
		return allocatePaneResponse{}, err
	}
	response := allocatePaneResponse{Workspace: workspace.Clone(), Pane: pane.Clone()}
	d.mu.Unlock()
	d.schedulePaneAdmission(req.Endpoint)
	return response, nil
}

func (d *Daemon) registerAttachment(workspaceRef string, attachment Attachment) (*Attachment, error) {
	if attachment.ID == "" || attachment.Endpoint == "" {
		return nil, fmt.Errorf("attachment requires id and endpoint")
	}
	if attachment.Transport.Kind != "local" && attachment.Transport.Kind != "ssh" {
		return nil, fmt.Errorf("unsupported attachment transport %q", attachment.Transport.Kind)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(workspaceRef)
	if err != nil {
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	// Panes that have never started a backend re-arm their startup grace at
	// every registration: a dormant workspace's panes may be arbitrarily old,
	// and the reaper's grace clock is the pane's last mutation.
	for _, pane := range workspace.Panes {
		if !pane.BackendCreated && !pane.BackendDead {
			pane.UpdatedAt = now
		}
	}
	if existing := workspace.Attachments[attachment.ID]; existing != nil {
		existing.Endpoint = attachment.Endpoint
		existing.PID = attachment.PID
		existing.Transport = attachment.Transport
		existing.Node = attachment.Node
		existing.Revoked = false
		existing.RevocationClosed = false
		existing.Status = AttachmentPreparing
		existing.LastError = ""
		existing.AppliedTopologyGeneration = 0
		existing.AppliedTopologyDigest = ""
		existing.ObservedTopology = nil
		existing.ReconcileTargetGeneration = workspace.Topology.Generation
		existing.ReconcileStatus = "pending"
		existing.ClientHeartbeats = map[string]time.Time{}
		existing.UpdatedAt = now
		if existing.Views == nil {
			existing.Views = map[string]RuntimeView{}
		}
		if workspace.PrimaryAttachmentID == "" || workspace.PrimaryAttachmentID == existing.ID {
			existing.Role = AttachmentPrimary
			workspace.PrimaryAttachmentID = existing.ID
		} else {
			existing.Role = AttachmentMirror
		}
		workspace.UpdatedAt = now
		if err := d.store.Save(d.state); err != nil {
			return nil, err
		}
		return existing.Clone(), nil
	}
	attachment.Status = AttachmentPreparing
	attachment.ReconcileTargetGeneration = workspace.Topology.Generation
	attachment.ReconcileStatus = "pending"
	attachment.Views = map[string]RuntimeView{}
	attachment.ClientHeartbeats = map[string]time.Time{}
	attachment.CreatedAt = now
	attachment.UpdatedAt = now
	if workspace.PrimaryAttachmentID == "" {
		attachment.Role = AttachmentPrimary
		workspace.PrimaryAttachmentID = attachment.ID
	} else {
		attachment.Role = AttachmentMirror
	}
	workspace.Attachments[attachment.ID] = &attachment
	workspace.UpdatedAt = now
	if err := d.store.Save(d.state); err != nil {
		return nil, err
	}
	return attachment.Clone(), nil
}

func (d *Daemon) getAttachment(workspaceRef, attachmentID string) (*Attachment, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(workspaceRef)
	if err != nil {
		return nil, err
	}
	attachment := workspace.Attachments[attachmentID]
	if attachment == nil {
		return nil, fmt.Errorf("unknown attachment %q", attachmentID)
	}
	return attachment.Clone(), nil
}

func (d *Daemon) updateAttachment(req attachmentUpdateRequest) (*Workspace, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		return nil, err
	}
	attachment := workspace.Attachments[req.Attachment]
	if attachment == nil {
		return nil, fmt.Errorf("unknown attachment %q", req.Attachment)
	}
	if attachment.Status == AttachmentDetached || attachment.Revoked {
		return nil, fmt.Errorf("attachment %s is detached or revoked", attachment.ID)
	}
	if req.TopologyGeneration == 0 && req.ExpectedRevision != 0 && req.ExpectedRevision != workspace.Revision {
		return nil, fmt.Errorf("workspace revision changed: have %d, expected %d", workspace.Revision, req.ExpectedRevision)
	}
	candidate := attachment.Clone()
	if req.Status != "" {
		candidate.Status = req.Status
	}
	if req.Views != nil {
		candidate.Views = cloneViews(req.Views)
	}
	candidate.LastError = req.Error
	if candidate.Status == AttachmentReady {
		if workspace.Topology.Generation == 0 && req.TopologyGeneration == 0 {
			if err := validateViewsReady(candidate, activeTopologyPaneIDs(workspace)); err != nil {
				candidate.Status = AttachmentUnhealthy
				candidate.LastError = err.Error()
				return nil, err
			}
			candidate.AppliedRevision = workspace.Revision
			candidate.ReconcileFailures = 0
			candidate.ReconcileFailureGeneration = workspace.Topology.Generation
			if attachmentRuntimeEqual(attachment, candidate) {
				return workspace.Clone(), nil
			}
			now := time.Now().UTC()
			applyAttachmentRuntime(attachment, candidate)
			attachment.UpdatedAt = now
			workspace.UpdatedAt = now
			if err := d.store.Save(d.state); err != nil {
				return nil, err
			}
			return workspace.Clone(), nil
		}
		if req.TopologyGeneration != 0 {
			candidate.AppliedTopologyGeneration = req.TopologyGeneration
			candidate.AppliedTopologyDigest = req.TopologyDigest
			candidate.ObservedTopology = topologyIdentity(req.ObservedTopology)
		}
		if candidate.AppliedTopologyGeneration != workspace.Topology.Generation ||
			candidate.AppliedTopologyDigest != workspace.Topology.Digest {
			candidate.Status = AttachmentUnhealthy
			candidate.ReconcileStatus = "pending"
			candidate.ReconcileTargetGeneration = workspace.Topology.Generation
			candidate.LastError = fmt.Sprintf("attachment topology is stale: have generation %d, want %d",
				candidate.AppliedTopologyGeneration, workspace.Topology.Generation)
		} else if len(candidate.ObservedTopology) == 0 ||
			!topologyMatchesDesired(workspace, candidate.ObservedTopology) {
			candidate.Status = AttachmentUnhealthy
			candidate.ReconcileStatus = "pending"
			candidate.ReconcileTargetGeneration = workspace.Topology.Generation
			candidate.LastError = "attachment topology digest was not verified from a complete capture"
		}
		if candidate.Status == AttachmentReady {
			annotateRuntimeViews(candidate.ObservedTopology, candidate.Views)
			candidate.ReconcileStatus = "ready"
			candidate.ReconcileTargetGeneration = workspace.Topology.Generation
			candidate.ReconcileFailures = 0
			candidate.ReconcileFailureGeneration = workspace.Topology.Generation
		}
		if candidate.Status != AttachmentReady {
			err := fmt.Errorf("%s", candidate.LastError)
			if !attachmentRuntimeEqual(attachment, candidate) {
				now := time.Now().UTC()
				applyAttachmentRuntime(attachment, candidate)
				attachment.UpdatedAt = now
				workspace.UpdatedAt = now
				_ = d.store.Save(d.state)
			}
			return nil, err
		}
		if err := validateAttachmentReady(workspace, candidate); err != nil {
			candidate.Status = AttachmentUnhealthy
			candidate.ReconcileStatus = "error"
			candidate.LastError = err.Error()
			if !attachmentRuntimeEqual(attachment, candidate) {
				now := time.Now().UTC()
				applyAttachmentRuntime(attachment, candidate)
				attachment.UpdatedAt = now
				workspace.UpdatedAt = now
				_ = d.store.Save(d.state)
			}
			return nil, err
		}
		candidate.AppliedRevision = workspace.Revision
	}
	if attachmentRuntimeEqual(attachment, candidate) {
		return workspace.Clone(), nil
	}
	now := time.Now().UTC()
	applyAttachmentRuntime(attachment, candidate)
	attachment.UpdatedAt = now
	workspace.UpdatedAt = now
	if err := d.store.Save(d.state); err != nil {
		return nil, err
	}
	return workspace.Clone(), nil
}

func (d *Daemon) setAttachmentPaneReady(req attachmentPaneReadyRequest) (*Attachment, error) {
	if req.Workspace == "" || req.Attachment == "" || req.Pane == "" {
		return nil, fmt.Errorf("workspace, attachment, and pane are required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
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
	if attachment.Status == AttachmentDetached || attachment.Revoked {
		return nil, fmt.Errorf("attachment %s is detached or revoked", attachment.ID)
	}
	if attachment.ClientHeartbeats == nil {
		attachment.ClientHeartbeats = map[string]time.Time{}
	}
	now := time.Now().UTC()
	if req.Ready {
		attachment.ClientHeartbeats[req.Pane] = now
	} else {
		delete(attachment.ClientHeartbeats, req.Pane)
	}
	return attachment.Clone(), nil
}

func panesRequiringCredentialEnvironmentVersion(workspace *Workspace, required int) []string {
	var ids []string
	for _, pane := range workspace.Panes {
		liveLegacyBackend := pane.BackendCreated && !pane.BackendDead
		incompleteMigration := pane.CredentialMigrationState != ""
		if !pane.Retiring() && pane.CredentialEnvironmentVersion != required && (liveLegacyBackend || incompleteMigration) {
			ids = append(ids, pane.ID)
		}
	}
	sort.Strings(ids)
	return ids
}

func validateAttachmentReady(workspace *Workspace, attachment *Attachment) error {
	if err := validateViewsReady(attachment, desiredPaneIDs(workspace)); err != nil {
		return err
	}
	if workspace.Topology.Generation != 0 {
		if attachment.AppliedTopologyGeneration != workspace.Topology.Generation ||
			attachment.AppliedTopologyDigest != workspace.Topology.Digest {
			return fmt.Errorf("attachment %s has not verified topology generation %d", attachment.ID, workspace.Topology.Generation)
		}
	}
	return nil
}

// validateViewsComplete requires exactly one runtime view per expected pane.
// This is structural: a missing or unexpected window means the capture and the
// model disagree about what exists.
func validateViewsComplete(attachment *Attachment, paneIDs map[string]bool) error {
	for paneID := range paneIDs {
		view, ok := attachment.Views[paneID]
		if !ok || view.WindowID <= 0 {
			return fmt.Errorf("%w: attachment %s is missing pane %s", errViewsNotReady, attachment.ID, paneID)
		}
	}
	for paneID := range attachment.Views {
		if !paneIDs[paneID] {
			return fmt.Errorf("%w: attachment %s contains unexpected pane %s", errViewsNotReady, attachment.ID, paneID)
		}
	}
	return nil
}

// viewsAreReady reports whether every expected pane's client has attached. It
// is a readiness signal, not a validity one.
func viewsAreReady(attachment *Attachment, paneIDs map[string]bool) bool {
	for paneID := range paneIDs {
		if view, ok := attachment.Views[paneID]; !ok || !view.Ready {
			return false
		}
	}
	return true
}

func validateViewsReady(attachment *Attachment, paneIDs map[string]bool) error {
	if err := validateViewsComplete(attachment, paneIDs); err != nil {
		return err
	}
	for paneID := range paneIDs {
		if view, ok := attachment.Views[paneID]; !ok || !view.Ready {
			return fmt.Errorf("%w: attachment %s is missing ready pane %s", errViewsNotReady, attachment.ID, paneID)
		}
	}
	return nil
}

func cloneViews(views map[string]RuntimeView) map[string]RuntimeView {
	copy := make(map[string]RuntimeView, len(views))
	for id, view := range views {
		copy[id] = view
	}
	return copy
}

func runtimeViewsEqual(left, right map[string]RuntimeView) bool {
	if len(left) != len(right) {
		return false
	}
	for paneID, leftView := range left {
		rightView, ok := right[paneID]
		if !ok {
			return false
		}
		// LastSeen records when the same runtime view was observed. A fallback
		// capture refreshing it is not a workspace state change.
		leftView.LastSeen = time.Time{}
		rightView.LastSeen = time.Time{}
		if leftView != rightView {
			return false
		}
	}
	return true
}

func attachmentRuntimeEqual(left, right *Attachment) bool {
	return left.Status == right.Status &&
		left.AppliedRevision == right.AppliedRevision &&
		left.AppliedTopologyGeneration == right.AppliedTopologyGeneration &&
		left.AppliedTopologyDigest == right.AppliedTopologyDigest &&
		left.ReconcileTargetGeneration == right.ReconcileTargetGeneration &&
		left.ReconcileStatus == right.ReconcileStatus &&
		left.ReconcileFailures == right.ReconcileFailures &&
		left.ReconcileFailureGeneration == right.ReconcileFailureGeneration &&
		left.LastError == right.LastError &&
		nodesEqual(left.ObservedTopology, right.ObservedTopology) &&
		runtimeViewsEqual(left.Views, right.Views)
}

func applyAttachmentRuntime(destination, source *Attachment) {
	destination.Status = source.Status
	destination.AppliedRevision = source.AppliedRevision
	destination.AppliedTopologyGeneration = source.AppliedTopologyGeneration
	destination.AppliedTopologyDigest = source.AppliedTopologyDigest
	destination.ObservedTopology = cloneNodes(source.ObservedTopology)
	destination.ReconcileTargetGeneration = source.ReconcileTargetGeneration
	destination.ReconcileStatus = source.ReconcileStatus
	destination.ReconcileFailures = source.ReconcileFailures
	destination.ReconcileFailureGeneration = source.ReconcileFailureGeneration
	destination.LastError = source.LastError
	destination.Views = cloneViews(source.Views)
}

func (d *Daemon) updateManifest(req manifestUpdateRequest) (*Workspace, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		return nil, err
	}
	attachment := workspace.Attachments[req.Attachment]
	if attachment == nil {
		return nil, fmt.Errorf("unknown attachment %q", req.Attachment)
	}
	if attachment.Status == AttachmentDetached || attachment.Revoked {
		return nil, fmt.Errorf("attachment %s is detached or revoked", attachment.ID)
	}
	explicitIntent := req.Intent != ""
	intent := req.Intent
	if intent == "" {
		// Direct in-package callers predate intent on the wire. Infer the narrowest
		// authority; production callers always send it explicitly.
		switch {
		case req.VerifyTopologyGeneration != 0:
			intent = topologyUpdateVerify
		case len(workspace.Topology.Roots) == 0:
			intent = topologyUpdateGenesis
		default:
			intent = topologyUpdateUserCapture
			for paneID := range topologyPaneIDs(req.Manifest.Topology) {
				if pane := workspace.Panes[paneID]; pane != nil && pane.Proposed() {
					intent = topologyUpdateAdmission
					break
				}
			}
		}
	}
	switch intent {
	case topologyUpdateUserCapture, topologyUpdateAdmission, topologyUpdateVerify,
		topologyUpdateGenesis, topologyUpdateOperator:
	default:
		return nil, fmt.Errorf("unknown topology update intent %q", intent)
	}
	if req.VerifyTopologyGeneration != 0 && req.VerifyTopologyGeneration != workspace.Topology.Generation {
		return nil, fmt.Errorf("%w: have %d, reconciling %d",
			errTopologyGenerationChanged, workspace.Topology.Generation, req.VerifyTopologyGeneration)
	}
	if req.BaseTopologyGeneration == 0 && req.ExpectedRevision != 0 && req.ExpectedRevision != workspace.Revision {
		return nil, fmt.Errorf("%w: have %d, expected %d", errWorkspaceRevisionChanged, workspace.Revision, req.ExpectedRevision)
	}
	if err := validateManifest(workspace, req.Manifest); err != nil {
		attachment.Status = AttachmentUnhealthy
		attachment.LastError = err.Error()
		_ = d.store.Save(d.state)
		return nil, err
	}
	staleTopologyBase := req.BaseTopologyGeneration != 0 &&
		req.BaseTopologyGeneration != workspace.Topology.Generation
	previousTopology := workspace.Topology.Roots
	if staleTopologyBase {
		if intent == topologyUpdateAdmission &&
			attachment.AppliedTopologyGeneration == req.BaseTopologyGeneration &&
			len(attachment.ObservedTopology) != 0 {
			previousTopology = attachment.ObservedTopology
		} else {
			// Stale ordinary captures are stabilised against the current target.
			// They may still verify it or update presentation, but can never be
			// structurally rebased.
			staleTopologyBase = false
		}
	}
	// An attachment can already render the published layout while its recorded
	// baseline is stale. Prove that against the current target under the commit
	// lock before falling back to rebasing from the older verified layout.
	var stableTopology []Node
	if staleTopologyBase {
		current, currentErr := stabilizeTopologyIDs(workspace.ID, workspace.Topology.Roots, req.Manifest.Topology)
		if currentErr == nil && validateAdmissionProjection(workspace, workspace.Topology.Roots, current) == nil {
			stableTopology = current
			staleTopologyBase = false
		}
	}
	if stableTopology == nil {
		stableTopology, err = stabilizeTopologyIDs(workspace.ID, previousTopology, req.Manifest.Topology)
		if err != nil {
			return nil, err
		}
		if intent == topologyUpdateAdmission {
			if err := validateAdmissionProjection(workspace, previousTopology, stableTopology); err != nil {
				return nil, err
			}
		}
	}
	capturedPanes := topologyPaneIDs(stableTopology)
	if staleTopologyBase {
		for paneID := range topologyPaneIDs(attachment.ObservedTopology) {
			pane := workspace.Panes[paneID]
			if pane != nil && !pane.Retiring() && !capturedPanes[paneID] {
				err := fmt.Errorf("stale capture omitted previously observed pane %s", paneID)
				attachment.Status = AttachmentUnhealthy
				attachment.ReconcileStatus = TopologyReconcileError
				attachment.LastError = err.Error()
				attachment.UpdatedAt = time.Now().UTC()
				workspace.UpdatedAt = attachment.UpdatedAt
				_ = d.store.Save(d.state)
				return nil, err
			}
		}
	} else {
		expectedPanes := activeTopologyPaneIDs(workspace)
		if intent == topologyUpdateAdmission {
			for paneID := range capturedPanes {
				if pane := workspace.Panes[paneID]; pane != nil && pane.Proposed() {
					expectedPanes[paneID] = true
				}
			}
		}
		if !samePaneSet(capturedPanes, expectedPanes) {
			// Transient by nature: a pane was allocated or closed between the
			// capture and this commit. Recorded, but not terminal.
			err := fmt.Errorf("%w: captured topology pane set does not equal active workspace pane set",
				errTopologyPaneSetMismatch)
			attachment.Status = AttachmentPreparing
			attachment.ReconcileStatus = TopologyReconcilePending
			attachment.LastError = err.Error()
			attachment.UpdatedAt = time.Now().UTC()
			workspace.UpdatedAt = attachment.UpdatedAt
			_ = d.store.Save(d.state)
			return nil, err
		}
	}
	candidate := attachment.Clone()
	candidate.Views = cloneViews(req.Views)
	// Structural completeness is required; client readiness is not. A pane
	// whose zmx client is still attaching should hold the attachment in
	// "preparing", not flip it to unhealthy and abort the commit.
	if err := validateViewsComplete(candidate, capturedPanes); err != nil {
		candidate.Status = AttachmentUnhealthy
		candidate.ReconcileStatus = TopologyReconcileError
		candidate.LastError = err.Error()
		if !attachmentRuntimeEqual(attachment, candidate) {
			now := time.Now().UTC()
			applyAttachmentRuntime(attachment, candidate)
			attachment.UpdatedAt = now
			workspace.UpdatedAt = now
			_ = d.store.Save(d.state)
		}
		return nil, err
	}
	viewsReady := viewsAreReady(candidate, capturedPanes)
	annotateRuntimeViews(stableTopology, candidate.Views)
	if workspace.RemoteHost != "" {
		if !topologyMatchesDesired(workspace, stableTopology) {
			err := fmt.Errorf("%w: local attachment topology differs from origin generation %d",
				errAttachmentTopologyStale, workspace.Topology.Generation)
			candidate.Status = AttachmentUnhealthy
			candidate.ReconcileStatus = TopologyReconcilePending
			candidate.ReconcileTargetGeneration = workspace.Topology.Generation
			candidate.LastError = err.Error()
			if !attachmentRuntimeEqual(attachment, candidate) {
				now := time.Now().UTC()
				applyAttachmentRuntime(attachment, candidate)
				attachment.UpdatedAt = now
				workspace.UpdatedAt = now
				_ = d.store.Save(d.state)
			}
			return nil, err
		}
		candidate.LastError = ""
		candidate.ObservedTopology = topologyIdentity(stableTopology)
		candidate.ReconcileTargetGeneration = workspace.Topology.Generation
		if viewsReady {
			candidate.Status = AttachmentReady
			candidate.AppliedTopologyGeneration = workspace.Topology.Generation
			candidate.AppliedTopologyDigest = workspace.Topology.Digest
			candidate.ReconcileStatus = TopologyReconcileReady
			candidate.ReconcileFailures = 0
			candidate.ReconcileFailureGeneration = workspace.Topology.Generation
			candidate.AppliedRevision = workspace.Revision
		} else {
			candidate.Status = AttachmentPreparing
			candidate.ReconcileStatus = TopologyReconcilePending
		}
		if attachmentRuntimeEqual(attachment, candidate) {
			return workspace.Clone(), nil
		}
		now := time.Now().UTC()
		applyAttachmentRuntime(attachment, candidate)
		attachment.UpdatedAt = now
		workspace.UpdatedAt = now
		if err := d.store.Save(d.state); err != nil {
			return nil, err
		}
		return workspace.Clone(), nil
	}
	acceptCapturedCWD := attachment.Transport.Kind != "ssh"
	if !acceptCapturedCWD {
		stableTopology = cloneNodes(stableTopology)
		preserveOriginPaneCWD(workspace, stableTopology)
	}
	observedTopology := cloneNodes(stableTopology)
	if staleTopologyBase {
		stableTopology, err = rebaseCapturedTopology(workspace, attachment.ObservedTopology, stableTopology)
		if err != nil {
			return nil, fmt.Errorf("rebase topology generation %d onto %d: %w",
				req.BaseTopologyGeneration, workspace.Topology.Generation, err)
		}
	}
	structuralChanged := topologyStructuralDigest(stableTopology) != workspace.Topology.Digest
	installAuthority := topologyInstallVerify
	if structuralChanged {
		switch intent {
		case topologyUpdateGenesis:
			if len(workspace.Topology.Roots) != 0 {
				return nil, fmt.Errorf("%w: genesis capture over an existing desired topology", errStructuralPublicationRefused)
			}
			installAuthority = topologyInstallGenesis
		case topologyUpdateAdmission:
			installAuthority = topologyInstallAdmission
		case topologyUpdateOperator:
			if req.ConfirmedTopologyDigest != topologyStructuralDigest(stableTopology) ||
				req.BaseTopologyGeneration != workspace.Topology.Generation ||
				req.BaseTopologyDigest != workspace.Topology.Digest {
				return nil, fmt.Errorf("%w: operator adoption confirmation does not match the current base and candidate", errStructuralPublicationRefused)
			}
			installAuthority = topologyInstallOperator
		case topologyUpdateUserCapture:
			if attachment.Status != AttachmentReady ||
				attachment.ReconcileStatus != TopologyReconcileReady ||
				attachment.AppliedTopologyGeneration != workspace.Topology.Generation ||
				attachment.AppliedTopologyDigest != workspace.Topology.Digest {
				return nil, fmt.Errorf("%w: attachment %s is not ready at the current topology", errStructuralPublicationRefused, attachment.ID)
			}
			if req.BaseTopologyGeneration != 0 && req.BaseTopologyGeneration != workspace.Topology.Generation {
				return nil, fmt.Errorf("%w: have %d, captured %d", errTopologyGenerationChanged, workspace.Topology.Generation, req.BaseTopologyGeneration)
			}
			if req.BaseTopologyDigest != "" && req.BaseTopologyDigest != workspace.Topology.Digest {
				return nil, fmt.Errorf("%w: topology digest changed before structural capture commit", errStructuralPublicationRefused)
			}
			if explicitIntent && (req.BaseTopologyGeneration == 0 || req.BaseTopologyDigest == "" ||
				req.SourceStatus != AttachmentReady || req.SourceReconcileStatus != TopologyReconcileReady ||
				req.SourceAppliedGeneration != workspace.Topology.Generation ||
				req.SourceAppliedDigest != workspace.Topology.Digest) {
				return nil, fmt.Errorf("%w: capture did not carry a current ready source declaration", errStructuralPublicationRefused)
			}
			installAuthority = topologyInstallUserCapture
		case topologyUpdateVerify:
			return nil, fmt.Errorf("%w: reconciliation verification changed structure", errStructuralPublicationRefused)
		default:
			return nil, fmt.Errorf("%w: capture has no publication authority", errStructuralPublicationRefused)
		}
	}
	before := workspace.Clone()
	topologyChanged, err := installDesiredTopology(workspace, stableTopology, installAuthority)
	if err != nil {
		// installDesiredTopology validates before it mutates, but restore the
		// snapshot anyway so this path matches every other failure exit.
		d.state.Workspaces[workspace.ID] = before
		return nil, err
	}
	beforeLaunchOptions := workspaceLaunchOptions(workspace)
	if err := applyManifestLaunchOptions(workspace, req.Manifest.Session); err != nil {
		d.state.Workspaces[workspace.ID] = before
		return nil, err
	}
	launchOptionsChanged := beforeLaunchOptions != workspaceLaunchOptions(workspace)
	metadataChanged := applyCapturedPaneMetadata(workspace, observedTopology, acceptCapturedCWD)
	req.Manifest.Topology = cloneNodes(workspace.Topology.Roots)
	req.Manifest.Session, err = renderDesiredTopologySession(workspace, Transport{Kind: "local"}, "")
	if err != nil {
		d.state.Workspaces[workspace.ID] = before
		return nil, err
	}
	manifestChanged := topologyChanged || launchOptionsChanged || metadataChanged ||
		req.Manifest.KittyVersion != workspace.Manifest.KittyVersion ||
		!nodesEqual(req.Manifest.Topology, workspace.Manifest.Topology)
	nextRevision := workspace.Revision
	if topologyChanged {
		nextRevision++
	}
	sourceMatchesDesired := viewsReady &&
		topologyMatchesDesired(workspace, observedTopology) &&
		samePaneSet(capturedPanes, desiredPaneIDs(workspace))
	candidate.LastError = ""
	candidate.ObservedTopology = topologyIdentity(observedTopology)
	candidate.ReconcileTargetGeneration = workspace.Topology.Generation
	if sourceMatchesDesired {
		candidate.Status = AttachmentReady
		candidate.AppliedTopologyGeneration = workspace.Topology.Generation
		candidate.AppliedTopologyDigest = workspace.Topology.Digest
		candidate.ReconcileStatus = TopologyReconcileReady
		candidate.ReconcileFailures = 0
		candidate.ReconcileFailureGeneration = workspace.Topology.Generation
		candidate.AppliedRevision = nextRevision
	} else {
		candidate.Status = AttachmentPreparing
		candidate.ReconcileStatus = TopologyReconcilePending
	}
	attachmentChanged := !attachmentRuntimeEqual(attachment, candidate)
	if !manifestChanged && !attachmentChanged {
		return workspace.Clone(), nil
	}
	now := time.Now().UTC()
	if topologyChanged {
		workspace.Revision++
		for id, other := range workspace.Attachments {
			if id == attachment.ID || other.Status == AttachmentDetached || other.Revoked {
				continue
			}
			other.ReconcileTargetGeneration = workspace.Topology.Generation
			other.ReconcileStatus = "pending"
		}
	}
	if manifestChanged {
		req.Manifest.CapturedAt = now
		workspace.Manifest = req.Manifest
	}
	if attachmentChanged {
		applyAttachmentRuntime(attachment, candidate)
		attachment.UpdatedAt = now
	}
	workspace.UpdatedAt = now
	if err := d.store.Save(d.state); err != nil {
		d.state.Workspaces[workspace.ID] = before
		return nil, err
	}
	if topologyChanged || !sourceMatchesDesired {
		for id, other := range workspace.Attachments {
			if (id == attachment.ID && sourceMatchesDesired) || !isLocalUnixAttachment(other, d.state.Node.ID) ||
				other.Status == AttachmentDetached || other.Revoked {
				continue
			}
			d.scheduleTopologyReconcile(other.Endpoint)
		}
	}
	return workspace.Clone(), nil
}

func applyCapturedPaneMetadata(workspace *Workspace, nodes []Node, acceptCWD bool) bool {
	seen := map[string]bool{}
	changed := false
	var visit func([]Node)
	visit = func(children []Node) {
		for _, node := range children {
			if node.Kind == "pane" {
				if pane := workspace.Panes[node.PaneID]; pane != nil {
					paneChanged := false
					if title := stripStateMarker(node.Title); title != "" && pane.Title != title {
						pane.Title = title
						changed = true
						paneChanged = true
					}
					if acceptCWD && node.CWD != "" && pane.CWD != node.CWD {
						pane.CWD = node.CWD
						changed = true
						paneChanged = true
					}
					if paneChanged {
						pane.UpdatedAt = time.Now().UTC()
					}
					seen[pane.ID] = true
				}
			}
			visit(node.Children)
		}
	}
	visit(nodes)
	if acceptCWD {
		// Presentation only: cwd and title are not part of the structural
		// digest, so refreshing them in Roots keeps cold restores accurate
		// without being able to move the convergence target.
		var copyCWD func([]Node)
		copyCWD = func(children []Node) {
			for index := range children {
				node := &children[index]
				if node.Kind == "pane" {
					if pane := workspace.Panes[node.PaneID]; pane != nil {
						node.CWD = pane.CWD
						node.Title = pane.Title
					}
				}
				copyCWD(node.Children)
			}
		}
		copyCWD(workspace.Topology.Roots)
	}
	return changed
}

func preserveOriginPaneCWD(workspace *Workspace, nodes []Node) {
	for i := range nodes {
		node := &nodes[i]
		if node.Kind == "pane" {
			if pane := workspace.Panes[node.PaneID]; pane != nil {
				node.CWD = pane.CWD
			}
		}
		preserveOriginPaneCWD(workspace, node.Children)
	}
}

func cloneNodes(nodes []Node) []Node {
	if nodes == nil {
		return nil
	}
	cloned := make([]Node, len(nodes))
	for index, node := range nodes {
		cloned[index] = node
		cloned[index].EnabledLayouts = append([]string(nil), node.EnabledLayouts...)
		cloned[index].LayoutState = append(json.RawMessage(nil), node.LayoutState...)
		cloned[index].Children = cloneNodes(node.Children)
	}
	return cloned
}

func nodesEqual(a, b []Node) bool {
	aJSON, _ := json.Marshal(a)
	bJSON, _ := json.Marshal(b)
	return string(aJSON) == string(bJSON)
}

func validateManifest(workspace *Workspace, manifest Manifest) error {
	if strings.TrimSpace(manifest.Session) == "" {
		return fmt.Errorf("manifest session is empty")
	}
	seen := map[string]bool{}
	var visit func([]Node) error
	visit = func(nodes []Node) error {
		for _, node := range nodes {
			if node.Kind == "pane" {
				if workspace.Panes[node.PaneID] == nil {
					return fmt.Errorf("manifest references unknown pane %s", node.PaneID)
				}
				if seen[node.PaneID] {
					return fmt.Errorf("manifest contains pane %s more than once", node.PaneID)
				}
				seen[node.PaneID] = true
			}
			if err := visit(node.Children); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(manifest.Topology); err != nil {
		return err
	}
	if len(seen) == 0 {
		return fmt.Errorf("manifest topology contains no panes")
	}
	return nil
}

func manifestPaneIDs(workspace *Workspace) map[string]bool {
	return desiredPaneIDs(workspace)
}

func topologyPaneIDs(topology []Node) map[string]bool {
	result := map[string]bool{}
	var visit func([]Node)
	visit = func(nodes []Node) {
		for _, node := range nodes {
			if node.Kind == "pane" && node.PaneID != "" {
				result[node.PaneID] = true
			}
			visit(node.Children)
		}
	}
	visit(topology)
	return result
}

// projectTopologyPanes removes every pane not named by keep and prunes the
// containers made empty as a result. It is the proof primitive for admission:
// a capture may add proposed panes only when projecting them away reproduces a
// topology the attachment had already verified.
func projectTopologyPanes(nodes []Node, keep map[string]bool) []Node {
	projected := cloneNodes(nodes)
	var visit func([]Node) []Node
	visit = func(children []Node) []Node {
		result := make([]Node, 0, len(children))
		for index := range children {
			node := children[index]
			if node.Kind == "pane" {
				if keep[node.PaneID] {
					result = append(result, node)
				}
				continue
			}
			node.Children = visit(node.Children)
			if len(node.Children) != 0 {
				result = append(result, node)
			}
		}
		return result
	}
	return canonicalTopology(visit(projected))
}

func (d *Daemon) commitMove(req moveCommitRequest) (moveCommitResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(req.Workspace)
	if err != nil {
		return moveCommitResponse{}, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		return moveCommitResponse{}, err
	}
	destination := workspace.Attachments[req.Destination]
	if destination == nil {
		return moveCommitResponse{}, fmt.Errorf("unknown destination attachment %q", req.Destination)
	}
	// A control connection can drop after the origin commits but before the
	// response reaches the destination. Recognize that replay before applying
	// optimistic revision checks so the destination is not torn down after a
	// successful handoff.
	if workspace.PrimaryAttachmentID == destination.ID && destination.Role == AttachmentPrimary {
		return moveCommitResponse{Workspace: workspace.Clone()}, nil
	}
	if workspace.Revision != req.ExpectedRevision {
		return moveCommitResponse{}, fmt.Errorf("workspace revision changed: have %d, expected %d", workspace.Revision, req.ExpectedRevision)
	}
	if destination.Status != AttachmentReady || destination.AppliedRevision != workspace.Revision {
		return moveCommitResponse{}, fmt.Errorf("destination attachment is not ready at revision %d", workspace.Revision)
	}
	if destination.Transport.Kind == "ssh" {
		for paneID := range manifestPaneIDs(workspace) {
			if !clientHeartbeatFresh(destination.ClientHeartbeats[paneID], time.Now().UTC()) {
				return moveCommitResponse{}, fmt.Errorf("destination attachment has no live SSH/zmx client for pane %s", paneID)
			}
		}
	}
	var previous *Attachment
	if old := workspace.Attachments[workspace.PrimaryAttachmentID]; old != nil {
		previous = old.Clone()
		old.Role = AttachmentMirror
		old.Revoked = true
		old.RevocationClosed = false
		workspace.PendingRevocations = appendUnique(workspace.PendingRevocations, old.ID)
		if old.Node.ID == d.state.Node.ID && strings.HasPrefix(old.Endpoint, "unix:") {
			d.scheduleCapture(old.Endpoint)
		}
	}
	destination.Role = AttachmentPrimary
	destination.Revoked = false
	destination.RevocationClosed = false
	workspace.PrimaryAttachmentID = destination.ID
	workspace.Revision++
	destination.AppliedRevision = workspace.Revision
	workspace.UpdatedAt = time.Now().UTC()
	if err := d.store.Save(d.state); err != nil {
		return moveCommitResponse{}, err
	}
	return moveCommitResponse{Workspace: workspace.Clone(), Previous: previous}, nil
}

func appendUnique(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}

func (d *Daemon) detachAttachment(workspaceRef, attachmentID string) (*Workspace, error) {
	d.mu.Lock()
	initial, err := d.resolveWorkspaceLocked(workspaceRef)
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	claimLock := d.credentialClaimLock(initial.ID)
	claimLock.Lock()
	defer claimLock.Unlock()
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(initial.ID)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	attachment := workspace.Attachments[attachmentID]
	if attachment == nil {
		d.mu.Unlock()
		return nil, fmt.Errorf("unknown attachment %q", attachmentID)
	}
	previous := workspace.Clone()
	previousGeneration := uint64(0)
	releaseOwner := workspace.CredentialClaim != nil && workspace.CredentialClaim.OwnerAttachmentID == attachmentID
	releasedLocalPIVB := releaseOwner && workspace.CredentialClaim.PIVB != nil && workspace.CredentialClaim.ProviderSource == "local"
	if releaseOwner {
		previousGeneration = workspace.CredentialClaim.Generation
		base := workspace.CredentialGeneration
		if previousGeneration > base {
			base = previousGeneration
		}
		if base == ^uint64(0) {
			d.mu.Unlock()
			return nil, fmt.Errorf("credential generation exhausted for workspace %s", workspace.ID)
		}
		workspace.CredentialGeneration = base + 1
		workspace.CredentialClaim = nil
		workspace.PIVBProvider = nil
	}
	attachment.Status = AttachmentDetached
	attachment.Views = map[string]RuntimeView{}
	attachment.ClientHeartbeats = map[string]time.Time{}
	attachment.UpdatedAt = time.Now().UTC()
	workspace.UpdatedAt = attachment.UpdatedAt
	if workspace.PrimaryAttachmentID == attachmentID && workspace.RemoteHost == "" {
		workspace.PrimaryAttachmentID = ""
		attachment.Role = AttachmentMirror
		workspace.Revision++
	}
	workspace.PendingRevocations = removeString(workspace.PendingRevocations, attachmentID)
	if err := d.store.Save(d.state); err != nil {
		d.state.Workspaces[workspace.ID] = previous
		d.mu.Unlock()
		return nil, err
	}
	result := workspace.Clone()
	workspaceID := workspace.ID
	d.mu.Unlock()
	if releaseOwner {
		d.revokeCredentialRoutes(workspaceID, previousGeneration)
	}
	if releasedLocalPIVB {
		d.invalidatePIVBReuse(workspaceID, 0)
	}
	return result, nil
}

func removeString(values []string, value string) []string {
	result := values[:0]
	for _, existing := range values {
		if existing != value {
			result = append(result, existing)
		}
	}
	return result
}

func (d *Daemon) applyEvent(_ context.Context, event Event) (*Workspace, error) {
	if event.WorkspaceID == "" || event.PaneID == "" || event.Kind == "" {
		return nil, fmt.Errorf("event requires workspace_id, pane_id, and kind")
	}
	now := time.Now().UTC()
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(event.WorkspaceID)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	pane, err := resolvePaneLocked(workspace, event.PaneID)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	before := pane.State
	pane.Evidence = Evidence{Source: event.Source, Event: event.Kind, Detail: event.Detail, TurnID: event.TurnID, Timestamp: now}
	switch event.Source {
	case "codex-hook":
		pane.Agent = "codex"
	case "claude-hook":
		pane.Agent = "claude"
	}
	if event.TurnID != "" {
		pane.LastTurnID = event.TurnID
	}
	pane.AttentionSeen = ""
	switch event.Kind {
	case "session_start":
		pane.State = StateIdle
	case "user_prompt", "post_tool":
		pane.State = StateWorking
	case "permission_request":
		pane.State = StateBlocked
	case "stop":
		pane.State = StateDone
	case "agent_error":
		pane.State = StateError
	case "session_end":
		pane.Agent, pane.State, pane.LastTurnID = "", StateUnknown, ""
	case "process_started":
		pane.Process = ProcessStatus{Running: true, PID: event.PID, Started: now}
		pane.BackendCreated, pane.BackendReady, pane.BackendStart = true, true, false
		pane.CredentialEnvironmentVersion = event.CredentialEnvironmentVersion
		if event.CredentialEnvironmentVersion == credentialEnvironmentVersionForConfig(d.config) {
			pane.CredentialMigrationState, pane.CredentialMigrationError = "", ""
		}
		pane.BackendDead, pane.BackendError = false, ""
	case "process_exit":
		pane.Process.Running, pane.Process.PID, pane.Process.ExitCode, pane.Process.Exited = false, 0, event.ExitCode, now
		pane.BackendReady, pane.BackendStart = false, false
		pane.BackendDead, pane.BackendError = true, event.Detail
		if pane.CredentialMigrationState != "" {
			pane.CredentialMigrationState = credentialMigrationFailed
			pane.CredentialMigrationError = "replacement pane backend exited before managed credentials became ready"
		}
		if pane.BackendError == "" {
			pane.BackendError = "backend process exited"
		}
		if event.ExitCode != nil && *event.ExitCode != 0 {
			pane.State = StateError
		} else if pane.State != StateDone {
			pane.State = StateUnknown
		}
	case "backend_error":
		pane.BackendReady, pane.BackendStart, pane.State = false, false, StateError
		pane.BackendDead, pane.BackendError = true, event.Detail
	default:
		d.mu.Unlock()
		return nil, fmt.Errorf("unsupported event kind %q", event.Kind)
	}
	pane.UpdatedAt, workspace.UpdatedAt = now, now
	workspace.RecomputeAttention()
	after := pane.State
	copy := workspace.Clone()
	if err := d.store.Save(d.state); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	d.mu.Unlock()
	if before != after {
		d.startWorker(func(ctx context.Context) { d.afterTransition(ctx, before, copy, event.PaneID) })
	}
	return copy, nil
}

func (d *Daemon) markSeen(workspaceRef, paneRef string) (*Workspace, error) {
	d.mu.Lock()
	workspace, err := d.resolveWorkspaceLocked(workspaceRef)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if err := requireWorkspaceMutable(workspace); err != nil {
		d.mu.Unlock()
		return nil, err
	}
	var panes []*Pane
	if paneRef != "" {
		pane, paneErr := resolvePaneLocked(workspace, paneRef)
		if paneErr != nil {
			d.mu.Unlock()
			return nil, paneErr
		}
		panes = []*Pane{pane}
	} else {
		for _, pane := range workspace.Panes {
			panes = append(panes, pane)
		}
	}
	changed := false
	var changedKittyPanes []string
	if paneRef != "" && workspace.RestoreFocusPaneID != paneRef {
		workspace.RestoreFocusPaneID = paneRef
		changed = true
	}
	for _, pane := range panes {
		switch pane.State {
		case StateDone:
			pane.State = StateIdle
			pane.AttentionSeen = ""
			pane.Evidence = Evidence{Source: "zka", Event: "seen", Timestamp: time.Now().UTC()}
			pane.UpdatedAt = pane.Evidence.Timestamp
			changed = true
			changedKittyPanes = append(changedKittyPanes, pane.ID)
		case StateBlocked, StateError:
			identity := attentionEventIdentity(pane)
			if pane.AttentionSeen != identity {
				pane.AttentionSeen = identity
				changed = true
			}
		}
	}
	workspace.RecomputeAttention()
	if !changed {
		copy := workspace.Clone()
		d.mu.Unlock()
		return copy, nil
	}
	workspace.UpdatedAt = time.Now().UTC()
	copy := workspace.Clone()
	err = d.store.Save(d.state)
	d.mu.Unlock()
	if err == nil && changed {
		d.startWorker(func(ctx context.Context) { d.closeDesktopNotifications(ctx, copy, paneRef) })
		if len(changedKittyPanes) != 0 {
			sort.Strings(changedKittyPanes)
			d.scheduleKittyState(copy, changedKittyPanes...)
		}
	}
	return copy, err
}

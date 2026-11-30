package zka

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"
)

func remoteSSHOptions(configured []string, allowAuthentication bool) []string {
	var args []string
	if !allowAuthentication {
		// SSH tries the control socket first. Force any fallback to fail
		// before it can request authentication, including through a proxy.
		args = append(args, "-o", "ControlMaster=no", "-o", "ProxyCommand=false")
	}
	return append(args, configured...)
}

type paneTransportRequest struct {
	Host string `json:"host"`
	// Preflight checks an explicit workspace attach without consuming its notice.
	Preflight bool `json:"preflight,omitempty"`
	// After invalidates a successful probe after a channel fails to open.
	After uint64 `json:"after,omitempty"`
}

type paneTransportStatus struct {
	State  string `json:"state"`
	Notice string `json:"notice,omitempty"`
	Probe  uint64 `json:"probe"`
}

type paneTransportProbe struct {
	mu          sync.Mutex
	checked     time.Time
	err         error
	noticeShown bool
	generation  uint64
}

func (m *RemoteManager) paneTransport(ctx context.Context, req paneTransportRequest) (paneTransportStatus, error) {
	if err := validateSSHHost(req.Host); err != nil {
		return paneTransportStatus{}, err
	}
	entry, _ := m.paneTransports.LoadOrStore(req.Host, &paneTransportProbe{})
	probe := entry.(*paneTransportProbe)
	probe.mu.Lock()
	defer probe.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return paneTransportStatus{}, err
	}
	expired := time.Since(probe.checked) >= time.Second
	failedLaunch := req.After != 0 && req.After == probe.generation && probe.err == nil
	if req.Preflight || failedLaunch || expired {
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		cfg := m.daemon.config.SSH
		args := append(remoteSSHOptions(cfg.Options, false), "-O", "check", "--", req.Host)
		err := exec.CommandContext(checkCtx, cfg.Command, args...).Run()
		cancel()
		if ctx.Err() != nil {
			return paneTransportStatus{}, ctx.Err()
		}
		probe.err = err
		probe.checked = time.Now()
		probe.generation++
	}
	m.mu.Lock()
	client := m.clients[req.Host]
	connected, authenticating := false, false
	var terminal error
	if client != nil {
		client.mu.Lock()
		connected = client.connected
		authenticating = client.allowAuthentication && !client.everConnected && client.terminal == nil && client.explicitCalls > 0
		terminal = client.terminal
		client.mu.Unlock()
		if probe.err == nil && errors.Is(terminal, errRemoteAuthenticationRequired) {
			select {
			case <-client.done:
				delete(m.clients, req.Host)
				client = nil
				terminal = nil
			default:
			}
		}
	}
	if probe.err == nil && client == nil {
		delete(m.terminalFailures, req.Host)
	}
	m.mu.Unlock()
	if terminal != nil && !errors.Is(terminal, errRemoteAuthenticationRequired) {
		status := paneTransportStatus{State: "control_unavailable", Probe: probe.generation}
		if req.Preflight || !probe.noticeShown {
			status.Notice = terminal.Error()
			if !req.Preflight {
				probe.noticeShown = true
			}
		}
		return status, nil
	}
	if authenticating {
		return paneTransportStatus{State: "authenticating", Probe: probe.generation}, nil
	}
	if probe.err == nil {
		if connected {
			probe.noticeShown = false
			return paneTransportStatus{State: "ready", Probe: probe.generation}, nil
		}
		if client == nil {
			_, _ = m.client(ctx, req.Host, false)
		}
		return paneTransportStatus{State: "disconnected", Probe: probe.generation}, nil
	}

	status := paneTransportStatus{State: "authentication_required", Probe: probe.generation}
	action := fmt.Sprintf("Reconnect with zka workspace list --origin %s. If SSH is already connected, check ControlMaster, ControlPath and proxy options.", req.Host)
	if connected {
		status.State = "multiplexing_unavailable"
		action = fmt.Sprintf("SSH master for %s cannot be reused. Check ControlMaster, ControlPath and proxy options, then run zka workspace list --origin %s.", req.Host, req.Host)
	}
	if req.Preflight || !probe.noticeShown {
		status.Notice = action
		if !req.Preflight {
			probe.noticeShown = true
		}
	}
	return status, nil
}

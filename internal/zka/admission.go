package zka

import (
	"context"
	"fmt"
	"time"
)

const (
	// How long a proposed pane may be absent from *successful* Kitty listings
	// before it is retired. Only successful listings count, so a Kitty remote
	// control outage can never destroy a pane.
	paneAdmissionGrace = 10 * time.Second
	// How long a proposed pane may wait when its endpoint has no live
	// attachment at all, i.e. Kitty went away entirely.
	paneAdmissionDeadline = 60 * time.Second
	paneAdmissionRetry    = 150 * time.Millisecond
)

// Pane admission replaces a race. Previously a freshly allocated pane was
// fabricated into a synthetic topology tab by a 2s backend ticker whenever its
// zmx session came up before the capture landed -- which is almost always,
// since `zka pane` starts zmx within milliseconds. The fabricated node had no
// enabled_layouts and no layout_state, so the desired topology instantly became
// something Kitty could never reproduce.
//
// Here a pane enters the topology only by committing a capture that already
// contains its tagged window. If the evidence never arrives, the pane is
// retired through the normal cleanup path rather than invented into existence.

func (d *Daemon) schedulePaneAdmission(endpoint string) {
	if endpoint == "" || !d.endpointHasProposedPanes(endpoint) {
		return
	}
	d.captureMu.Lock()
	if d.admitting[endpoint] {
		d.admitAgain[endpoint] = true
		d.captureMu.Unlock()
		return
	}
	d.admitting[endpoint] = true
	d.captureMu.Unlock()
	d.startWorker(func(ctx context.Context) {
		defer func() {
			d.captureMu.Lock()
			again := d.admitAgain[endpoint]
			delete(d.admitAgain, endpoint)
			delete(d.admitting, endpoint)
			d.captureMu.Unlock()
			if again && ctx.Err() == nil {
				d.schedulePaneAdmission(endpoint)
			}
		}()
		operation := d.endpointTopologyOperation(endpoint)
		operation.Lock()
		defer operation.Unlock()
		if err := d.admitPendingPanes(ctx, endpoint); err != nil && ctx.Err() == nil {
			// Admission is best effort and self-healing; the retry is what
			// makes it converge, not an error report.
			d.startWorker(func(retryCtx context.Context) {
				select {
				case <-retryCtx.Done():
				case <-time.After(paneAdmissionRetry):
					if d.endpointHasProposedPanes(endpoint) {
						d.schedulePaneAdmission(endpoint)
					}
				}
			})
		}
	})
}

func (d *Daemon) endpointHasProposedPanes(endpoint string) bool {
	if endpoint == "" {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, workspace := range d.state.Workspaces {
		if workspace.DeletionPending {
			continue
		}
		for _, pane := range workspace.Panes {
			if pane.Proposed() && pane.Admission.Endpoint == endpoint {
				return true
			}
		}
	}
	return false
}

// admitPendingPanes runs one admission pass. It returns immediately when the
// endpoint owns no proposed pane, which is what keeps an idle daemon from
// issuing any Kitty command at all.
func (d *Daemon) admitPendingPanes(ctx context.Context, endpoint string) error {
	workspace, attachment := d.endpointAttachment(endpoint)
	if workspace == nil || attachment == nil {
		return nil
	}
	if !d.endpointHasProposedPanes(endpoint) {
		return nil
	}
	listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	tree, err := d.kitty.List(listCtx, endpoint)
	cancel()
	if err != nil {
		return fmt.Errorf("%w: list windows for admission: %v", errKittyCommand, err)
	}
	tagged := map[string]bool{}
	for _, osWindow := range tree {
		for _, tab := range osWindow.Tabs {
			for _, window := range tab.Windows {
				if paneID := window.UserVars["zka_pane"]; paneID != "" {
					tagged[paneID] = true
				}
			}
		}
	}
	admissible := d.recordAdmissionObservation(workspace.ID, endpoint, tagged)
	if !admissible {
		return errPaneAdmissionPending
	}
	captureCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	manifest, views, err := CaptureManifest(captureCtx, d.kitty, endpoint, workspace)
	cancel()
	if err != nil {
		return fmt.Errorf("capture for pane admission: %w", err)
	}
	request := manifestUpdateRequest{
		Workspace: workspace.ID, Attachment: attachment.ID,
		ExpectedRevision: workspace.Revision,
		Manifest:         manifest, Views: views,
	}
	populateManifestSource(&request, workspace, attachment, topologyUpdateAdmission)
	request.BaseTopologyGeneration = attachment.AppliedTopologyGeneration
	request.BaseTopologyDigest = attachment.AppliedTopologyDigest
	if request.BaseTopologyGeneration == 0 {
		request.BaseTopologyGeneration = workspace.Topology.Generation
		request.BaseTopologyDigest = workspace.Topology.Digest
	}
	if workspace.RemoteHost != "" {
		remoteCtx, remoteCancel := context.WithTimeout(ctx, 10*time.Second)
		_, err = d.remotes.Call(remoteCtx, workspace.RemoteHost, "update_manifest", request)
		remoteCancel()
	} else {
		_, err = d.updateManifest(request)
	}
	if err != nil {
		return fmt.Errorf("commit pane admission: %w", err)
	}
	return nil
}

func validateAdmissionProjection(workspace *Workspace, baseline, captured []Node) error {
	baselinePanes := topologyPaneIDs(baseline)
	projected := projectTopologyPanes(captured, baselinePanes)
	projected, err := stabilizeTopologyIDs(workspace.ID, baseline, projected)
	if err != nil {
		return fmt.Errorf("stabilize pane-admission baseline: %w", err)
	}
	if !topologyStructureEqual(projected, baseline) ||
		!samePaneSet(topologyPaneIDs(projected), baselinePanes) {
		return fmt.Errorf("%w: pane admission existing-pane projection differs from its verified baseline", errStructuralPublicationRefused)
	}
	for paneID := range topologyPaneIDs(captured) {
		if baselinePanes[paneID] {
			continue
		}
		pane := workspace.Panes[paneID]
		if pane == nil || !pane.Proposed() {
			return fmt.Errorf("%w: pane admission capture added non-proposed pane %s", errStructuralPublicationRefused, paneID)
		}
	}
	return nil
}

// recordAdmissionObservation folds one successful Kitty listing into each
// proposed pane's evidence and reports whether at least one is now tagged and
// therefore worth capturing for.
func (d *Daemon) recordAdmissionObservation(workspaceID, endpoint string, tagged map[string]bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace := d.state.Workspaces[workspaceID]
	if workspace == nil {
		return false
	}
	now := time.Now().UTC()
	admissible, changed := false, false
	for _, pane := range workspace.Panes {
		if !pane.Proposed() || pane.Admission.Endpoint != endpoint {
			continue
		}
		if tagged[pane.ID] {
			admissible = true
			if !pane.Admission.MissingSince.IsZero() {
				pane.Admission.MissingSince = time.Time{}
				changed = true
			}
			continue
		}
		if pane.Admission.MissingSince.IsZero() {
			pane.Admission.MissingSince = now
			changed = true
		}
	}
	if changed {
		_ = d.store.Save(d.state)
	}
	return admissible
}

// retirableProposedPane reports whether a proposed pane has run out of chances
// to prove it exists. A pane whose Kitty window is present is never retired,
// however old it is: retiring a live window's pane would leave Kitty showing a
// window tagged for an unknown pane, which wedges capture permanently.
func retirableProposedPane(pane *Pane, hasLiveAttachment bool, now time.Time) bool {
	if !pane.Proposed() {
		return false
	}
	startedAt := pane.PhaseAt
	if startedAt.IsZero() {
		startedAt = pane.UpdatedAt
	}
	if !pane.Admission.MissingSince.IsZero() {
		return now.Sub(pane.Admission.MissingSince) >= paneAdmissionGrace
	}
	if pane.Admission.Endpoint == "" || !hasLiveAttachment {
		return !startedAt.IsZero() && now.Sub(startedAt) >= paneAdmissionDeadline
	}
	return false
}

func (d *Daemon) endpointHasLiveAttachmentLocked(endpoint string) bool {
	if endpoint == "" {
		return false
	}
	for _, workspace := range d.state.Workspaces {
		for _, attachment := range workspace.Attachments {
			if attachment.Endpoint == endpoint && attachment.Status != AttachmentDetached && !attachment.Revoked {
				return true
			}
		}
	}
	return false
}

// admitPane is the RPC `zka pane` calls once it has tagged its window and its
// client is ready. It is advisory: the background worker reaches the same
// state, so a killed CLI still converges.
func (d *Daemon) admitPane(ctx context.Context, req admitPaneRequest) (*Workspace, error) {
	workspace, err := d.getWorkspace(req.Workspace)
	if err != nil {
		return nil, err
	}
	endpoint := req.Endpoint
	if endpoint == "" {
		if pane := workspace.Panes[req.Pane]; pane != nil {
			endpoint = pane.Admission.Endpoint
		}
	}
	if endpoint == "" {
		return workspace, nil
	}
	operation := d.endpointTopologyOperation(endpoint)
	operation.Lock()
	defer operation.Unlock()
	if err := d.bindProposedPaneAdmission(workspace.ID, req.Pane, endpoint); err != nil {
		return nil, err
	}
	if err := d.admitPendingPanes(ctx, endpoint); err != nil {
		// The explicit pane callback is advisory. Once it has supplied the
		// provider-local endpoint, the background worker owns retries even if
		// this synchronous capture or its remote commit loses a race.
		d.schedulePaneAdmission(endpoint)
		return d.getWorkspace(req.Workspace)
	}
	return d.getWorkspace(req.Workspace)
}

// bindProposedPaneAdmission completes the local half of a remote allocation.
// The origin deliberately strips a provider's Unix Kitty endpoint from the
// allocate_pane request; after that response is cached, admit_pane is the first
// authenticated local callback that can safely associate the tagged window
// with its attachment.
func (d *Daemon) bindProposedPaneAdmission(workspaceRef, paneID, endpoint string) error {
	if endpoint == "" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	workspace, err := d.resolveWorkspaceLocked(workspaceRef)
	if err != nil {
		return err
	}
	pane := workspace.Panes[paneID]
	if pane == nil {
		return fmt.Errorf("unknown pane %q", paneID)
	}
	if !pane.Proposed() {
		return nil
	}
	attachmentID := attachmentIDForEndpointLocked(workspace, endpoint)
	if attachmentID == "" {
		return fmt.Errorf("pane admission endpoint %q is not an attachment of workspace %s", endpoint, shortID(workspace.ID))
	}
	attachment := workspace.Attachments[attachmentID]
	if !isLocalUnixAttachment(attachment, d.state.Node.ID) {
		return fmt.Errorf("pane admission endpoint %q is not a local Kitty attachment", endpoint)
	}
	if pane.Admission.AttachmentID != "" && pane.Admission.AttachmentID != attachmentID {
		return fmt.Errorf("pane %s belongs to attachment %s, not %s", shortID(pane.ID), shortID(pane.Admission.AttachmentID), shortID(attachmentID))
	}
	if pane.Admission.Endpoint == endpoint && pane.Admission.AttachmentID == attachmentID {
		return nil
	}
	before := workspace.Clone()
	now := time.Now().UTC()
	pane.Admission.Endpoint = endpoint
	pane.Admission.AttachmentID = attachmentID
	if pane.Admission.RequestedAt.IsZero() {
		pane.Admission.RequestedAt = now
	}
	pane.Admission.MissingSince = time.Time{}
	pane.UpdatedAt = now
	workspace.UpdatedAt = now
	if err := d.store.Save(d.state); err != nil {
		d.state.Workspaces[workspace.ID] = before
		return err
	}
	return nil
}

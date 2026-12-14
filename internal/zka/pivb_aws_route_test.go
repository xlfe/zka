package zka

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const awsRouteBindingJSON = `{"trust_anchor_arn":"anchor","profile_arn":"profile","role_arn":"role","duration_s":1200}`

func awsRouteFixture(t *testing.T, remote bool) (*Daemon, *Workspace, *CredentialClaim) {
	t.Helper()
	d, err := newTestDaemon(t, testRoot(t), quietRunner())
	if err != nil {
		t.Fatal(err)
	}
	workspace := createTestWorkspace(t, d, 1)
	claim := &CredentialClaim{
		ProviderSource: "local", Bundle: "work", OwnerNodeID: d.state.Node.ID,
		OwnerAttachmentID: strings.Repeat("1", 24), Generation: 7, State: "ready",
		Capabilities: map[string]CredentialCapabilityStatus{
			credentialCapabilityPIVB: {State: "ready", Available: true},
		},
		PIVB: &CredentialPIVBManifest{
			ProtocolVersion: 3, AWSProtocolVersion: 1,
			ProviderResource: fakePIVBProviderResource, IssuerURI: "https://issuer.example",
			Card:    testPIVBCard(t),
			Aliases: map[string]CredentialPIVBAlias{"ro": {Target: "reader@example.com"}},
			AWSAliases: map[string]CredentialAWSBinding{
				"aws-ro": {TrustAnchorARN: "anchor", ProfileARN: "profile", RoleARN: "role", DurationS: 1200},
			},
		},
	}
	if remote {
		claim.ProviderSource = "remote"
		claim.OwnerNodeID = strings.Repeat("2", 32)
	}
	d.mu.Lock()
	d.state.Workspaces[workspace.ID].CredentialClaim = claim
	d.mu.Unlock()
	return d, workspace, claim
}

func awsRouteRequest(t *testing.T, d *Daemon, workspaceID, path, body, trailing string, afterWrite ...func(net.Conn)) *http.Response {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	if err := client.SetDeadline(time.Now().Add(27 * time.Second)); err != nil {
		t.Fatal(err)
	}
	listener := &credentialRouteListener{
		workspace: workspaceID, capability: credentialCapabilityPIVB, active: map[net.Conn]uint64{},
	}
	go d.serveCredentialRoute(context.Background(), listener, server)
	wire := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: pivb-forward\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s%s",
		path, len(body), body, trailing)
	go func() {
		if _, err := io.WriteString(client, wire); err == nil && len(afterWrite) != 0 {
			afterWrite[0](client)
		}
	}()
	res, err := http.ReadResponse(bufio.NewReader(client), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestPIVBAuthorizeCompleteSetAtRemoteOrigin(t *testing.T) {
	d, workspace, _ := awsRouteFixture(t, true)
	// There is deliberately no provider transport. Preflight uses the origin claim.
	gcp := `{"cloud":"gcp","alias":"ro","target":"reader@example.com","audience":"//iam.googleapis.com/` + fakePIVBProviderResource + `"}`
	aws := `{"cloud":"aws","alias":"aws-ro",` + awsRouteBindingJSON[1:]
	for _, tc := range []struct {
		name, delegations, trailing string
		allow                       bool
	}{
		{name: "dual cloud", delegations: gcp + "," + aws, allow: true},
		{name: "GCP only", delegations: gcp, allow: true},
		{name: "AWS only", delegations: aws, allow: true},
		{name: "empty"},
		{name: "wrong target", delegations: strings.Replace(gcp, "reader@", "admin@", 1) + "," + aws},
		{name: "wrong AWS duration", delegations: gcp + "," + strings.Replace(aws, "1200", "3600", 1)},
		{name: "wrong alias cloud", delegations: strings.Replace(aws, "aws-ro", "ro", 1)},
		{name: "duplicate cloud", delegations: gcp + "," + strings.Replace(gcp, `"ro"`, `"other"`, 1)},
		{name: "duplicate alias", delegations: gcp + "," + gcp},
		{name: "foreign field", delegations: gcp[:len(gcp)-1] + `,"duration_s":0}`},
		{name: "foreign null field", delegations: gcp[:len(gcp)-1] + `,"duration_s":null}`},
		{name: "oversized", delegations: strings.Repeat(" ", pivbForwardBodyMax+1)},
		{name: "pipelined", delegations: aws, trailing: "POST /v1/aws/authorize HTTP/1.1\r\nHost: pivb-forward\r\n\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"version":1,"delegations":[` + tc.delegations + "]}"
			res := awsRouteRequest(t, d, workspace.ID, "/v1/aws/authorize", body, tc.trailing)
			if tc.allow {
				var out struct {
					Version    int
					Authorized bool
				}
				if err := json.NewDecoder(res.Body).Decode(&out); err != nil || res.StatusCode != http.StatusOK || out.Version != 1 || !out.Authorized {
					t.Fatalf("authorisation = HTTP %d %+v, %v", res.StatusCode, out, err)
				}
			} else if res.StatusCode < 400 {
				t.Fatalf("invalid request got HTTP %d", res.StatusCode)
			}
		})
	}
}

func TestPIVBAWSSignUsesClaimIdentityAndPreservesSignedRequest(t *testing.T) {
	for _, mode := range []string{"local", "remote slow touch", "remote release", "remote takeover", "remote binding mismatch", "remote extra bytes", "local extra bytes"} {
		t.Run(mode, func(t *testing.T) {
			testPIVBAWSSignRoute(t, mode)
		})
	}
}

func testPIVBAWSSignRoute(t *testing.T, mode string) {
	t.Helper()
	remote, release := strings.HasPrefix(mode, "remote"), mode == "remote release"
	extra := strings.HasSuffix(mode, "extra bytes")
	signing, cancelled := make(chan struct{}), make(chan struct{})
	mismatch := mode == "remote binding mismatch"
	slow := mode == "remote slow touch"
	takeover := mode == "remote takeover"
	d, workspace, claim := awsRouteFixture(t, remote)
	provider := d
	if remote {
		var err error
		provider, err = newTestDaemon(t, testRoot(t), quietRunner())
		if err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		claim.OwnerNodeID = provider.state.Node.ID
		d.mu.Unlock()
		var bundle CredentialBundleConfig
		bundle.PIVB.Enable = true
		bundle.PIVB.Aliases = []string{"ro", "aws-ro"}
		provider.config.Credentials.Bundles = map[string]CredentialBundleConfig{"work": bundle}
		mirror := workspace.Clone()
		mirrorClaim := *claim
		mirrorClaim.PIVB = clonePIVBManifest(claim.PIVB)
		if mismatch {
			binding := mirrorClaim.PIVB.AWSAliases["aws-ro"]
			binding.DurationS = 3600
			mirrorClaim.PIVB.AWSAliases["aws-ro"] = binding
		}
		mirror.CredentialClaim = &mirrorClaim
		if _, err := provider.cacheRemoteWorkspace("devbox", mirror); err != nil {
			t.Fatal(err)
		}
		broker, err := listenUnix(filepath.Join(d.paths.RuntimeDir, "aws-broker.sock"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = broker.Close() })
		if err := d.setIncomingCredentialTransport(credentialTransportSessionRequest{
			Provider: provider.state.Node, State: "ready", Endpoint: broker.Addr().String(),
		}); err != nil {
			t.Fatal(err)
		}
		go func() {
			conn, err := broker.Accept()
			if err == nil {
				defer conn.Close()
				provider.handleCredentialStream(context.Background(), "devbox", conn)
			}
		}()
	}
	var providerCalls atomic.Int32
	signed := json.RawMessage(fmt.Sprintf(`{"serial":%d,"date":"20261214T010203Z","certificate":"Y2VydA==","signature":"c2ln"}`, claim.PIVB.Card.Serial))
	provider.config.Credentials.PIVB.ForwardSocket = serveFakePIVB(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		providerCalls.Add(1)
		var request struct {
			ExpectedCard   CredentialPIVBCard `json:"expected_card"`
			ForwardContext pivbForwardContext `json:"forward_context"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode provider request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fc := request.ForwardContext
		if r.URL.Path != "/v1/aws/create-session/sign" || request.ExpectedCard.KeyID != claim.PIVB.Card.KeyID ||
			!bytes.Equal(request.ExpectedCard.SPKIDER, claim.PIVB.Card.SPKIDER) ||
			fc.ClaimGeneration != claim.Generation || fc.WorkspaceID != workspace.ID || fc.ProviderNodeID != claim.OwnerNodeID ||
			fc.OperationID == "" || fc.WindowSeconds != 0 || fc.WindowDeadline != 0 {
			t.Errorf("provider received unexpected authority: %+v", request)
		}
		if extra {
			close(signing)
			<-r.Context().Done()
			close(cancelled)
			return
		}
		if slow {
			timer := time.NewTimer(20 * time.Second)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
		}
		if release {
			if _, err := d.releaseWorkspaceCredentials(workspace.ID); err != nil {
				t.Errorf("release from origin while sign is in flight: %v", err)
			}
		}
		if takeover {
			// Publish the new claim before revoking streams to exercise the reply check.
			d.mu.Lock()
			replacement := *claim
			replacement.Generation++
			d.state.Workspaces[workspace.ID].CredentialClaim = &replacement
			d.mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version": 1, "signed": signed, "expected_card": request.ExpectedCard, "forward_context": fc,
		})
	}))
	body := `{"version":1,"alias":"aws-ro","binding":` + awsRouteBindingJSON +
		`,"request_source":{"kind":"agent-session","label":"codex:agentic/aws-ro","session_id":"` + strings.Repeat("a", 32) +
		`"},"expected_card":{"serial":9},"forward_context":{"claim_generation":99}}`
	invalid := awsRouteRequest(t, d, workspace.ID, "/v1/aws/create-session/sign", strings.Replace(body, "1200", "3600", 1), "")
	if invalid.StatusCode < 400 || providerCalls.Load() != 0 {
		t.Fatalf("unclaimed signing request got HTTP %d with %d provider calls", invalid.StatusCode, providerCalls.Load())
	}
	oversized := awsRouteRequest(t, d, workspace.ID, "/v1/aws/create-session/sign", body+strings.Repeat(" ", (16<<10)+1-len(body)), "")
	if oversized.StatusCode != http.StatusBadRequest || providerCalls.Load() != 0 {
		t.Fatalf("oversized signing request got HTTP %d with %d provider calls", oversized.StatusCode, providerCalls.Load())
	}
	if extra {
		res := awsRouteRequest(t, d, workspace.ID, "/v1/aws/create-session/sign", body, "", func(client net.Conn) {
			select {
			case <-signing:
				_, _ = io.WriteString(client, "POST /v1/aws/create-session/sign HTTP/1.1\r\nHost: pivb-forward\r\n\r\n")
			case <-time.After(3 * time.Second):
				t.Error("signing did not reach the provider")
			}
		})
		if res.StatusCode < 400 || providerCalls.Load() != 1 {
			t.Fatalf("extra bytes during signing returned HTTP %d with %d provider calls", res.StatusCode, providerCalls.Load())
		}
		select {
		case <-cancelled:
		case <-time.After(3 * time.Second):
			t.Fatal("provider signing was not cancelled")
		}
		return
	}
	started := time.Now()
	res := awsRouteRequest(t, d, workspace.ID, "/v1/aws/create-session/sign", body, "")
	if slow && time.Since(started) >= 60*time.Second {
		t.Fatal("remote signing exceeded the PIVB freshness window")
	}
	if mismatch {
		if res.StatusCode < 400 || providerCalls.Load() != 0 {
			t.Fatalf("provider claim mismatch returned HTTP %d with %d signer calls", res.StatusCode, providerCalls.Load())
		}
		return
	}
	if release || takeover {
		if res.StatusCode < 400 || providerCalls.Load() != 1 {
			t.Fatalf("%s during signing returned HTTP %d with %d provider calls", mode, res.StatusCode, providerCalls.Load())
		}
		return
	}
	var out struct {
		Signed         json.RawMessage
		ExpectedCard   CredentialPIVBCard `json:"expected_card"`
		ForwardContext pivbForwardContext `json:"forward_context"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("sign reply HTTP %d, %v", res.StatusCode, err)
	}
	if !bytes.Equal(out.Signed, signed) || out.ExpectedCard.KeyID != claim.PIVB.Card.KeyID ||
		out.ForwardContext.ClaimGeneration != claim.Generation || res.Header.Get("Cache-Control") != "no-store" || providerCalls.Load() != 1 {
		t.Fatalf("unexpected sign reply %+v, %d provider calls", out, providerCalls.Load())
	}
}

package zka

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	pivbAuthorizePath = "/v1/aws/authorize"
	pivbAWSSignPath   = "/v1/aws/create-session/sign"
	pivbMintPath      = "/v1/mint"
)

type pivbAWSDelegation struct {
	Cloud          string          `json:"cloud"`
	Alias          string          `json:"alias"`
	Target         json.RawMessage `json:"target,omitempty"`
	Audience       json.RawMessage `json:"audience,omitempty"`
	TrustAnchorARN json.RawMessage `json:"trust_anchor_arn,omitempty"`
	ProfileARN     json.RawMessage `json:"profile_arn,omitempty"`
	RoleARN        json.RawMessage `json:"role_arn,omitempty"`
	DurationS      json.RawMessage `json:"duration_s,omitempty"`
}

type pivbAWSAuthorizationRequest struct {
	Version     int                 `json:"version"`
	Delegations []pivbAWSDelegation `json:"delegations"`
}

type pivbAWSSignRequest struct {
	Version        int                  `json:"version"`
	Alias          string               `json:"alias"`
	Binding        CredentialAWSBinding `json:"binding"`
	RequestSource  *pivbForwardSource   `json:"request_source"`
	ExpectedCard   json.RawMessage      `json:"expected_card,omitempty"`
	ForwardContext json.RawMessage      `json:"forward_context,omitempty"`
}

type pivbAWSSignResponse struct {
	Version        int                `json:"version"`
	Signed         json.RawMessage    `json:"signed"`
	ExpectedCard   CredentialPIVBCard `json:"expected_card"`
	ForwardContext pivbForwardContext `json:"forward_context"`
}

func validatePIVBAuthorization(body []byte, manifest *CredentialPIVBManifest) error {
	var req pivbAWSAuthorizationRequest
	if decodeStrictJSON(body, &req) != nil || req.Version != pivbAWSProtocolVersion || len(req.Delegations) == 0 {
		return errors.New("invalid or unsupported PIVB authorisation request")
	}
	aliases, clouds := map[string]bool{}, map[string]bool{}
	for _, delegation := range req.Delegations {
		if aliases[delegation.Alias] || clouds[delegation.Cloud] {
			return errors.New("duplicate PIVB alias or cloud")
		}
		aliases[delegation.Alias], clouds[delegation.Cloud] = true, true
		switch delegation.Cloud {
		case "gcp":
			binding, ok := manifest.Aliases[delegation.Alias]
			if ok && matchesPIVBField(delegation.Target, binding.Target) &&
				matchesPIVBField(delegation.Audience, "//iam.googleapis.com/"+manifest.ProviderResource) &&
				delegation.TrustAnchorARN == nil && delegation.ProfileARN == nil && delegation.RoleARN == nil && delegation.DurationS == nil {
				continue
			}
		case "aws":
			binding, ok := manifest.AWSAliases[delegation.Alias]
			if ok && manifest.AWSProtocolVersion == pivbAWSProtocolVersion && delegation.Target == nil && delegation.Audience == nil &&
				matchesPIVBField(delegation.TrustAnchorARN, binding.TrustAnchorARN) &&
				matchesPIVBField(delegation.ProfileARN, binding.ProfileARN) &&
				matchesPIVBField(delegation.RoleARN, binding.RoleARN) &&
				matchesPIVBField(delegation.DurationS, binding.DurationS) {
				continue
			}
		}
		return errors.New("PIVB delegation does not match the workspace claim")
	}
	return nil
}

func matchesPIVBField[T comparable](raw json.RawMessage, expected T) bool {
	var value *T
	return json.Unmarshal(raw, &value) == nil && value != nil && *value == expected
}

func readPIVBRouteRequest(stream net.Conn) (string, []byte, error) {
	reader := bufio.NewReader(io.LimitReader(stream, pivbForwardBodyMax+(8<<10)))
	request, err := http.ReadRequest(reader)
	if err != nil {
		return "", nil, errors.New("invalid PIVB route request")
	}
	path := request.URL.Path
	if request.Method != http.MethodPost || request.RequestURI != path ||
		(path != pivbMintPath && path != pivbAuthorizePath && path != pivbAWSSignPath) {
		return "", nil, errors.New("unsupported PIVB route endpoint")
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, pivbForwardBodyMax+1))
	if err != nil || len(body) > pivbForwardBodyMax {
		return "", nil, errors.New("PIVB route request exceeds the fixed size limit or is incomplete")
	}
	if reader.Buffered() != 0 {
		return "", nil, errors.New("PIVB route accepts one request per connection")
	}
	return path, body, nil
}

func decodePIVBAWSSign(body []byte, manifest *CredentialPIVBManifest) (pivbAWSSignRequest, error) {
	var req pivbAWSSignRequest
	if decodeStrictJSON(body, &req) != nil || req.RequestSource == nil {
		return req, errors.New("invalid AWS signing request")
	}
	if req.Version != pivbAWSProtocolVersion {
		return req, errors.New("unsupported AWS signing protocol")
	}
	if binding, ok := manifest.AWSAliases[req.Alias]; !ok || binding != req.Binding || manifest.AWSProtocolVersion != pivbAWSProtocolVersion {
		return req, errors.New("AWS signing binding does not match the workspace claim")
	}
	req.ExpectedCard, req.ForwardContext = nil, nil
	return req, nil
}

func newPIVBRouteRequest(path string, body []byte) *http.Request {
	req, _ := http.NewRequest(http.MethodPost, "http://pivb-forward"+path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

func writePIVBRouteJSON(conn net.Conn, body []byte) error {
	header := make(http.Header)
	header.Set("Content-Type", "application/json")
	header.Set("Cache-Control", "no-store")
	response := http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1, Header: header,
		Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Close: true}
	return response.Write(conn)
}

func bindPIVBAWSResponse(body []byte, card CredentialPIVBCard, trusted *pivbForwardContext) ([]byte, error) {
	var response pivbAWSSignResponse
	var signed struct {
		Serial      uint32 `json:"serial"`
		Date        string `json:"date"`
		Certificate []byte `json:"certificate"`
		Signature   []byte `json:"signature"`
	}
	if decodeStrictJSON(body, &response) != nil || response.Version != pivbAWSProtocolVersion ||
		decodeStrictJSON(response.Signed, &signed) != nil || signed.Serial != card.Serial ||
		signed.Date == "" || len(signed.Certificate) == 0 || len(signed.Signature) == 0 {
		return nil, errors.New("invalid AWS signing response")
	}
	if trusted.OperationID == "" {
		trusted.OperationID = response.ForwardContext.OperationID
	}
	if validateRemoteWorkspaceID(trusted.OperationID) != nil {
		return nil, errors.New("invalid AWS signing operation ID")
	}
	response.ExpectedCard, response.ForwardContext = card, *trusted
	return json.Marshal(response)
}

func (d *Daemon) forwardAWSSign(ctx context.Context, stream net.Conn, body []byte, manifest *CredentialPIVBManifest, trusted pivbForwardContext, current func() bool) error {
	req, err := decodePIVBAWSSign(body, manifest)
	if err != nil {
		return writePIVBProxyError(stream, http.StatusForbidden, "PIVB_CONFIG", err.Error())
	}
	trusted.OperationID, err = randomID()
	if err != nil {
		return err
	}
	req.ExpectedCard, _ = json.Marshal(manifest.Card)
	req.ForwardContext, _ = json.Marshal(trusted)
	encoded, err := json.Marshal(req)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchPIVBRouteClient(stream, cancel)
	client := newPIVBHTTPClient(credentialPIVBForwardSocket(d.config), 25*time.Second)
	defer client.CloseIdleConnections()
	finish := d.beginCredentialOperation(trusted.WorkspaceID, credentialCapabilityPIVB, "mint")
	defer finish()
	if !current() || ctx.Err() != nil {
		return writePIVBProxyError(stream, http.StatusServiceUnavailable, "PIVB_UNAVAILABLE", "workspace claim changed")
	}
	resp, err := client.Do(newPIVBRouteRequest(pivbAWSSignPath, encoded).WithContext(ctx))
	if err != nil {
		return writePIVBProxyError(stream, http.StatusBadGateway, "PIVB_UNAVAILABLE", "AWS signing provider is unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return writeSafeAWSSignError(stream, resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, pivbForwardResponseMax+1))
	if err != nil || len(raw) > pivbForwardResponseMax {
		return writePIVBProxyError(stream, http.StatusBadGateway, "PIVB_UNAVAILABLE", "invalid AWS signing response")
	}
	bound, err := bindPIVBAWSResponse(raw, manifest.Card, &trusted)
	if err != nil {
		return writePIVBProxyError(stream, http.StatusBadGateway, "PIVB_UNAVAILABLE", err.Error())
	}
	if !current() || ctx.Err() != nil {
		return writePIVBProxyError(stream, http.StatusServiceUnavailable, "PIVB_UNAVAILABLE", "workspace claim changed")
	}
	if err := writePIVBRouteJSON(stream, bound); err != nil {
		return err
	}
	d.logAWSSignSuccess("local", req, trusted)
	return nil
}

func watchPIVBRouteClient(client net.Conn, cancel context.CancelFunc) {
	go func() {
		var extra [1]byte
		_, _ = client.Read(extra[:])
		cancel()
	}()
}

func writeSafeAWSSignError(stream net.Conn, resp *http.Response) error {
	var failure struct {
		Code string `json:"code"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, pivbForwardResponseMax)).Decode(&failure)
	switch failure.Code {
	case "PIVB_LOCKED", "PIVB_TOUCH_TIMEOUT", "PIVB_CONFIG", "PIVB_PIN", "PIVB_SIGN", "PIVB_UNAVAILABLE", "PIVB_ROUTE_REQUIRED", "PIVB_CARD_FREE":
	default:
		failure.Code = "PIVB_UNAVAILABLE"
	}
	status := resp.StatusCode
	if status < 400 || status > 599 {
		status = http.StatusBadGateway
	}
	return writePIVBProxyError(stream, status, failure.Code, "workspace provider refused AWS signing")
}

func (d *Daemon) currentPIVBClaim(host, workspace, bundle string, generation uint64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	ws := d.state.Workspaces[workspace]
	if host != "" {
		if remote := d.state.Remotes[host]; remote != nil {
			ws = remote.Workspaces[workspace]
		} else {
			return false
		}
	}
	if ws == nil || ws.CredentialClaim == nil || (host == "" && ws.RemoteHost != "") {
		return false
	}
	claim := ws.CredentialClaim
	capability := claim.Capabilities[credentialCapabilityPIVB]
	return claim.Bundle == bundle && claim.Generation == generation && claim.State == "ready" &&
		claim.PIVB != nil && capability.State == "ready" && capability.Available &&
		(host == "" || claim.OwnerNodeID == d.state.Node.ID)
}

func authorizePIVBRoute(stream net.Conn, body []byte, manifest *CredentialPIVBManifest, current func() bool) error {
	if err := validatePIVBAuthorization(body, manifest); err != nil {
		return writePIVBProxyError(stream, http.StatusForbidden, "PIVB_CONFIG", err.Error())
	}
	if !current() {
		return writePIVBProxyError(stream, http.StatusServiceUnavailable, "PIVB_UNAVAILABLE", "workspace claim changed")
	}
	return writePIVBRouteJSON(stream, []byte(`{"version":1,"authorized":true}`))
}

func (d *Daemon) proxyRemoteAWSSign(ctx context.Context, stream, client net.Conn, card CredentialPIVBCard, trusted pivbForwardContext, req pivbAWSSignRequest, current func() bool) {
	resp, err := http.ReadResponse(bufio.NewReader(io.LimitReader(stream, pivbForwardResponseMax+(8<<10))), nil)
	if err != nil {
		_ = writePIVBProxyError(client, http.StatusBadGateway, "PIVB_UNAVAILABLE", "remote AWS signing provider is unavailable")
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = writeSafeAWSSignError(client, resp)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, pivbForwardResponseMax+1))
	if err != nil || len(raw) > pivbForwardResponseMax {
		_ = writePIVBProxyError(client, http.StatusBadGateway, "PIVB_UNAVAILABLE", "invalid remote AWS signing response")
		return
	}
	bound, err := bindPIVBAWSResponse(raw, card, &trusted)
	if err != nil {
		_ = writePIVBProxyError(client, http.StatusBadGateway, "PIVB_UNAVAILABLE", err.Error())
		return
	}
	if !current() || ctx.Err() != nil {
		_ = writePIVBProxyError(client, http.StatusServiceUnavailable, "PIVB_UNAVAILABLE", "workspace claim changed")
		return
	}
	if writePIVBRouteJSON(client, bound) == nil {
		d.logAWSSignSuccess("remote", req, trusted)
	}
}

func (d *Daemon) logAWSSignSuccess(route string, req pivbAWSSignRequest, trusted pivbForwardContext) {
	d.logger.Printf("PIVB route AWS sign succeeded attachment_mode=route-required protocol=%d route=%s workspace=%s bundle=%s generation=%d provider_node=%s provider_attachment=%s operation=%s alias=%s role_arn=%q",
		managedPIVBAttachmentProtocol(d.config), route, trusted.WorkspaceID, trusted.Bundle, trusted.ClaimGeneration,
		trusted.ProviderNodeID, trusted.ProviderAttachID, trusted.OperationID, req.Alias, req.Binding.RoleARN)
}

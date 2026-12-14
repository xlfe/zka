package zka

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestPIVBAWSDiscoveryAndCardFreeOrigin(t *testing.T) {
	ctx := context.Background()
	card := testPIVBCard(t)
	binding := CredentialAWSBinding{
		TrustAnchorARN: "arn:aws:rolesanywhere:ap-southeast-2:123456789012:trust-anchor/11111111-2222-3333-4444-555555555555",
		ProfileARN:     "arn:aws:rolesanywhere:ap-southeast-2:123456789012:profile/11111111-2222-3333-4444-666666666666",
		RoleARN:        "arn:aws:iam::123456789012:role/PivbReadOnly", DurationS: 3600,
	}
	policy := pivbAWSPolicy{
		Version:      pivbAWSProtocolVersion,
		Aliases:      map[string]CredentialAWSBinding{"aws-ro": binding},
		EnrolledKeys: []pivbEnrolledKey{{Serial: card.Serial, KeyID: card.KeyID}},
	}
	awsPolicy := func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(policy)
	}
	provider := http.NewServeMux()
	provider.HandleFunc("GET /v1/describe", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(pivbForwardDescription{
			Version: pivbForwardProtocolVersion, ProviderResource: "projects/1/locations/global/workloadIdentityPools/pool/providers/provider",
			IssuerURI: "https://issuer.example", Card: card,
		})
	})
	provider.HandleFunc("GET /v1/aws/policy", awsPolicy)
	var cfg Config
	cfg.Credentials.PIVB.ForwardSocket = serveFakePIVB(t, provider)
	manifest, err := buildPIVBManifest(ctx, cfg, []string{"aws-ro"})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.AWSProtocolVersion != 1 || manifest.AWSAliases["aws-ro"] != binding || len(manifest.Aliases) != 0 {
		t.Fatalf("unexpected AWS manifest: %#v", manifest)
	}
	bundle := pivbCredentialBundle()
	bundle.PIVB.Aliases = []string{"aws-ro"}
	clone := clonePIVBManifest(manifest)
	if !samePIVBPolicy(bundle, clone) {
		t.Fatal("cloned AWS claim does not match bundle")
	}
	clone.AWSProtocolVersion = 2
	if samePIVBPolicy(bundle, clone) {
		t.Fatal("accepted AWS version skew")
	}

	origin := http.NewServeMux()
	origin.HandleFunc("GET /v1/aws/policy", awsPolicy)
	cfg.Credentials.PIVB.ForwardSocket = serveFakePIVB(t, origin)
	if err := validatePIVBClaimAgainstLocalPolicy(ctx, cfg, manifest); err != nil {
		t.Fatal(err)
	}
	binding.DurationS--
	manifest.AWSAliases["aws-ro"] = binding
	if err := validatePIVBClaimAgainstLocalPolicy(ctx, cfg, manifest); err == nil || !strings.Contains(err.Error(), "binding") {
		t.Fatalf("expected AWS binding mismatch, got %v", err)
	}
}

func TestPIVBDiscoveryWithOldProvider(t *testing.T) {
	card := testPIVBCard(t)
	provider := http.NewServeMux()
	provider.HandleFunc("GET /v1/describe", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(pivbForwardDescription{
			Version: pivbForwardProtocolVersion, ProviderResource: "projects/1/locations/global/workloadIdentityPools/pool/providers/provider",
			IssuerURI: "https://issuer.example", Card: card,
			Aliases: map[string]CredentialPIVBAlias{"ro": {Target: "ro@example.com"}},
		})
	})
	var cfg Config
	cfg.Credentials.PIVB.ForwardSocket = serveFakePIVB(t, provider)
	if _, err := buildPIVBManifest(context.Background(), cfg, []string{"ro"}); err != nil {
		t.Fatal(err)
	}
	if _, err := buildPIVBManifest(context.Background(), cfg, []string{"aws-ro"}); err == nil || !strings.Contains(err.Error(), "upgrade PIVB") {
		t.Fatalf("expected AWS upgrade error, got %v", err)
	}
}

func TestPIVBDiscoveryRequiresWIFOnCardProvider(t *testing.T) {
	provider := http.NewServeMux()
	provider.HandleFunc("GET /v1/describe", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(pivbForwardDescription{Version: pivbForwardProtocolVersion})
	})
	var cfg Config
	cfg.Credentials.PIVB.ForwardSocket = serveFakePIVB(t, provider)
	_, err := buildPIVBManifest(context.Background(), cfg, []string{"aws-ro"})
	if err == nil || !strings.Contains(err.Error(), "requires [wif] on the card provider") {
		t.Fatalf("expected clear WIF configuration error, got %v", err)
	}
}

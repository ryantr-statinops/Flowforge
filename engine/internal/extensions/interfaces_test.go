package extensions

import "testing"

func TestTokenAuthProviderFailsClosedWithoutToken(t *testing.T) {
	provider := TokenAuthProvider{}
	if _, ok := provider.Authenticate(""); ok {
		t.Fatal("expected empty token to fail closed")
	}
	if _, ok := provider.Authenticate("anything"); ok {
		t.Fatal("expected arbitrary token to fail when no token is configured")
	}
}

func TestTokenAuthProviderAllowsExplicitLocalMode(t *testing.T) {
	provider := TokenAuthProvider{AllowUnauthenticated: true}
	principal, ok := provider.Authenticate("")
	if !ok || principal != "oss-local" {
		t.Fatalf("expected oss-local principal, got %q ok=%v", principal, ok)
	}
}

func TestTokenAuthProviderValidatesExpectedToken(t *testing.T) {
	provider := TokenAuthProvider{ExpectedToken: "secret-token"}
	if principal, ok := provider.Authenticate("secret-token"); !ok || principal != "token-user" {
		t.Fatalf("expected token-user principal, got %q ok=%v", principal, ok)
	}
	if _, ok := provider.Authenticate("wrong-token"); ok {
		t.Fatal("expected wrong token to be rejected")
	}
	if _, ok := provider.Authenticate(""); ok {
		t.Fatal("expected empty token to be rejected")
	}
}

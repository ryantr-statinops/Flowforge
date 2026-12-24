package config

import "testing"

func TestLoadFromEnvAuthenticationDefaultsFailClosed(t *testing.T) {
	t.Setenv("FLOWFORGE_AUTH_TOKEN", "")
	t.Setenv("FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL", "")
	cfg := LoadFromEnv()
	if cfg.AuthToken != "" || cfg.AllowUnauthenticatedLocal {
		t.Fatalf("expected fail-closed auth defaults, got token=%q allowLocal=%v", cfg.AuthToken, cfg.AllowUnauthenticatedLocal)
	}
}

func TestLoadFromEnvParsesAuthenticationOverrides(t *testing.T) {
	t.Setenv("FLOWFORGE_AUTH_TOKEN", "secret-token")
	t.Setenv("FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL", "true")
	cfg := LoadFromEnv()
	if cfg.AuthToken != "secret-token" || !cfg.AllowUnauthenticatedLocal {
		t.Fatalf("expected token and local override from env, got token=%q allowLocal=%v", cfg.AuthToken, cfg.AllowUnauthenticatedLocal)
	}

	t.Setenv("FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL", "0")
	cfg = LoadFromEnv()
	if cfg.AllowUnauthenticatedLocal {
		t.Fatal("expected FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL=0 to disable local override")
	}
}

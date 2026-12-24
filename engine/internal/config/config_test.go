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

func TestLoadFromEnvParsesHTTPTimeouts(t *testing.T) {
	t.Setenv("FLOWFORGE_HTTP_READ_TIMEOUT_MS", "1200")
	t.Setenv("FLOWFORGE_HTTP_WRITE_TIMEOUT_MS", "2300")
	t.Setenv("FLOWFORGE_HTTP_IDLE_TIMEOUT_MS", "3400")
	cfg := LoadFromEnv()
	if cfg.HTTPReadTimeout.Milliseconds() != 1200 ||
		cfg.HTTPWriteTimeout.Milliseconds() != 2300 ||
		cfg.HTTPIdleTimeout.Milliseconds() != 3400 {
		t.Fatalf("unexpected HTTP timeouts: read=%v write=%v idle=%v",
			cfg.HTTPReadTimeout, cfg.HTTPWriteTimeout, cfg.HTTPIdleTimeout)
	}
}

func TestLoadFromEnvParsesAddressesStorageAndDurations(t *testing.T) {
	t.Setenv("FLOWFORGE_HTTP_ADDR", "127.0.0.1:18080")
	t.Setenv("FLOWFORGE_GRPC_ADDR", "127.0.0.1:19090")
	t.Setenv("FLOWFORGE_DB_DRIVER", "postgres")
	t.Setenv("FLOWFORGE_DB_DSN", "postgres://example/db")
	t.Setenv("FLOWFORGE_ARTIFACT_DIR", "/tmp/ff-artifacts")
	t.Setenv("FLOWFORGE_LEASE_TTL_MS", "2500")
	t.Setenv("FLOWFORGE_HEARTBEAT_MS", "700")
	cfg := LoadFromEnv()
	if cfg.HTTPAddr != "127.0.0.1:18080" || cfg.GRPCAddr != "127.0.0.1:19090" {
		t.Fatalf("unexpected listen addresses: http=%q grpc=%q", cfg.HTTPAddr, cfg.GRPCAddr)
	}
	if cfg.DBDriver != "postgres" || cfg.DBDSN != "postgres://example/db" || cfg.ArtifactDir != "/tmp/ff-artifacts" {
		t.Fatalf("unexpected storage config: driver=%q dsn=%q dir=%q", cfg.DBDriver, cfg.DBDSN, cfg.ArtifactDir)
	}
	if cfg.LeaseTTL.Milliseconds() != 2500 || cfg.HeartbeatInterval.Milliseconds() != 700 {
		t.Fatalf("unexpected durations: lease=%v heartbeat=%v", cfg.LeaseTTL, cfg.HeartbeatInterval)
	}
}

package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime configuration for the Flowforge Coordinator.
type Config struct {
	HTTPAddr                  string
	GRPCAddr                  string
	AuthToken                 string
	DBDriver                  string
	DBDSN                     string
	ArtifactDir               string
	LeaseTTL                  time.Duration
	HeartbeatInterval         time.Duration
	HTTPReadTimeout           time.Duration
	HTTPWriteTimeout          time.Duration
	HTTPIdleTimeout           time.Duration
	AllowUnauthenticatedLocal bool
}

// LoadFromEnv constructs Config from environment variables with zero-bloat defaults.
func LoadFromEnv() Config {
	return Config{
		HTTPAddr:                  envOr("FLOWFORGE_HTTP_ADDR", ":8080"),
		GRPCAddr:                  envOr("FLOWFORGE_GRPC_ADDR", ":9090"),
		AuthToken:                 os.Getenv("FLOWFORGE_AUTH_TOKEN"),
		AllowUnauthenticatedLocal: envBoolOr("FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL", false),
		DBDriver:                  envOr("FLOWFORGE_DB_DRIVER", "sqlite"),
		DBDSN:                     envOr("FLOWFORGE_DB_DSN", "flowforge.db"),
		ArtifactDir:               envOr("FLOWFORGE_ARTIFACT_DIR", ".flowforge/artifacts"),
		LeaseTTL:                  time.Duration(envIntOr("FLOWFORGE_LEASE_TTL_MS", 15000)) * time.Millisecond,
		HeartbeatInterval:         time.Duration(envIntOr("FLOWFORGE_HEARTBEAT_MS", 5000)) * time.Millisecond,
		HTTPReadTimeout:           time.Duration(envIntOr("FLOWFORGE_HTTP_READ_TIMEOUT_MS", 30000)) * time.Millisecond,
		HTTPWriteTimeout:          time.Duration(envIntOr("FLOWFORGE_HTTP_WRITE_TIMEOUT_MS", 30000)) * time.Millisecond,
		HTTPIdleTimeout:           time.Duration(envIntOr("FLOWFORGE_HTTP_IDLE_TIMEOUT_MS", 60000)) * time.Millisecond,
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBoolOr(key string, fallback bool) bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch raw {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

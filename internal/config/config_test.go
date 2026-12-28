package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DBAddress != DefaultDBAddress {
		t.Errorf("DBAddress = %q, want %q", cfg.DBAddress, DefaultDBAddress)
	}
	if cfg.SchedulerAddress != DefaultSchedulerAddress {
		t.Errorf("SchedulerAddress = %q, want %q", cfg.SchedulerAddress, DefaultSchedulerAddress)
	}
	if cfg.ArtifactsAddress != DefaultArtifactsAddress {
		t.Errorf("ArtifactsAddress = %q, want %q", cfg.ArtifactsAddress, DefaultArtifactsAddress)
	}
	if cfg.APIAddress != DefaultAPIAddress {
		t.Errorf("APIAddress = %q, want %q", cfg.APIAddress, DefaultAPIAddress)
	}
	if cfg.APIHTTPAddress != DefaultAPIHTTPAddress {
		t.Errorf("APIHTTPAddress = %q, want %q", cfg.APIHTTPAddress, DefaultAPIHTTPAddress)
	}
	if cfg.ListenAddress != "" {
		t.Errorf("ListenAddress = %q, want empty", cfg.ListenAddress)
	}
	if cfg.ArtifactsRoot != "artifacts" {
		t.Errorf("ArtifactsRoot = %q, want %q", cfg.ArtifactsRoot, "artifacts")
	}
	if cfg.AgentName != defaultAgentName() {
		t.Errorf("AgentName = %q, want the default %q", cfg.AgentName, defaultAgentName())
	}
	if cfg.AgentGroup != "default" {
		t.Errorf("AgentGroup = %q, want %q", cfg.AgentGroup, "default")
	}
	if cfg.WorkerJobID != "" {
		t.Errorf("WorkerJobID = %q, want empty", cfg.WorkerJobID)
	}
	if cfg.DB.Backend != "sqlite" {
		t.Errorf("DB.Backend = %q, want sqlite", cfg.DB.Backend)
	}
	if cfg.DB.SQLitePath != "cdrom.db" {
		t.Errorf("DB.SQLitePath = %q, want cdrom.db", cfg.DB.SQLitePath)
	}
	// Username/password auth is enabled by default for local development.
	if !cfg.Auth.UserPassEnabled {
		t.Errorf("Auth.UserPassEnabled = false, want true (default)")
	}
}

func TestUserPassEnabledConfig(t *testing.T) {
	// Disabled via the config file.
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("auth:\n  userpass_enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.Auth.UserPassEnabled {
		t.Errorf("UserPassEnabled = true, want false (from file)")
	}

	// Overridden by the environment.
	t.Setenv("CDROM_AUTH_USERPASS_ENABLED", "true")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if !cfg.Auth.UserPassEnabled {
		t.Errorf("UserPassEnabled = false, want true (env must override file)")
	}
}

func TestAPIKeyConfig(t *testing.T) {
	// API-key auth is enabled by default for local development.
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Auth.APIKey.Enabled {
		t.Errorf("Auth.APIKey.Enabled = false, want true (default)")
	}

	// Set via the config file.
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
auth:
  api_key:
    enabled: false
    max_failures: 5
    lockout_duration: 15m
    pepper: s3cret-pepper
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.Auth.APIKey.Enabled {
		t.Errorf("APIKey.Enabled = true, want false (from file)")
	}
	if cfg.Auth.APIKey.MaxFailures != 5 {
		t.Errorf("APIKey.MaxFailures = %d, want 5 (from file)", cfg.Auth.APIKey.MaxFailures)
	}
	if cfg.Auth.APIKey.LockoutDuration != 15*time.Minute {
		t.Errorf("APIKey.LockoutDuration = %v, want 15m (from file)", cfg.Auth.APIKey.LockoutDuration)
	}
	if cfg.Auth.APIKey.Pepper != "s3cret-pepper" {
		t.Errorf("APIKey.Pepper = %q, want s3cret-pepper (from file)", cfg.Auth.APIKey.Pepper)
	}

	// Overridden by the environment.
	t.Setenv("CDROM_AUTH_APIKEY_ENABLED", "true")
	t.Setenv("CDROM_AUTH_APIKEY_MAX_FAILURES", "3")
	t.Setenv("CDROM_AUTH_APIKEY_LOCKOUT_DURATION", "1h")
	t.Setenv("CDROM_AUTH_APIKEY_PEPPER", "env-pepper")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if !cfg.Auth.APIKey.Enabled {
		t.Errorf("APIKey.Enabled = false, want true (env must override file)")
	}
	if cfg.Auth.APIKey.MaxFailures != 3 {
		t.Errorf("APIKey.MaxFailures = %d, want 3 (env must override file)", cfg.Auth.APIKey.MaxFailures)
	}
	if cfg.Auth.APIKey.LockoutDuration != time.Hour {
		t.Errorf("APIKey.LockoutDuration = %v, want 1h (env must override file)", cfg.Auth.APIKey.LockoutDuration)
	}
	if cfg.Auth.APIKey.Pepper != "env-pepper" {
		t.Errorf("APIKey.Pepper = %q, want env-pepper (env must override file)", cfg.Auth.APIKey.Pepper)
	}
}

func TestLoadWithFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
listen_address: 127.0.0.1:9999
db_address: 127.0.0.1:7201
artifacts_root: /var/cdrom/artifacts
agent_name: agent-9
agent_group: batch
worker_job_id: "42"
db:
  backend: postgres
  postgres_dsn: "host=db user=u dbname=d"
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.ListenAddress != "127.0.0.1:9999" {
		t.Errorf("ListenAddress = %q, want 127.0.0.1:9999", cfg.ListenAddress)
	}
	if cfg.DBAddress != "127.0.0.1:7201" {
		t.Errorf("DBAddress = %q, want 127.0.0.1:7201", cfg.DBAddress)
	}
	// Keys absent from the file keep their defaults.
	if cfg.SchedulerAddress != DefaultSchedulerAddress {
		t.Errorf("SchedulerAddress = %q, want %q", cfg.SchedulerAddress, DefaultSchedulerAddress)
	}
	if cfg.APIAddress != DefaultAPIAddress {
		t.Errorf("APIAddress = %q, want %q", cfg.APIAddress, DefaultAPIAddress)
	}
	if cfg.ArtifactsRoot != "/var/cdrom/artifacts" {
		t.Errorf("ArtifactsRoot = %q, want /var/cdrom/artifacts", cfg.ArtifactsRoot)
	}
	if cfg.AgentName != "agent-9" {
		t.Errorf("AgentName = %q, want agent-9", cfg.AgentName)
	}
	if cfg.AgentGroup != "batch" {
		t.Errorf("AgentGroup = %q, want batch", cfg.AgentGroup)
	}
	if cfg.WorkerJobID != "42" {
		t.Errorf("WorkerJobID = %q, want 42", cfg.WorkerJobID)
	}
	if cfg.DB.Backend != "postgres" {
		t.Errorf("DB.Backend = %q, want postgres", cfg.DB.Backend)
	}
	if cfg.DB.PostgresDSN != "host=db user=u dbname=d" {
		t.Errorf("DB.PostgresDSN = %q, want host=db user=u dbname=d", cfg.DB.PostgresDSN)
	}
}

func TestPipelineSourceConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
pipeline_source:
  repo_cache_dir: /var/cdrom/repos
  file_root: /shared
  refresh_interval: 90s
  overrides_allowed: false
  max_parallel: 16
  sync_timeout: 7m
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.PipelineSourceRepoCacheDir != "/var/cdrom/repos" {
		t.Errorf("PipelineSourceRepoCacheDir = %q, want /var/cdrom/repos", cfg.PipelineSourceRepoCacheDir)
	}
	if cfg.PipelineSourceFileRoot != "/shared" {
		t.Errorf("PipelineSourceFileRoot = %q, want /shared", cfg.PipelineSourceFileRoot)
	}
	// The address defaults to the pipeline source default.
	if cfg.PipelineSourceAddress != DefaultPipelineSourceAddress {
		t.Errorf("PipelineSourceAddress = %q, want %q", cfg.PipelineSourceAddress, DefaultPipelineSourceAddress)
	}
	// The externally-sourced-pipeline refresh knobs (F-21.5.1 / F-21.5.3).
	if cfg.PipelineSourceRefreshInterval != 90*time.Second {
		t.Errorf("PipelineSourceRefreshInterval = %v, want 90s", cfg.PipelineSourceRefreshInterval)
	}
	if cfg.PipelineSourceOverridesAllowed {
		t.Error("PipelineSourceOverridesAllowed = true, want false (file)")
	}
	if cfg.PipelineSourceMaxParallel != 16 {
		t.Errorf("PipelineSourceMaxParallel = %d, want 16 (file)", cfg.PipelineSourceMaxParallel)
	}
	if cfg.PipelineSourceSyncTimeout != 7*time.Minute {
		t.Errorf("PipelineSourceSyncTimeout = %v, want 7m (file)", cfg.PipelineSourceSyncTimeout)
	}

	// Env overrides the file.
	t.Setenv("CDROM_PIPELINE_SOURCE_ADDR", "127.0.0.1:7999")
	t.Setenv("CDROM_PIPELINE_SOURCE_FILE_ROOT", "/other")
	t.Setenv("CDROM_PIPELINE_SOURCE_REFRESH_INTERVAL", "45s")
	t.Setenv("CDROM_PIPELINE_SOURCE_OVERRIDES_ALLOWED", "true")
	t.Setenv("CDROM_PIPELINE_SOURCE_MAX_PARALLEL", "0")
	t.Setenv("CDROM_PIPELINE_SOURCE_SYNC_TIMEOUT", "3m")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile (env): %v", err)
	}
	if cfg.PipelineSourceAddress != "127.0.0.1:7999" {
		t.Errorf("PipelineSourceAddress = %q, want 127.0.0.1:7999", cfg.PipelineSourceAddress)
	}
	if cfg.PipelineSourceFileRoot != "/other" {
		t.Errorf("PipelineSourceFileRoot = %q, want /other", cfg.PipelineSourceFileRoot)
	}
	// The refresh knobs: env overrides the file (F-21.5.1 / F-21.5.3).
	if cfg.PipelineSourceRefreshInterval != 45*time.Second {
		t.Errorf("PipelineSourceRefreshInterval = %v, want 45s (env)", cfg.PipelineSourceRefreshInterval)
	}
	if !cfg.PipelineSourceOverridesAllowed {
		t.Error("PipelineSourceOverridesAllowed = false, want true (env)")
	}
	if cfg.PipelineSourceMaxParallel != 0 {
		t.Errorf("PipelineSourceMaxParallel = %d, want 0 (env)", cfg.PipelineSourceMaxParallel)
	}
	if cfg.PipelineSourceSyncTimeout != 3*time.Minute {
		t.Errorf("PipelineSourceSyncTimeout = %v, want 3m (env)", cfg.PipelineSourceSyncTimeout)
	}
}

func TestEnvOverridesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := "agent_name: from-file\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	t.Setenv("CDROM_AGENT_NAME", "from-env")

	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.AgentName != "from-env" {
		t.Errorf("AgentName = %q, want from-env (env must override file)", cfg.AgentName)
	}
}

func TestAgentNameDefaultAndOverride(t *testing.T) {
	// The default agent name is the host name the agent runs on.
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AgentName != defaultAgentName() {
		t.Errorf("AgentName = %q, want the default %q", cfg.AgentName, defaultAgentName())
	}

	// An environment variable overrides the default.
	t.Setenv("CDROM_AGENT_NAME", "agent-from-env")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AgentName != "agent-from-env" {
		t.Errorf("AgentName = %q, want agent-from-env (env must override the default)", cfg.AgentName)
	}
}

func TestWorkerNameDefaultAndOverride(t *testing.T) {
	// The default worker name is the host name the worker runs on.
	host, err := os.Hostname()
	if err != nil || host == "" {
		t.Skip("hostname unavailable; cannot assert the default worker name")
	}
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WorkerName != host {
		t.Errorf("WorkerName = %q, want the host name %q", cfg.WorkerName, host)
	}

	// An environment variable overrides the default.
	t.Setenv("CDROM_WORKER_NAME", "worker-from-env")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WorkerName != "worker-from-env" {
		t.Errorf("AgentName = %q, want agent-from-env (env must override the default)", cfg.AgentName)
	}
}

func TestAgentRootDefaultAndOverride(t *testing.T) {
	// The default agent root is empty (the target uses the OS temp dir).
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AgentRoot != "" {
		t.Errorf("AgentRoot = %q, want empty (default)", cfg.AgentRoot)
	}

	// An environment variable overrides the default.
	t.Setenv("CDROM_AGENT_ROOT", "/scratch/disks")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AgentRoot != "/scratch/disks" {
		t.Errorf("AgentRoot = %q, want /scratch/disks (env must override the default)", cfg.AgentRoot)
	}

	// A config file sets it; the env var (higher precedence) still wins.
	path := filepath.Join(t.TempDir(), "cfg.yaml")
	yamlDoc := "agent_root: /file/root\n"
	if err := os.WriteFile(path, []byte(yamlDoc), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.AgentRoot != "/scratch/disks" {
		t.Errorf("AgentRoot = %q, want /scratch/disks (env must override file)", cfg.AgentRoot)
	}
	// Without the env var, the file value applies.
	t.Setenv("CDROM_AGENT_ROOT", "")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.AgentRoot != "/file/root" {
		t.Errorf("AgentRoot = %q, want /file/root (file must override the default)", cfg.AgentRoot)
	}
}

func TestLoadWithFileMissing(t *testing.T) {
	if _, err := LoadWithFile(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("LoadWithFile: expected error for missing file")
	}
}

func TestLoadWithFileInvalidYAML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("agent_name: [unclosed"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if _, err := LoadWithFile(path); err == nil {
		t.Fatal("LoadWithFile: expected error for invalid YAML")
	}
}

func TestGRPCAuthExchangedTokenLifetime(t *testing.T) {
	// Zero value falls back to the default (15 minutes).
	var zero GRPCAuthConfig
	if got := zero.EffectiveExchangedTokenLifetime(); got != defaultExchangedTokenLifetime {
		t.Errorf("EffectiveExchangedTokenLifetime (unset) = %v, want %v", got, defaultExchangedTokenLifetime)
	}
	// A configured value is used as-is.
	if got := (GRPCAuthConfig{ExchangedTokenLifetime: 30 * time.Minute}).EffectiveExchangedTokenLifetime(); got != 30*time.Minute {
		t.Errorf("EffectiveExchangedTokenLifetime (30m) = %v, want 30m", got)
	}

	// The file value is parsed from a duration string.
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
grpc_auth:
  enabled: true
  idp_address: 127.0.0.1:7104
  audiences: [cdrom-api]
  exchanged_token_lifetime: 20m
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.GRPCAuth.ExchangedTokenLifetime != 20*time.Minute {
		t.Errorf("GRPCAuth.ExchangedTokenLifetime = %v, want 20m", cfg.GRPCAuth.ExchangedTokenLifetime)
	}

	// The environment variable overrides the file value.
	t.Setenv("CDROM_GRPC_AUTH_EXCHANGED_TOKEN_LIFETIME", "45m")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.GRPCAuth.ExchangedTokenLifetime != 45*time.Minute {
		t.Errorf("GRPCAuth.ExchangedTokenLifetime = %v, want 45m (env must override file)", cfg.GRPCAuth.ExchangedTokenLifetime)
	}

	// An unparseable duration in the file is a hard error.
	badPath := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badPath, []byte("grpc_auth:\n  exchanged_token_lifetime: not-a-duration\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if _, err := LoadWithFile(badPath); err == nil {
		t.Error("LoadWithFile: expected error for invalid exchanged_token_lifetime")
	}
}

// TestAuthProvidersFromFile verifies the auth.idp section and the
// auth.providers array: the idp section becomes the built-in IdP provider
// (name fixed to "idp"), each array entry becomes one OIDCProviderConfig
// (with its own issuer/client/roles), and unnamed entries get deterministic
// names.
func TestAuthProvidersFromFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
auth:
  enabled: true
  idp:
    issuer: http://127.0.0.1:7104
    client_id: cdrom-local
    redirect_url: http://localhost:8080/api/auth/callback
  providers:
    - name: corp
      issuer: https://idp.corp.example/realms/cdrom
      client_id: cdrom-ui
      redirect_url: http://localhost:8080/api/auth/callback
      token_audience: cdrom-api
      subject_claim: preferred_username
      roles:
        role_claim: groups
        role_mappings:
          platform-ops: operator
        role_claim_as_names: true
      ui:
        display_name: Corporate SSO
        description: Use your @corp.example account.
        icon: shield
        show_in_ui: true
        auto_login: true
    - issuer: https://second.example
      client_id: second-client
      redirect_url: http://localhost:8080/api/auth/callback
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.Auth.IdP.Name != "idp" || cfg.Auth.IdP.Issuer != "http://127.0.0.1:7104" ||
		cfg.Auth.IdP.ClientID != "cdrom-local" {
		t.Errorf("IdP provider = %+v, want fixed-name idp provider", cfg.Auth.IdP)
	}
	if len(cfg.Auth.Providers) != 2 {
		t.Fatalf("Providers = %d, want 2", len(cfg.Auth.Providers))
	}
	corp := cfg.Auth.Providers[0]
	if corp.Name != "corp" || corp.Issuer != "https://idp.corp.example/realms/cdrom" ||
		corp.ClientID != "cdrom-ui" || corp.TokenAudience != "cdrom-api" ||
		corp.SubjectClaim != "preferred_username" {
		t.Errorf("corp provider = %+v, want corp provider", corp)
	}
	if corp.Roles.RoleClaim != "groups" || corp.Roles.RoleMappings["platform-ops"] != "operator" ||
		!corp.Roles.RoleClaimAsNames {
		t.Errorf("corp roles = %+v, want groups mapping", corp.Roles)
	}
	if corp.UI.DisplayName != "Corporate SSO" || corp.UI.Description != "Use your @corp.example account." ||
		corp.UI.Icon != "shield" || !corp.UI.AutoLogin || !corp.UI.EffectiveShowInUI() {
		t.Errorf("corp ui = %+v, want branded auto-login provider", corp.UI)
	}
	if corp.EffectiveDisplayName() != "Corporate SSO" {
		t.Errorf("corp EffectiveDisplayName = %q, want Corporate SSO", corp.EffectiveDisplayName())
	}
	second := cfg.Auth.Providers[1]
	if second.Name != "provider-1" || second.Issuer != "https://second.example" || second.ClientID != "second-client" {
		t.Errorf("second provider = %+v, want unnamed provider-1", second)
	}
	// Unbranded providers default: shown in UI, display name falls back to
	// the provider name.
	if !second.UI.EffectiveShowInUI() || second.EffectiveDisplayName() != "provider-1" {
		t.Errorf("second ui = %+v, want default shown/name fallback", second.UI)
	}
	all := cfg.Auth.AllProviders()
	if len(all) != 3 || all[0].Name != "idp" || all[1].Name != "corp" || all[2].Name != "provider-1" {
		t.Errorf("AllProviders = %+v, want [idp corp provider-1]", all)
	}
	if _, ok := cfg.Auth.ProviderByName("idp"); !ok {
		t.Error("ProviderByName(idp) not found")
	}
	if _, ok := cfg.Auth.ProviderByName("provider-1"); !ok {
		t.Error("ProviderByName(provider-1) not found")
	}
	if _, ok := cfg.Auth.ProviderByName("nope"); ok {
		t.Error("ProviderByName(nope) found, want missing")
	}
}

// TestAuthProvidersValidation verifies the enabled-auth invariants: the
// built-in IdP provider must be complete, external providers must be
// complete with unique names (none shadowing "idp").
func TestAuthProvidersValidation(t *testing.T) {
	load := func(content string) error {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		_, err := LoadWithFile(path)
		return err
	}
	idp := "  idp:\n    issuer: http://127.0.0.1:7104\n    client_id: cdrom-ui\n    redirect_url: http://x/cb\n"
	if err := load("auth:\n  enabled: true\n"); err == nil {
		t.Error("enabled with no idp section: expected error")
	}
	if err := load("auth:\n  enabled: true\n" + idp + "  providers:\n    - name: a\n      client_id: x\n      redirect_url: http://x/cb\n"); err == nil {
		t.Error("provider missing issuer: expected error")
	}
	if err := load("auth:\n  enabled: true\n" + idp + "  providers:\n    - name: dup\n      issuer: http://a\n      client_id: x\n      redirect_url: http://x/cb\n    - name: dup\n      issuer: http://b\n      client_id: y\n      redirect_url: http://x/cb\n"); err == nil {
		t.Error("duplicate provider names: expected error")
	}
	if err := load("auth:\n  enabled: true\n" + idp + "  providers:\n    - name: idp\n      issuer: http://a\n      client_id: x\n      redirect_url: http://x/cb\n"); err == nil {
		t.Error("provider shadowing idp: expected error")
	}
	// Disabled auth tolerates an empty provider list.
	if err := load("auth:\n  enabled: false\n"); err != nil {
		t.Errorf("disabled with no providers: unexpected error %v", err)
	}
}

// TestAuthProvidersLegacyEnv verifies the legacy CDROM_AUTH_* env vars fill
// the built-in IdP provider (auth.idp), leaving external providers alone.
func TestAuthProvidersLegacyEnv(t *testing.T) {
	t.Setenv("CDROM_AUTH_ENABLED", "true")
	t.Setenv("CDROM_AUTH_ISSUER", "https://env.example")
	t.Setenv("CDROM_AUTH_CLIENT_ID", "env-client")
	t.Setenv("CDROM_AUTH_REDIRECT_URL", "http://localhost:8080/api/auth/callback")
	t.Setenv("CDROM_AUTH_TOKEN_AUDIENCE", "env-aud")
	t.Setenv("CDROM_AUTH_SUBJECT_CLAIM", "preferred_username")
	t.Setenv("CDROM_AUTH_ROLE_CLAIM", "groups")
	t.Setenv("CDROM_AUTH_ROLE_CLAIM_AS_NAMES", "true")
	t.Setenv("CDROM_AUTH_ROLE_MAPPINGS", "ops=operator,view=viewer")
	t.Setenv("CDROM_AUTH_DISPLAY_NAME", "Env IdP")
	t.Setenv("CDROM_AUTH_DESCRIPTION", "From the environment.")
	t.Setenv("CDROM_AUTH_ICON", "https://example.com/icon.png")
	t.Setenv("CDROM_AUTH_SHOW_IN_UI", "false")
	t.Setenv("CDROM_AUTH_AUTO_LOGIN", "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Auth.Providers) != 0 {
		t.Fatalf("Providers = %d, want 0 (env fills only the IdP provider)", len(cfg.Auth.Providers))
	}
	p := cfg.Auth.IdP
	if p.Name != "idp" || p.Issuer != "https://env.example" || p.ClientID != "env-client" ||
		p.TokenAudience != "env-aud" || p.SubjectClaim != "preferred_username" {
		t.Errorf("IdP provider = %+v", p)
	}
	if p.Roles.RoleClaim != "groups" || !p.Roles.RoleClaimAsNames ||
		p.Roles.RoleMappings["ops"] != "operator" || p.Roles.RoleMappings["view"] != "viewer" {
		t.Errorf("IdP roles = %+v", p.Roles)
	}
	if p.UI.DisplayName != "Env IdP" || p.UI.Description != "From the environment." ||
		p.UI.Icon != "https://example.com/icon.png" || p.UI.EffectiveShowInUI() || !p.UI.AutoLogin {
		t.Errorf("IdP ui = %+v, want env-branded hidden auto-login provider", p.UI)
	}

	// With a file-defined idp section and external providers, the env vars
	// overlay only the IdP provider.
	path := filepath.Join(t.TempDir(), "config.yaml")
	content := `
auth:
  enabled: true
  idp:
    issuer: https://file-idp.example
    client_id: file-idp-client
    redirect_url: http://localhost:8080/api/auth/callback
  providers:
    - name: corp
      issuer: https://corp.example
      client_id: corp-client
      redirect_url: http://localhost:8080/api/auth/callback
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.Auth.IdP.Issuer != "https://env.example" || cfg.Auth.IdP.Name != "idp" {
		t.Errorf("IdP = %+v, want env-overlaid idp", cfg.Auth.IdP)
	}
	if len(cfg.Auth.Providers) != 1 || cfg.Auth.Providers[0].Issuer != "https://corp.example" {
		t.Errorf("Providers = %+v, want untouched corp provider", cfg.Auth.Providers)
	}
}

// TestAutoLoginProvider verifies the single-flag rule: exactly one
// auto_login provider wins; zero or several fall back to the choice list.
func TestAutoLoginProvider(t *testing.T) {
	base := func(auto map[string]bool) AuthConfig {
		cfg := AuthConfig{IdP: OIDCProviderConfig{Name: "idp", Issuer: "http://idp"}}
		cfg.IdP.UI.AutoLogin = auto["idp"]
		cfg.Providers = []OIDCProviderConfig{
			{Name: "corp", Issuer: "http://corp", UI: ProviderUIConfig{AutoLogin: auto["corp"]}},
			{Name: "other", Issuer: "http://other", UI: ProviderUIConfig{AutoLogin: auto["other"]}},
		}
		return cfg
	}
	if _, ok := base(nil).AutoLoginProvider(); ok {
		t.Error("no flags: expected no auto-login provider")
	}
	if p, ok := base(map[string]bool{"corp": true}).AutoLoginProvider(); !ok || p.Name != "corp" {
		t.Errorf("one flag: got %+v/%v, want corp", p, ok)
	}
	if _, ok := base(map[string]bool{"idp": true, "other": true}).AutoLoginProvider(); ok {
		t.Error("two flags: expected ambiguous (choice list)")
	}
}

func TestParseFlags(t *testing.T) {
	got, err := ParseFlags([]string{"--config-file", "cfg.yaml"})
	if err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	if got != "cfg.yaml" {
		t.Errorf("ParseFlags = %q, want cfg.yaml", got)
	}
	got, err = ParseFlags(nil)
	if err != nil {
		t.Fatalf("ParseFlags: %v", err)
	}
	if got != "" {
		t.Errorf("ParseFlags = %q, want empty", got)
	}
	if _, err := ParseFlags([]string{"--bogus"}); err == nil {
		t.Error("ParseFlags: expected error for unknown flag")
	}
}

func TestMetricsConfig(t *testing.T) {
	// Metrics are enabled by default (F-20): every binary serves /metrics and
	// /healthz on its dedicated metrics port.
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Metrics.Enabled {
		t.Errorf("Metrics.Enabled = false, want true (default)")
	}

	// Disabled via the environment (CDROM_METRICS_ENABLED=false).
	t.Setenv("CDROM_METRICS_ENABLED", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Metrics.Enabled {
		t.Errorf("Metrics.Enabled = true, want false (env CDROM_METRICS_ENABLED=false)")
	}

	// Re-enabled via the environment (CDROM_METRICS_ENABLED=true).
	t.Setenv("CDROM_METRICS_ENABLED", "true")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.Metrics.Enabled {
		t.Errorf("Metrics.Enabled = false, want true (env CDROM_METRICS_ENABLED=true)")
	}

	// Disabled via the config file. Clear the env var (t.Setenv does not
	// auto-clear between subtests) so the file value is what's under test.
	t.Setenv("CDROM_METRICS_ENABLED", "")
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("metrics:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if cfg.Metrics.Enabled {
		t.Errorf("Metrics.Enabled = true, want false (from file)")
	}

	// The environment overrides the file.
	t.Setenv("CDROM_METRICS_ENABLED", "true")
	cfg, err = LoadWithFile(path)
	if err != nil {
		t.Fatalf("LoadWithFile: %v", err)
	}
	if !cfg.Metrics.Enabled {
		t.Errorf("Metrics.Enabled = false, want true (env must override file)")
	}

	// The metrics listen address is set from the environment.
	t.Setenv("CDROM_METRICS_ADDR", "127.0.0.1:9999")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Metrics.Addr != "127.0.0.1:9999" {
		t.Errorf("Metrics.Addr = %q, want 127.0.0.1:9999 (env CDROM_METRICS_ADDR)", cfg.Metrics.Addr)
	}
}

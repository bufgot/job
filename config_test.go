package job

import (
	"os"
	"testing"
)

func TestConfig_Validate_Success(t *testing.T) {
	cfg := &Config{
		Type: "temporal",
		URL:  "localhost:7233",
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate() error = %v, want nil", err)
	}
}

func TestConfig_Validate_MissingType(t *testing.T) {
	cfg := &Config{
		URL: "localhost:7233",
	}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !contains(err.Error(), "Type") {
		t.Errorf("Validate() error should mention Type, got %q", err.Error())
	}
}

func TestConfig_Validate_MissingURL(t *testing.T) {
	cfg := &Config{
		Type: "temporal",
	}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !contains(err.Error(), "URL") {
		t.Errorf("Validate() error should mention URL, got %q", err.Error())
	}
}

func TestConfig_Validate_MissingBoth(t *testing.T) {
	cfg := &Config{}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if !contains(err.Error(), "Type") || !contains(err.Error(), "URL") {
		t.Errorf("Validate() error should mention both Type and URL, got %q", err.Error())
	}
}

func TestConfig_Resolve_FromEnv(t *testing.T) {
	// Save original env values
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	origNS := os.Getenv("JOB_SCHEDULER_NAMESPACE")
	origToken := os.Getenv("JOB_SCHEDULER_AUTH_TOKEN")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
		os.Setenv("JOB_SCHEDULER_NAMESPACE", origNS)
		os.Setenv("JOB_SCHEDULER_AUTH_TOKEN", origToken)
	}()

	os.Unsetenv("JOB_SCHEDULER_TYPE")
	os.Unsetenv("JOB_SCHEDULER_URL")
	os.Unsetenv("JOB_SCHEDULER_NAMESPACE")
	os.Unsetenv("JOB_SCHEDULER_AUTH_TOKEN")

	// Set env vars
	os.Setenv("JOB_SCHEDULER_TYPE", "TEMPORAL")
	os.Setenv("JOB_SCHEDULER_URL", "localhost:7233")
	os.Setenv("JOB_SCHEDULER_NAMESPACE", "my-ns")
	os.Setenv("JOB_SCHEDULER_AUTH_TOKEN", "secret")

	cfg := &Config{}
	if err := cfg.Resolve(); err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if cfg.Type != "temporal" {
		t.Errorf("Resolve() Type = %q, want %q", cfg.Type, "temporal")
	}
	if cfg.URL != "localhost:7233" {
		t.Errorf("Resolve() URL = %q, want %q", cfg.URL, "localhost:7233")
	}
	if cfg.Namespace != "my-ns" {
		t.Errorf("Resolve() Namespace = %q, want %q", cfg.Namespace, "my-ns")
	}
	if cfg.AuthToken != "secret" {
		t.Errorf("Resolve() AuthToken = %q, want %q", cfg.AuthToken, "secret")
	}
}

func TestConfig_Resolve_EnvDoesNotOverrideExplicit(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	os.Setenv("JOB_SCHEDULER_TYPE", "powerjob")
	os.Setenv("JOB_SCHEDULER_URL", "http://env:7700")

	cfg := &Config{
		Type: "temporal",
		URL:  "localhost:7233",
	}
	if err := cfg.Resolve(); err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if cfg.Type != "temporal" {
		t.Errorf("Resolve() Type = %q, want %q (explicit should override env)", cfg.Type, "temporal")
	}
	if cfg.URL != "localhost:7233" {
		t.Errorf("Resolve() URL = %q, want %q (explicit should override env)", cfg.URL, "localhost:7233")
	}
}

func TestConfig_Resolve_MissingRequiredFields(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	os.Unsetenv("JOB_SCHEDULER_TYPE")
	os.Unsetenv("JOB_SCHEDULER_URL")

	cfg := &Config{}
	err := cfg.Resolve()
	if err == nil {
		t.Fatal("Resolve() expected error, got nil")
	}
}

func TestConfig_Resolve_NormalizeType(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	os.Unsetenv("JOB_SCHEDULER_TYPE")
	os.Setenv("JOB_SCHEDULER_URL", "localhost:7233")

	tests := []struct {
		input string
		want  string
	}{
		{"TEMPORAL", "temporal"},
		{"Temporal", "temporal"},
		{"POWERJOB", "powerjob"},
		{"PowerJob", "powerjob"},
	}

	for _, tt := range tests {
		cfg := &Config{Type: tt.input, URL: "localhost:7233"}
		if err := cfg.Resolve(); err != nil {
			t.Errorf("Resolve(%q) error = %v", tt.input, err)
			continue
		}
		if cfg.Type != tt.want {
			t.Errorf("Resolve(%q).Type = %q, want %q", tt.input, cfg.Type, tt.want)
		}
	}
}

func TestNewConfigFromEnv_Success(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	os.Setenv("JOB_SCHEDULER_TYPE", "temporal")
	os.Setenv("JOB_SCHEDULER_URL", "localhost:7233")

	cfg, err := NewConfigFromEnv()
	if err != nil {
		t.Fatalf("NewConfigFromEnv() error = %v", err)
	}
	if cfg.Type != "temporal" {
		t.Errorf("NewConfigFromEnv().Type = %q, want %q", cfg.Type, "temporal")
	}
}

func TestNewConfigFromEnv_MissingFields(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	os.Unsetenv("JOB_SCHEDULER_TYPE")
	os.Unsetenv("JOB_SCHEDULER_URL")

	_, err := NewConfigFromEnv()
	if err == nil {
		t.Fatal("NewConfigFromEnv() expected error, got nil")
	}
}

func TestConfig_Resolve_EmptyEnvVarsIgnored(t *testing.T) {
	origType := os.Getenv("JOB_SCHEDULER_TYPE")
	origURL := os.Getenv("JOB_SCHEDULER_URL")
	defer func() {
		os.Setenv("JOB_SCHEDULER_TYPE", origType)
		os.Setenv("JOB_SCHEDULER_URL", origURL)
	}()

	// Empty env var should not override explicit value
	os.Setenv("JOB_SCHEDULER_URL", "")

	cfg := &Config{Type: "temporal", URL: "localhost:7233"}
	if err := cfg.Resolve(); err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if cfg.URL != "localhost:7233" {
		t.Errorf("URL should remain explicit value, got %q", cfg.URL)
	}
}

func contains(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

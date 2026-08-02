package job

import (
	"testing"
)

func TestRegister_NewAdapter(t *testing.T) {
	// Clear adapters for test isolation
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	// Should not panic on first registration
	Register("test-backend", func(cfg Config) (JobScheduler, error) {
		return &mockScheduler{}, nil
	})

	mu.RLock()
	_, ok := adapters["test-backend"]
	mu.RUnlock()
	if !ok {
		t.Fatal("Register() did not store adapter")
	}
}

func TestRegister_DuplicatePanics(t *testing.T) {
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	Register("dup", func(cfg Config) (JobScheduler, error) { return nil, nil })

	defer func() {
		if r := recover(); r == nil {
			t.Error("Register() duplicate should have panicked")
		}
	}()
	Register("dup", func(cfg Config) (JobScheduler, error) { return nil, nil })
}

func TestNew_Success(t *testing.T) {
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	Register("mock", func(cfg Config) (JobScheduler, error) {
		return &mockScheduler{}, nil
	})

	cfg := Config{Type: "mock", URL: "localhost:9999"}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if s == nil {
		t.Fatal("New() returned nil scheduler")
	}
}

func TestNew_UnknownType(t *testing.T) {
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	cfg := Config{Type: "unknown", URL: "localhost:9999"}
	_, err := New(cfg)
	if err == nil {
		t.Fatal("New() expected error for unknown type")
	}
}

func TestNew_InvalidConfig(t *testing.T) {
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	Register("mock", func(cfg Config) (JobScheduler, error) {
		return &mockScheduler{}, nil
	})

	cfg := Config{Type: "mock"} // missing URL
	_, err := New(cfg)
	if err == nil {
		t.Fatal("New() expected error for invalid config")
	}
}

func TestNew_AdapterFactoryError(t *testing.T) {
	mu.Lock()
	adapters = make(map[string]AdapterFactory)
	mu.Unlock()

	Register("failing", func(cfg Config) (JobScheduler, error) {
		return nil, &ConfigError{Field: "URL", Value: cfg.URL, Expected: "valid url"}
	})

	cfg := Config{Type: "failing", URL: "invalid"}
	_, err := New(cfg)
	if err == nil {
		t.Fatal("New() expected error from adapter factory")
	}
}

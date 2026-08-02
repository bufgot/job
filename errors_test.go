package job

import (
	"testing"
)

func TestConfigError_WithExpected(t *testing.T) {
	e := &ConfigError{
		Field:    "Type",
		Value:    "invalid",
		Expected: "temporal or powerjob",
	}
	want := `job: invalid config Type: got "invalid", expected "temporal or powerjob"`
	if got := e.Error(); got != want {
		t.Errorf("ConfigError.Error() = %q, want %q", got, want)
	}
}

func TestConfigError_WithoutExpected(t *testing.T) {
	e := &ConfigError{
		Field: "URL",
		Value: "",
	}
	want := `job: invalid config URL: ""`
	if got := e.Error(); got != want {
		t.Errorf("ConfigError.Error() = %q, want %q", got, want)
	}
}

func TestConfigError_ErrorInterface(t *testing.T) {
	var err error = &ConfigError{Field: "URL", Value: ""}
	if err == nil {
		t.Fatal("ConfigError should implement error")
	}
	if err.Error() == "" {
		t.Error("ConfigError.Error() returned empty string")
	}
}

func TestNotImplementedError(t *testing.T) {
	e := &NotImplementedError{
		Method:  "Execute",
		Backend: "powerjob",
	}
	want := "job: powerjob.Execute is not yet implemented"
	if got := e.Error(); got != want {
		t.Errorf("NotImplementedError.Error() = %q, want %q", got, want)
	}
}

func TestNotImplementedError_ErrorInterface(t *testing.T) {
	var err error = &NotImplementedError{Method: "Cancel", Backend: "temporal"}
	if err == nil {
		t.Fatal("NotImplementedError should implement error")
	}
	if err.Error() == "" {
		t.Error("NotImplementedError.Error() returned empty string")
	}
}

func TestConfigError_Fields(t *testing.T) {
	e := &ConfigError{
		Field:    "Namespace",
		Value:    "bad-ns",
		Expected: "valid-ns",
	}
	if e.Field != "Namespace" {
		t.Errorf("ConfigError.Field = %q, want %q", e.Field, "Namespace")
	}
	if e.Value != "bad-ns" {
		t.Errorf("ConfigError.Value = %q, want %q", e.Value, "bad-ns")
	}
	if e.Expected != "valid-ns" {
		t.Errorf("ConfigError.Expected = %q, want %q", e.Expected, "valid-ns")
	}
}

func TestNotImplementedError_Fields(t *testing.T) {
	e := &NotImplementedError{
		Method:  "Status",
		Backend: "powerjob",
	}
	if e.Method != "Status" {
		t.Errorf("NotImplementedError.Method = %q, want %q", e.Method, "Status")
	}
	if e.Backend != "powerjob" {
		t.Errorf("NotImplementedError.Backend = %q, want %q", e.Backend, "powerjob")
	}
}

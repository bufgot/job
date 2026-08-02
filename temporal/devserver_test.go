//go:build devserver
// +build devserver

package temporal

import (
	"context"
	"os"
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
)

var devServer *testsuite.DevServer

func TestMain(m *testing.M) {
	ctx := context.Background()
	s, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ClientOptions: &client.Options{
			HostPort: "127.0.0.1:7233",
		},
		EnableUI: false,
		LogLevel: "warn",
	})
	if err != nil {
		panic("Failed to start dev server: " + err.Error())
	}
	devServer = s
	os.Setenv("TEMPORAL_ADDR", "127.0.0.1:7233")
	code := m.Run()
	s.Stop()
	os.Exit(code)
}

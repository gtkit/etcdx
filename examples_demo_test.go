package etcdx_test

import (
	"bytes"
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestFullDemoRuns(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "go", "run", "./examples/full_demo")
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		t.Fatalf("run full demo: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
	}

	output := stdout.String()
	for _, marker := range []string{
		"demo: embedded etcd ready",
		"demo: kv ok",
		"demo: watch ok",
		"demo: lease ok",
		"demo: lock ok",
		"demo: election ok",
		"demo: registry ok",
		"demo: completed",
	} {
		if !strings.Contains(output, marker) {
			t.Fatalf("missing output marker %q in:\n%s", marker, output)
		}
	}
}

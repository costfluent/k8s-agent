package e2e

import (
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"
)

// waitDelay bounds how long Wait waits for a command's output once the command has exited or been
// killed at its context's end. A process the command started and left running, such as the
// docker-credential-osxkeychain a docker pull runs, inherits the output pipes and keeps them open;
// without a bound, Wait waits for it past the leg's context to go test's -timeout, which panics
// without running the cleanups. It stays well under cleanupMargin, so a removal killed at its
// deadline still reports in time.
const waitDelay = 2 * time.Second

// command is exec.CommandContext with waitDelay, for every command the harness runs.
func command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = waitDelay
	return cmd
}

// TestCommandReturnsWhenAnOrphanHoldsItsOutput holds command to returning, with an error, soon after
// the command ends or its context does, while a process it left behind still holds its output.
func TestCommandReturnsWhenAnOrphanHoldsItsOutput(t *testing.T) {
	// orphanFor is how long the left-behind process holds the output; returning only after it would
	// be the unbounded wait.
	const orphanFor = 20 * time.Second
	orphan := "sleep 20 &"
	cases := []struct {
		name     string
		script   string
		deadline time.Duration
		want     error
	}{
		{name: "killed at its context's end", script: orphan + " sleep 20", deadline: 500 * time.Millisecond},
		{name: "exited on its own", script: orphan, deadline: time.Minute, want: exec.ErrWaitDelay},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), c.deadline)
			defer cancel()
			start := time.Now()
			out, err := command(ctx, "sh", "-c", c.script).CombinedOutput()
			elapsed := time.Since(start)
			if elapsed >= orphanFor/2 {
				t.Errorf("sh -c %q returned after %s, waiting on the process it left behind", c.script, elapsed.Round(time.Millisecond))
			}
			if err == nil || (c.want != nil && !errors.Is(err, c.want)) {
				t.Errorf("sh -c %q: error %v, want %v\n%s", c.script, err, c.want, out)
			}
		})
	}
}

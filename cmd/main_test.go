package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBE_NODE_MAINTENANCE_TEST_RUN_MAIN") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestDrainBatchSizeFlag(t *testing.T) {
	// Valid arguments reach kubeconfig loading; invalid ones must fail before it.
	kubeconfig := "--kubeconfig=" + filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name, arg, want string
		exitCode        int
		loadsKubeconfig bool
	}{
		{"default", "", `"batchSize": 20`, 1, true},
		{"custom", "--drain-batch-size=10", `"batchSize": 10`, 1, true},
		{"zero", "--drain-batch-size=0", "drain-batch-size must be greater than 0", 1, false},
		{"negative", "--drain-batch-size=-1", "drain-batch-size must be greater than 0", 1, false},
		{"not an integer", "--drain-batch-size=abc", `invalid value "abc" for flag -drain-batch-size`, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{kubeconfig}
			if tc.arg != "" {
				args = append(args, tc.arg)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
			cmd.Env = append(os.Environ(), "KUBE_NODE_MAINTENANCE_TEST_RUN_MAIN=1")
			out, err := cmd.CombinedOutput()
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != tc.exitCode {
				t.Fatalf("wanted exit code %d, got %v\n%s", tc.exitCode, err, out)
			}
			if !strings.Contains(string(out), tc.want) ||
				strings.Contains(string(out), "unable to get kubeconfig") != tc.loadsKubeconfig {
				t.Fatalf("unexpected startup output (want %q, loads kubeconfig: %t):\n%s", tc.want, tc.loadsKubeconfig, out)
			}
		})
	}
}

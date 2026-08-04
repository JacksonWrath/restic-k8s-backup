package main

import (
	"os"
	"strings"
	"testing"
)

func TestWorkerInputStrictEnvironment(t *testing.T) {
	values := map[string]string{"RESTIC_WORKER_REPOSITORY": "home/apps/data", "RESTIC_WORKER_RUN_ID": "20260804t120000.000000000z-0123456789abcdef", "RESTIC_WORKER_KEEP_DAILY": "7", "RESTIC_WORKER_KEEP_WEEKLY": "4", "RESTIC_WORKER_INITIALIZE": "false", "RESTIC_WORKER_VERIFY": "false", "RESTIC_WORKER_PRUNE": "false", "RESTIC_WORKER_ALLOW_NON_EMPTY": "false", "RESTIC_WORKER_SNAPSHOT": strings.Repeat("a", 64)}
	for k, v := range values {
		t.Setenv(k, v)
	}
	if _, _, _, _, _, _, _, _, err := workerInput(); err != nil {
		t.Fatal(err)
	}
	os.Setenv("RESTIC_WORKER_KEEP_DAILY", "1x")
	if _, _, _, _, _, _, _, _, err := workerInput(); err == nil {
		t.Fatal("invalid worker env accepted")
	}
}

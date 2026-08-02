package repositorystate

import (
	"context"
	"fmt"
	"os"
)

const (
	InputEnvironment     = "REPOSITORY_STATE_INPUT"
	MountRootEnvironment = "REPOSITORY_MOUNT_ROOT"
	JobNameEnvironment   = "REPOSITORY_JOB_NAME"
	JobUIDEnvironment    = "REPOSITORY_JOB_UID"
	DefaultMountRoot     = "/mnt/restic-nfs"
	DefaultResultPath    = "/dev/termination-log"
)

type LookupEnv func(string) (string, bool)

func RunFromEnvironment(ctx context.Context, lookup LookupEnv, resultPath string) int {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	if resultPath == "" {
		resultPath = DefaultResultPath
	}
	requestData := envValue(lookup, InputEnvironment)
	request, parseErr := ParseRequest([]byte(requestData))
	stage := request.Operation.Stage()
	if stage == "" {
		stage = "repository-inspect"
	}
	if parseErr != nil {
		result := Result{Version: ResultVersion, Stage: stage, Outcome: "needs-attention", RepositoryStatus: StatusContradictory, Detail: boundedDetail(parseErr.Error())}
		_ = writeResult(resultPath, result)
		return 1
	}
	mountRoot := envValue(lookup, MountRootEnvironment)
	if mountRoot != DefaultMountRoot {
		result := Result{Version: ResultVersion, Stage: request.Operation.Stage(), Outcome: "needs-attention", RepositoryStatus: StatusContradictory, Detail: "repository mount root does not match the immutable runner contract"}
		_ = writeResult(resultPath, result)
		return 1
	}
	engine, err := New(Config{
		MountRoot: mountRoot, Request: request,
		JobName: envValue(lookup, JobNameEnvironment), JobUID: envValue(lookup, JobUIDEnvironment),
		Restic: ExecRestic{},
	})
	if err != nil {
		result := Result{Version: ResultVersion, Stage: request.Operation.Stage(), Outcome: "needs-attention", RepositoryStatus: StatusContradictory, Detail: boundedDetail(err.Error())}
		_ = writeResult(resultPath, result)
		return 1
	}
	result, runErr := engine.Run(ctx)
	if err := writeResult(resultPath, result); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if runErr != nil || result.Outcome == "failed" || result.Outcome == "needs-attention" {
		return 1
	}
	return 0
}

func writeResult(path string, result Result) error {
	data, err := result.Marshal()
	if err != nil {
		return fmt.Errorf("marshal repository-state result: %w", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("write repository-state termination result: %w", err)
	}
	return nil
}

func envValue(lookup LookupEnv, name string) string {
	value, _ := lookup(name)
	return value
}

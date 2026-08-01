package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
)

type pipelineWork struct {
	pvc   corev1.PersistentVolumeClaim
	state pipeline.State
}

type pipelineWorkResult struct {
	work pipelineWork
	err  error
}

// pipelineScheduler accounts for reconstructed runners and newly queued
// pipelines in one capacity budget. Existing runners are always reattached,
// even when they already exceed the configured limit. A queued pipeline
// reserves capacity before reconciliation because reconciliation may create a
// backup, verification, or restore runner.
type pipelineScheduler struct {
	maxActive      int
	reservedActive int
	reconcile      func(context.Context, *corev1.PersistentVolumeClaim, pipeline.State) error
}

func (s pipelineScheduler) Run(ctx context.Context, work []pipelineWork) []pipelineWorkResult {
	results := make([]pipelineWorkResult, len(work))
	resultCh := make(chan indexedPipelineWorkResult, len(work))

	active := make([]indexedPipelineWork, 0, len(work))
	queued := make([]indexedPipelineWork, 0, len(work))
	for index, item := range work {
		indexed := indexedPipelineWork{index: index, work: item}
		if item.state.ActiveRunner() {
			active = append(active, indexed)
		} else {
			queued = append(queued, indexed)
		}
	}

	running := 0
	launch := func(item indexedPipelineWork) {
		running++
		go func() {
			err := s.reconcile(ctx, &item.work.pvc, item.work.state)
			resultCh <- indexedPipelineWorkResult{index: item.index, result: pipelineWorkResult{work: item.work, err: err}}
		}()
	}
	for _, item := range active {
		launch(item)
	}

	limit := s.maxActive
	if limit < 1 {
		limit = 1
	}
	nextQueued := 0
	completed := 0
	queueCanceled := false
	cancelQueued := func(err error) {
		if queueCanceled {
			return
		}
		queueCanceled = true
		for ; nextQueued < len(queued); nextQueued++ {
			item := queued[nextQueued]
			results[item.index] = pipelineWorkResult{
				work: item.work,
				err:  fmt.Errorf("PVC %s/%s reconciliation canceled while queued: %w", item.work.pvc.Namespace, item.work.pvc.Name, err),
			}
			completed++
		}
	}

	for completed < len(work) {
		if err := ctx.Err(); err != nil {
			cancelQueued(err)
		}
		for !queueCanceled && nextQueued < len(queued) && running+s.reservedActive < limit {
			launch(queued[nextQueued])
			nextQueued++
		}
		if running == 0 {
			if nextQueued < len(queued) {
				cancelQueued(fmt.Errorf("%d active runner capacity reservation(s) leave no dispatch capacity", s.reservedActive))
			}
			break
		}

		var result indexedPipelineWorkResult
		if queueCanceled {
			result = <-resultCh
		} else {
			select {
			case result = <-resultCh:
			case <-ctx.Done():
				cancelQueued(ctx.Err())
				continue
			}
		}
		running--
		results[result.index] = result.result
		completed++
		var incomplete *runnerObservationIncompleteError
		if errors.As(result.result.err, &incomplete) {
			cancelQueued(fmt.Errorf("active runner capacity remains reserved after non-terminal observation: %w", incomplete))
		}
	}

	return results
}

type indexedPipelineWork struct {
	index int
	work  pipelineWork
}

type indexedPipelineWorkResult struct {
	index  int
	result pipelineWorkResult
}

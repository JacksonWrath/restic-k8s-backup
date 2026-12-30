package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	corev1 "k8s.io/api/core/v1"
)

type workSetItem struct {
	pvc corev1.PersistentVolumeClaim
}

type pvcWork struct {
	pvc         *corev1.PersistentVolumeClaim
	workers     []kube.ManagedWorker
	inspections []kube.ManagedInspection
	slot        *workerSlot
}

type slotAction uint8

const (
	acquireSlot slotAction = iota
	refreshSlot
	releaseSlot
	preserveSlot
)

var errNoWorkerSlot = errors.New("no worker slot available because unresolved work holds capacity")

type slotRequest struct {
	slot   *workerSlot
	action slotAction
	ctx    context.Context
	answer chan error
}

type workerSlot struct {
	ctx       context.Context
	requests  chan<- slotRequest
	namespace string
	pvc       string

	// Only the scheduler reads or writes reservation state.
	held    bool
	ready   bool
	done    bool
	waiting *slotRequest
}

func (s *workerSlot) key() string {
	return workSetKey(s.namespace, s.pvc)
}

// An observed active Job is admitted even over the limit. A new Job in
// that PVC's reservation must wait if the reservation is still in excess.
func (s *workerSlot) waitForSlot(ctx context.Context) error {
	return s.request(ctx, acquireSlot)
}

func (s *workerSlot) refresh(ctx context.Context) error {
	return s.request(ctx, refreshSlot)
}

func (s *workerSlot) release() {
	if s != nil {
		_ = s.request(s.ctx, releaseSlot)
	}
}

func (s *workerSlot) preserve() {
	if s != nil {
		_ = s.request(s.ctx, preserveSlot)
	}
}

func (s *workerSlot) request(ctx context.Context, action slotAction) error {
	if s == nil {
		return ctx.Err()
	}
	answer := make(chan error, 1)
	select {
	case s.requests <- slotRequest{slot: s, action: action, ctx: ctx, answer: answer}:
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-answer:
		return err
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

type workSetCompletion struct {
	slot *workerSlot
	err  error
}

// runWorkSet runs each discovered PVC once. The scheduler admits new Jobs
// against current inventory and reservations, including the gaps between Jobs.
func (o *Orchestrator) runWorkSet(ctx context.Context, namespaces []string, items []workSetItem) error {
	ctx, cancel := context.WithCancel(ctx)
	var work sync.WaitGroup
	defer func() {
		cancel()
		work.Wait()
	}()

	members := make(map[string]bool, len(items))
	for i := range items {
		pvc := &items[i].pvc
		members[workSetKey(pvc.Namespace, pvc.Name)] = true
	}
	uncertain := make(map[string]string)
	var all error
	refresh := func() (*inventory, error) {
		inv, err := o.inventory(ctx, namespaces)
		if err != nil {
			return nil, err
		}
		changed, inspectErr := o.consumeInventoryOnlyTerminalInspections(ctx, inv, members, uncertain)
		all = errors.Join(all, inspectErr)
		if changed {
			return o.inventory(ctx, namespaces)
		}
		return inv, nil
	}
	inv, err := refresh()
	if err != nil {
		return errors.Join(all, err, ctx.Err())
	}

	requests := make(chan slotRequest)
	completions := make(chan workSetCompletion, len(items))
	slots := make([]*workerSlot, 0, len(items))
	for i := range items {
		pvc := &items[i].pvc
		active := inv.activeFor(pvc.Namespace, pvc.Name)
		slot := &workerSlot{ctx: ctx, requests: requests, namespace: pvc.Namespace, pvc: pvc.Name, held: active, ready: active}
		slots = append(slots, slot)
		workers, inspections := inv.workForPVC(pvc.Namespace, pvc.Name)
		p := pvcWork{pvc: pvc, workers: workers, inspections: inspections, slot: slot}
		work.Add(1)
		go func() {
			defer work.Done()
			completions <- workSetCompletion{slot: slot, err: o.runPVC(ctx, p)}
		}()
	}

	poll := time.NewTicker(o.pollInterval)
	defer poll.Stop()
	for remaining := len(slots); remaining > 0; {
		if err := ctx.Err(); err != nil {
			return errors.Join(all, err)
		}
		var request *slotRequest
		select {
		case completion := <-completions:
			completion.slot.done = true
			completion.slot.waiting = nil
			remaining--
			if completion.err != nil {
				all = errors.Join(all, fmt.Errorf("%s: %w", completion.slot.key(), completion.err))
			}
		case received := <-requests:
			request = &received
			switch request.action {
			case releaseSlot:
				request.slot.held = false
				request.slot.ready = true
			case preserveSlot:
				request.slot.held = true
				request.slot.ready = true
			}
		case <-poll.C:
		case <-ctx.Done():
			return errors.Join(all, ctx.Err())
		}

		inv, err = refresh()
		if err != nil {
			return errors.Join(all, err, ctx.Err())
		}
		available, blocked := workSetCapacity(inv, slots, uncertain)
		if request != nil {
			slot := request.slot
			switch {
			case request.action != acquireSlot:
				request.answer <- nil
			case inv.activeFor(slot.namespace, slot.pvc):
				slot.held = true
				request.answer <- fmt.Errorf("active managed work prevents new dispatch")
			case slot.held && available < 0:
				slot.held = false
				available++
				slot.waiting = request
			case slot.held:
				request.answer <- nil
			default:
				slot.waiting = request
			}
		}
		admitSlots(inv, slots, available, blocked >= o.config.MaxWorkers && blocked > 0)
	}
	return errors.Join(all, ctx.Err())
}

func workSetCapacity(inv *inventory, slots []*workerSlot, uncertain map[string]string) (available, blocked int) {
	available = inv.remaining
	for _, slot := range slots {
		if !slot.held {
			continue
		}
		if !inv.activeFor(slot.namespace, slot.pvc) {
			available--
		}
		if slot.done {
			blocked++
		}
	}
	seen := make(map[string]bool, len(uncertain))
	for _, pvc := range uncertain {
		if seen[pvc] {
			continue
		}
		seen[pvc] = true
		blocked++
		if !inv.activeByPVC[pvc] {
			available--
		}
	}
	return available, blocked
}

func admitSlots(inv *inventory, slots []*workerSlot, available int, blocked bool) {
	for _, slot := range slots {
		if slot.done || slot.held {
			continue
		}
		request := slot.waiting
		if request == nil {
			// Give earlier discoveries a chance to reconcile retained work
			// before later ones consume their first slot. Other slots are
			// usable while that PVC is still evaluating its evidence.
			if !slot.ready {
				available--
			}
			continue
		}
		var err error
		switch {
		case request.ctx.Err() != nil:
			err = request.ctx.Err()
		case inv.activeFor(slot.namespace, slot.pvc):
			slot.held = true
			err = fmt.Errorf("managed work appeared during slot admission")
		case blocked:
			err = errNoWorkerSlot
		case available <= 0:
			continue
		default:
			available--
			slot.held = true
		}
		slot.ready = true
		slot.waiting = nil
		request.answer <- err
	}
}

func workSetKey(namespace, name string) string { return namespace + "/" + name }

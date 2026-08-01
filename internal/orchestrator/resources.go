package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/kube"
	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (o *Orchestrator) createSnapshot(ctx context.Context, pvc *corev1.PersistentVolumeClaim, settings PVCSettings, identity pipeline.Identity, snapshotName string) error {
	o.logger.Info("creating VolumeSnapshot", "namespace", pvc.Namespace, "pvc", pvc.Name, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageSnapshot, kube.Relationships{SnapshotName: snapshotName})
	snapshot := kube.BuildVolumeSnapshot(kube.VolumeSnapshotSpec{
		Name: snapshotName, Namespace: pvc.Namespace, SourcePVCName: pvc.Name,
		SnapshotClass: settings.SnapshotClass, Metadata: metadata,
	})

	if err := o.kubeClient.CreateOrValidateSnapshot(ctx, snapshot); err != nil {
		return fmt.Errorf("create VolumeSnapshot %s: %w", snapshotName, err)
	}
	return nil
}

func (o *Orchestrator) waitForSnapshotReady(ctx context.Context, namespace, snapshotName string) error {
	o.logger.Info("waiting for VolumeSnapshot to become ready", "namespace", namespace, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	return o.kubeClient.WaitForSnapshotReady(ctx, namespace, snapshotName, 5*time.Second)
}

func (o *Orchestrator) createClonePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName string) error {
	o.logger.Info("creating clone PVC from snapshot", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "clone", cloneName, "snapshot", snapshotName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageClone, kube.Relationships{SnapshotName: snapshotName, ClonePVCName: cloneName})
	clonePVC, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: cloneName, SourcePVC: sourcePVC, Purpose: kube.DerivedPVCClone,
		SnapshotName: snapshotName, Metadata: metadata,
	})
	if err != nil {
		return fmt.Errorf("build clone PVC %s: %w", cloneName, err)
	}

	if err := o.kubeClient.CreateOrValidatePVC(ctx, clonePVC); err != nil {
		return fmt.Errorf("create clone PVC %s: %w", cloneName, err)
	}
	return nil
}

func (o *Orchestrator) waitForPVCBound(ctx context.Context, namespace, pvcName string) error {
	o.logger.Info("waiting for clone PVC to bind", "namespace", namespace, "clonePVC", pvcName)
	if o.config.DryRun {
		return nil
	}

	return o.kubeClient.WaitForPVCBound(ctx, namespace, pvcName, 5*time.Second)
}

func (o *Orchestrator) createVerificationRestorePVC(ctx context.Context, sourcePVC *corev1.PersistentVolumeClaim, identity pipeline.Identity, snapshotName, cloneName, resticSnapshotID, restorePVCName string) error {
	o.logger.Info("creating verification restore PVC", "namespace", sourcePVC.Namespace, "pvc", sourcePVC.Name, "restorePVC", restorePVCName)
	if o.config.DryRun {
		return nil
	}

	metadata := o.metadataFor(identity, pipeline.StageVerificationVolume, kube.Relationships{
		SnapshotName:     snapshotName,
		ClonePVCName:     cloneName,
		RestorePVCName:   restorePVCName,
		ResticSnapshotID: resticSnapshotID,
	})
	restorePVC, err := kube.BuildDerivedPVC(kube.DerivedPVCSpec{
		Name: restorePVCName, SourcePVC: sourcePVC, Purpose: kube.DerivedPVCVerificationTarget,
		Metadata: metadata,
	})
	if err != nil {
		return fmt.Errorf("build verification restore PVC %s: %w", restorePVCName, err)
	}

	if err := o.kubeClient.CreateOrValidatePVC(ctx, restorePVC); err != nil {
		return fmt.Errorf("create verification restore PVC %s: %w", restorePVCName, err)
	}
	return nil
}

func (o *Orchestrator) ensureNFSVolumesForNamespaces(ctx context.Context, targetNamespaces []string) (map[string]string, error) {
	nfsPvcMap := make(map[string]string)
	if o.config.DryRun {
		for _, ns := range targetNamespaces {
			nfsPvcMap[ns] = kube.NFSClaimName
		}
		return nfsPvcMap, nil
	}

	for _, ns := range targetNamespaces {
		pvName := kube.NFSPVName(ns)
		pvcName := kube.NFSClaimName
		spec := o.nfsInfrastructureSpec(ns)

		o.logger.Info("ensuring static NFS PV and PVC", "namespace", ns, "pv", pvName, "pvc", pvcName, "server", spec.Server, "share", spec.Share)

		pv, pvc, err := kube.BuildNFSResources(spec)
		if err != nil {
			return nil, fmt.Errorf("build static NFS PV/PVC for namespace %s: %w", ns, err)
		}

		if err := o.kubeClient.EnsureNFSResources(ctx, pv, pvc); err != nil {
			return nil, fmt.Errorf("ensure static NFS PV/PVC for namespace %s: %w", ns, err)
		}

		nfsPvcMap[ns] = pvcName
	}

	return nfsPvcMap, nil
}

func (o *Orchestrator) nfsInfrastructureSpec(namespace string) kube.NFSInfrastructureSpec {
	sharePath := o.config.NFSPath
	if o.config.NFSSubpath != "" {
		sharePath = strings.TrimSuffix(sharePath, "/") + "/" + strings.TrimPrefix(o.config.NFSSubpath, "/")
	}
	return kube.NFSInfrastructureSpec{
		Namespace: namespace,
		Server:    o.config.NFSServer,
		Share:     sharePath,
		CSIDriver: o.config.NFSCSIDriver,
	}
}

func (o *Orchestrator) ensureRunnerCredentialsForNamespaces(ctx context.Context, targetNamespaces []string, password string) error {
	if o.config.DryRun {
		return nil
	}
	for _, namespace := range targetNamespaces {
		secret, err := kube.BuildRunnerCredentialSecret(namespace, password)
		if err != nil {
			return err
		}
		if err := o.kubeClient.EnsureRunnerCredentialSecret(ctx, secret); err != nil {
			return err
		}
	}
	return nil
}

func (o *Orchestrator) cleanupAllNFSVolumes(ctx context.Context, targetNamespaces []string) error {
	o.logger.Info("cleaning up static NFS PVs and PVCs across target namespaces", "namespaces", targetNamespaces)
	if o.config.DryRun {
		return nil
	}

	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	var cleanupErrs error
	for _, ns := range targetNamespaces {
		if o.config.NFSPath == "" {
			cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf(
				"preserve static NFS PV/PVC for namespace %s because cleanup configuration is insufficient: --nfs-path is required for NFS cleanup validation",
				ns,
			))
			continue
		}
		pv, pvc, err := kube.BuildNFSResources(o.nfsInfrastructureSpec(ns))
		if err != nil {
			cleanupErrs = errors.Join(cleanupErrs, fmt.Errorf(
				"preserve static NFS PV/PVC for namespace %s because cleanup configuration is insufficient: %w",
				ns,
				err,
			))
			continue
		}
		activePod, err := o.kubeClient.CleanupNFSResources(cleanupCtx, pv, pvc)
		if err != nil {
			cleanupErrs = errors.Join(cleanupErrs, err)
			continue
		}
		if activePod != "" {
			o.logger.Warn("preserving static NFS PVC and PV because an active pod mounts it", "namespace", ns, "pvc", pvc.Name, "pod", activePod)
		}
	}

	return cleanupErrs
}

func (o *Orchestrator) cleanupAllManagedResources(ctx context.Context) error {
	o.logger.Info("cleaning up all orchestrator-managed resources across cluster", "labelSelector", managedByLabel+"="+managedByValue)
	if o.config.DryRun {
		return nil
	}

	timeout := o.config.CleanupTimeout
	if timeout <= 0 {
		timeout = config.DefaultCleanupTimeout
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	targetNamespaces, err := o.listTargetNamespaces(cleanupCtx)
	if err != nil {
		return fmt.Errorf("list target namespaces for managed resource cleanup: %w", err)
	}

	selector := managedByLabel + "=" + managedByValue
	ownership := kube.ManagedOwnership()
	plan, err := o.inventoryManagedCleanup(cleanupCtx, targetNamespaces, selector)
	if err != nil {
		return o.managedCleanupError(cleanupCtx, timeout, fmt.Errorf("preflight managed cleanup inventory: %w", err))
	}

	preflightErr, nfsPreflightErr := o.preflightManagedCleanup(cleanupCtx, &plan, ownership)
	if preflightErr != nil {
		return o.managedCleanupError(cleanupCtx, timeout, errors.Join(preflightErr, nfsPreflightErr))
	}

	phases := []struct {
		name    string
		actions []managedCleanupAction
	}{
		{name: "runner Job and Pod", actions: o.runnerCleanupActions(plan, ownership)},
		{name: "derived PVC", actions: o.pvcCleanupActions(plan, ownership)},
		{name: "VolumeSnapshot", actions: o.snapshotCleanupActions(plan, ownership)},
		{name: "non-NFS PV", actions: o.pvCleanupActions(plan, ownership)},
		{name: "runner credential", actions: o.credentialCleanupActions(plan)},
		{name: "NFS infrastructure", actions: o.nfsCleanupActions(plan)},
	}
	for _, phase := range phases {
		if phase.name == "NFS infrastructure" && nfsPreflightErr != nil {
			return o.managedCleanupError(cleanupCtx, timeout, nfsPreflightErr)
		}
		if err := runManagedCleanupPhase(cleanupCtx, phase.name, phase.actions); err != nil {
			return o.managedCleanupError(cleanupCtx, timeout, errors.Join(nfsPreflightErr, err))
		}
	}
	return nil
}

type managedCleanupRef struct {
	namespace string
	name      string
	object    metav1.Object
}

type managedNFSCleanupPair struct {
	pv  *corev1.PersistentVolume
	pvc *corev1.PersistentVolumeClaim
}

type managedCleanupPlan struct {
	jobs                 []managedCleanupRef
	pvcs                 []managedCleanupRef
	snapshots            []managedCleanupRef
	pvs                  []managedCleanupRef
	credentialNamespaces []string
	nfsPairs             []managedNFSCleanupPair
}

type managedCleanupAction struct {
	description string
	run         func(context.Context) error
}

// inventoryManagedCleanup completes every broad list before any mutation so a
// list failure cannot be mistaken for an empty, safe cleanup scope.
func (o *Orchestrator) inventoryManagedCleanup(ctx context.Context, targetNamespaces []string, selector string) (managedCleanupPlan, error) {
	plan := managedCleanupPlan{credentialNamespaces: append([]string(nil), targetNamespaces...)}
	var inventoryErrs error
	for _, ns := range targetNamespaces {
		jobs, listErr := o.kubeClient.ListJobs(ctx, ns, selector)
		if listErr != nil {
			inventoryErrs = errors.Join(inventoryErrs, fmt.Errorf("list managed Jobs in %s: %w", ns, listErr))
		} else {
			for _, job := range jobs.Items {
				plan.jobs = append(plan.jobs, managedCleanupRef{namespace: ns, name: job.Name, object: job.DeepCopy()})
			}
		}

		pvcs, pvcListErr := o.kubeClient.ListPVCs(ctx, ns, selector)
		if pvcListErr != nil {
			inventoryErrs = errors.Join(inventoryErrs, fmt.Errorf("list managed PVCs in %s: %w", ns, pvcListErr))
		} else {
			for _, pvc := range pvcs.Items {
				if pvc.Labels[stageLabel] != string(pipeline.StageNFS) {
					plan.pvcs = append(plan.pvcs, managedCleanupRef{namespace: ns, name: pvc.Name, object: pvc.DeepCopy()})
				}
			}
		}

		snapshots, snapListErr := o.kubeClient.ListSnapshots(ctx, ns, selector)
		if snapListErr != nil {
			inventoryErrs = errors.Join(inventoryErrs, fmt.Errorf("list managed VolumeSnapshots in %s: %w", ns, snapListErr))
		} else {
			for _, snapshot := range snapshots {
				plan.snapshots = append(plan.snapshots, managedCleanupRef{namespace: ns, name: snapshot.Name, object: &metav1.ObjectMeta{
					Name: snapshot.Name, Namespace: ns, Labels: snapshot.Labels, Annotations: snapshot.Annotations,
				}})
			}
		}
	}

	pvs, pvListErr := o.kubeClient.ListPVs(ctx, selector)
	if pvListErr != nil {
		inventoryErrs = errors.Join(inventoryErrs, fmt.Errorf("list managed PVs: %w", pvListErr))
	} else {
		for _, pv := range pvs.Items {
			if pv.Labels[stageLabel] != string(pipeline.StageNFS) {
				plan.pvs = append(plan.pvs, managedCleanupRef{name: pv.Name, object: pv.DeepCopy()})
			}
		}
	}
	sort.Slice(plan.jobs, func(i, j int) bool { return refLess(plan.jobs[i], plan.jobs[j]) })
	sort.Slice(plan.pvcs, func(i, j int) bool { return refLess(plan.pvcs[i], plan.pvcs[j]) })
	sort.Slice(plan.snapshots, func(i, j int) bool { return refLess(plan.snapshots[i], plan.snapshots[j]) })
	sort.Slice(plan.pvs, func(i, j int) bool { return plan.pvs[i].name < plan.pvs[j].name })
	return plan, inventoryErrs
}

func refLess(left, right managedCleanupRef) bool {
	if left.namespace == right.namespace {
		return left.name < right.name
	}
	return left.namespace < right.namespace
}

func (o *Orchestrator) preflightManagedCleanup(ctx context.Context, plan *managedCleanupPlan, ownership kube.Ownership) (error, error) {
	var preflightErrs error
	for _, job := range plan.jobs {
		if err := o.kubeClient.PreflightJobDeletion(ctx, job.namespace, job.name, ownership); err != nil {
			preflightErrs = errors.Join(preflightErrs, fmt.Errorf("preflight managed Job %s/%s: %w", job.namespace, job.name, err))
		}
	}
	for _, pvc := range plan.pvcs {
		if err := kube.ValidateOwnership(pvc.object, ownership); err != nil {
			preflightErrs = errors.Join(preflightErrs, fmt.Errorf("preflight managed PVC %s/%s: %w", pvc.namespace, pvc.name, err))
		}
	}
	for _, snapshot := range plan.snapshots {
		if err := kube.ValidateOwnership(snapshot.object, ownership); err != nil {
			preflightErrs = errors.Join(preflightErrs, fmt.Errorf("preflight managed VolumeSnapshot %s/%s: %w", snapshot.namespace, snapshot.name, err))
		}
	}
	for _, pv := range plan.pvs {
		if err := kube.ValidateOwnership(pv.object, ownership); err != nil {
			preflightErrs = errors.Join(preflightErrs, fmt.Errorf("preflight managed PV %s: %w", pv.name, err))
		}
	}
	for _, namespace := range plan.credentialNamespaces {
		if err := o.kubeClient.PreflightRunnerCredentialSecretDeletion(ctx, namespace); err != nil {
			preflightErrs = errors.Join(preflightErrs, err)
		}
	}

	var nfsPreflightErrs error
	for _, namespace := range plan.credentialNamespaces {
		if o.config.NFSPath == "" {
			nfsPreflightErrs = errors.Join(nfsPreflightErrs, fmt.Errorf(
				"preserve static NFS PV/PVC for namespace %s because cleanup configuration is insufficient: --nfs-path is required for NFS cleanup validation",
				namespace,
			))
			continue
		}
		pv, pvc, err := kube.BuildNFSResources(o.nfsInfrastructureSpec(namespace))
		if err != nil {
			nfsPreflightErrs = errors.Join(nfsPreflightErrs, fmt.Errorf("preserve static NFS PV/PVC for namespace %s because cleanup configuration is insufficient: %w", namespace, err))
			continue
		}
		activePod, err := o.kubeClient.PreflightNFSResourceCleanup(ctx, pv, pvc)
		if err != nil {
			nfsPreflightErrs = errors.Join(nfsPreflightErrs, err)
			continue
		}
		if activePod != "" {
			o.logger.Info("NFS cleanup preflight found an active mount; final NFS phase will revalidate after runner cleanup", "namespace", namespace, "pvc", pvc.Name, "pod", activePod)
		}
		plan.nfsPairs = append(plan.nfsPairs, managedNFSCleanupPair{pv: pv, pvc: pvc})
	}
	return preflightErrs, nfsPreflightErrs
}

func (o *Orchestrator) runnerCleanupActions(plan managedCleanupPlan, ownership kube.Ownership) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.jobs))
	for _, ref := range plan.jobs {
		ref := ref
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed Job %s/%s and its owned Pod", ref.namespace, ref.name), run: func(ctx context.Context) error {
			o.logger.Info("deleting managed Job", "namespace", ref.namespace, "job", ref.name)
			return o.kubeClient.DeleteJobAndPods(ctx, ref.namespace, ref.name, ownership)
		}})
	}
	return actions
}

func (o *Orchestrator) pvcCleanupActions(plan managedCleanupPlan, ownership kube.Ownership) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.pvcs))
	for _, ref := range plan.pvcs {
		ref := ref
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed PVC %s/%s", ref.namespace, ref.name), run: func(ctx context.Context) error {
			o.logger.Info("deleting managed PVC", "namespace", ref.namespace, "pvc", ref.name)
			return o.kubeClient.DeletePVC(ctx, ref.namespace, ref.name, ownership, false)
		}})
	}
	return actions
}

func (o *Orchestrator) snapshotCleanupActions(plan managedCleanupPlan, ownership kube.Ownership) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.snapshots))
	for _, ref := range plan.snapshots {
		ref := ref
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed VolumeSnapshot %s/%s", ref.namespace, ref.name), run: func(ctx context.Context) error {
			o.logger.Info("deleting managed VolumeSnapshot", "namespace", ref.namespace, "snapshot", ref.name)
			return o.kubeClient.DeleteSnapshot(ctx, ref.namespace, ref.name, ownership, false)
		}})
	}
	return actions
}

func (o *Orchestrator) pvCleanupActions(plan managedCleanupPlan, ownership kube.Ownership) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.pvs))
	for _, ref := range plan.pvs {
		name := ref.name
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed PV %s", name), run: func(ctx context.Context) error {
			o.logger.Info("deleting managed PV", "pv", name)
			return o.kubeClient.DeletePV(ctx, name, ownership, false)
		}})
	}
	return actions
}

func (o *Orchestrator) credentialCleanupActions(plan managedCleanupPlan) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.credentialNamespaces))
	for _, namespace := range plan.credentialNamespaces {
		namespace := namespace
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed runner credential Secret %s/%s", namespace, kube.RunnerCredentialSecretName), run: func(ctx context.Context) error {
			o.logger.Info("deleting managed runner credential Secret", "namespace", namespace, "secret", kube.RunnerCredentialSecretName)
			return o.kubeClient.DeleteRunnerCredentialSecret(ctx, namespace)
		}})
	}
	return actions
}

func (o *Orchestrator) nfsCleanupActions(plan managedCleanupPlan) []managedCleanupAction {
	actions := make([]managedCleanupAction, 0, len(plan.nfsPairs))
	for _, pair := range plan.nfsPairs {
		pair := pair
		actions = append(actions, managedCleanupAction{description: fmt.Sprintf("delete managed NFS pair %s and %s/%s", pair.pv.Name, pair.pvc.Namespace, pair.pvc.Name), run: func(ctx context.Context) error {
			activePod, err := o.kubeClient.CleanupNFSResources(ctx, pair.pv, pair.pvc)
			if activePod != "" {
				o.logger.Warn("preserving static NFS PVC and PV because an active pod mounts it", "namespace", pair.pvc.Namespace, "pvc", pair.pvc.Name, "pod", activePod)
			}
			return err
		}})
	}
	return actions
}

func runManagedCleanupPhase(ctx context.Context, name string, actions []managedCleanupAction) error {
	var phaseErrs error
	for _, action := range actions {
		if err := ctx.Err(); err != nil {
			phaseErrs = errors.Join(phaseErrs, fmt.Errorf("preserve resource because %s was not attempted after cleanup context ended: %w", action.description, err))
			continue
		}
		if err := action.run(ctx); err != nil {
			phaseErrs = errors.Join(phaseErrs, fmt.Errorf("%s: %w", action.description, err))
		}
	}
	if phaseErrs != nil {
		return fmt.Errorf("%s cleanup phase failed; later cleanup phases were preserved: %w", name, phaseErrs)
	}
	return nil
}

func (o *Orchestrator) managedCleanupError(ctx context.Context, timeout time.Duration, err error) error {
	switch ctx.Err() {
	case context.DeadlineExceeded:
		return fmt.Errorf("explicit managed-resource cleanup exceeded its %s deadline; resources not proven safe remain untouched or inspectable: %w", timeout, err)
	case context.Canceled:
		return fmt.Errorf("explicit managed-resource cleanup was canceled; resources not proven safe remain untouched or inspectable: %w", err)
	default:
		return err
	}
}

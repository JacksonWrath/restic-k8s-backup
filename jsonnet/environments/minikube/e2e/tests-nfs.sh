#!/usr/bin/env bash

run_nfs_cleanup_validation() {
  local compatible_cleanup_pod="r8-compatible-cleanup"
  local incompatible_cleanup_pod="r8-incompatible-cleanup"

  log "Running configuration-aware NFS cleanup validation"
  kubectl delete pod -n "${namespace}" "${compatible_cleanup_pod}" "${incompatible_cleanup_pod}" --ignore-not-found --now

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${compatible_cleanup_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --cleanup-managed-resources
        - --namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
EOF
  if ! wait_for_pod_phase "${compatible_cleanup_pod}" Succeeded "${namespace}"; then
    printf 'Explicit cleanup did not remove the compatible managed NFS pair.\n' >&2
    return 1
  fi
  if kubectl get pvc -n "${namespace}" backup-nfs-pvc >/dev/null 2>&1 ||
    kubectl get pv backup-nfs-pv-default >/dev/null 2>&1; then
    printf 'Compatible managed NFS resources remain after explicit cleanup.\n' >&2
    return 1
  fi

  kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolume
metadata:
  name: backup-nfs-pv-default
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/orchestrated-by: restic-backup-orchestrator
    backup.restic.io/stage: nfs
    backup.restic.io/nfs-pv-name: backup-nfs-pv-default
    backup.restic.io/nfs-pvc-name: backup-nfs-pvc
spec:
  capacity:
    storage: 100Ti
  accessModes:
    - ReadWriteMany
  persistentVolumeReclaimPolicy: Retain
  storageClassName: manual
  volumeMode: Filesystem
  claimRef:
    namespace: ${namespace}
    name: backup-nfs-pvc
  hostPath:
    path: /tmp/restic-nfs-incompatible
    type: DirectoryOrCreate
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: backup-nfs-pvc
  namespace: ${namespace}
  labels:
    backup.restic.io/managed-by: restic-backup-orchestrator
    backup.restic.io/orchestrated-by: restic-backup-orchestrator
    backup.restic.io/stage: nfs
    backup.restic.io/nfs-pv-name: backup-nfs-pv-default
    backup.restic.io/nfs-pvc-name: backup-nfs-pvc
spec:
  accessModes:
    - ReadWriteMany
  resources:
    requests:
      storage: 100Ti
  storageClassName: manual
  volumeMode: Filesystem
  volumeName: backup-nfs-pv-default
EOF

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${incompatible_cleanup_pod}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --cleanup-managed-resources
        - --namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
EOF
  if ! wait_for_pod_phase "${incompatible_cleanup_pod}" Failed "${namespace}"; then
    printf 'Explicit cleanup did not reject the incompatible managed NFS pair.\n' >&2
    return 1
  fi
  local incompatible_logs
  incompatible_logs="$(kubectl logs -n "${namespace}" "pod/${incompatible_cleanup_pod}")"
  printf '%s\n' "${incompatible_logs}"
  if ! grep -q 'incompatible immutable configuration and was left untouched' <<<"${incompatible_logs}"; then
    printf 'Incompatible NFS cleanup failure was not actionable.\n' >&2
    return 1
  fi
  kubectl get pvc -n "${namespace}" backup-nfs-pvc >/dev/null
  kubectl get pv backup-nfs-pv-default >/dev/null

  kubectl delete pod -n "${namespace}" "${compatible_cleanup_pod}" "${incompatible_cleanup_pod}" --ignore-not-found --now
  kubectl delete pvc -n "${namespace}" backup-nfs-pvc --ignore-not-found
  kubectl delete pv backup-nfs-pv-default --ignore-not-found
  log "Configuration-aware NFS cleanup validation passed"
}

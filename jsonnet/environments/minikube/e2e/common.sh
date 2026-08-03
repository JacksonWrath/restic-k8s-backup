#!/usr/bin/env bash

log() {
  printf '\n[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$1" >&2
    exit 1
  fi
}

validate_toggle() {
  local name="$1"
  local value="$2"
  if [[ "${value}" != "0" && "${value}" != "1" ]]; then
    printf '%s must be 0 or 1, got: %s\n' "${name}" "${value}" >&2
    exit 1
  fi
}

new_workload_name() {
  local suffix="$1"
  printf '%s-%s-%s-%s\n' "${job_prefix}" "${suffix}" "$(date '+%Y%m%d%H%M%S')" "${RANDOM}"
}

wait_for_jsonpath() {
  local description="$1"
  local jsonpath="$2"
  local expected="$3"
  local timeout_seconds="${4:-180}"
  local interval_seconds=5
  local elapsed=0

  while true; do
    local current
    current="$(kubectl get ${description} -o "jsonpath=${jsonpath}" 2>/dev/null || true)"
    if [[ "${current}" == "${expected}" ]]; then
      return 0
    fi

    if (( elapsed >= timeout_seconds )); then
      printf 'Timed out waiting for %s to reach %s (last value: %s)\n' "${description}" "${expected}" "${current}" >&2
      return 1
    fi

    sleep "${interval_seconds}"
    elapsed=$((elapsed + interval_seconds))
  done
}

wait_for_job_pod() {
  local job_name="$1"
  local timeout_seconds="${2:-180}"
  local target_namespace="${3:-${namespace}}"
  local interval_seconds=3
  local elapsed=0

  while true; do
    if kubectl get pods -n "${target_namespace}" -l "job-name=${job_name}" -o name | grep -q .; then
      return 0
    fi

    if (( elapsed >= timeout_seconds )); then
      printf 'Timed out waiting for pod from job %s in namespace %s\n' "${job_name}" "${target_namespace}" >&2
      return 1
    fi

    sleep "${interval_seconds}"
    elapsed=$((elapsed + interval_seconds))
  done
}

start_job_log_stream() {
  local job_name="$1"
  local target_namespace="${2:-${namespace}}"

  (
    if ! wait_for_job_pod "${job_name}" 300 "${target_namespace}"; then
      exit 0
    fi

    printf '\n===== Live logs: %s/job/%s =====\n' "${target_namespace}" "${job_name}" >&2
    kubectl logs -n "${target_namespace}" -f "job/${job_name}" --all-containers=true >&2 || true
  ) &

  printf '%s\n' "$!"
}

stop_job_log_stream() {
  local stream_pid="${1:-}"
  if [[ -z "${stream_pid}" ]]; then
    return
  fi

  kill "${stream_pid}" >/dev/null 2>&1 || true
  wait "${stream_pid}" >/dev/null 2>&1 || true
}

dump_job_debug() {
  local job_name="$1"
  local target_namespace="${2:-${namespace}}"

  printf '\n===== Debug: %s/job/%s =====\n' "${target_namespace}" "${job_name}" >&2
  kubectl get job -n "${target_namespace}" "${job_name}" -o wide >&2 || true
  kubectl describe job -n "${target_namespace}" "${job_name}" >&2 || true

  local pods
  pods="$(kubectl get pods -n "${target_namespace}" -l "job-name=${job_name}" -o name 2>/dev/null || true)"
  if [[ -z "${pods}" ]]; then
    printf 'No pods found for job/%s\n' "${job_name}" >&2
    return
  fi

  while IFS= read -r pod_ref; do
    [[ -z "${pod_ref}" ]] && continue
    printf '\n----- %s -----\n' "${pod_ref}" >&2
    kubectl get -n "${target_namespace}" "${pod_ref}" -o wide >&2 || true
    kubectl describe -n "${target_namespace}" "${pod_ref}" >&2 || true
    kubectl logs -n "${target_namespace}" "${pod_ref}" --all-containers=true >&2 || true
    kubectl logs -n "${target_namespace}" "${pod_ref}" --all-containers=true --previous >&2 || true
  done <<<"${pods}"
}

dump_labelled_resource_debug() {
  local kind="$1"
  local selector="$2"
  local target_namespace="${3:-${namespace}}"

  printf '\n===== Debug: %s/%s selector=%s =====\n' "${target_namespace}" "${kind}" "${selector}" >&2
  kubectl get "${kind}" -n "${target_namespace}" -l "${selector}" -o wide >&2 || true
}

wait_for_job_condition() {
  local job_name="$1"
  local condition="$2"
  local timeout="${3:-${job_timeout}}"
  local target_namespace="${4:-${namespace}}"
  local stream_pid=""

  stream_pid="$(start_job_log_stream "${job_name}" "${target_namespace}")"

  if ! kubectl wait -n "${target_namespace}" --for="condition=${condition}" --timeout="${timeout}" "job/${job_name}"; then
    stop_job_log_stream "${stream_pid}"
    printf 'Timed out waiting for %s/job/%s condition=%s\n' "${target_namespace}" "${job_name}" "${condition}" >&2
    dump_job_debug "${job_name}" "${target_namespace}"
    return 1
  fi

  stop_job_log_stream "${stream_pid}"
}

wait_for_pod_phase() {
  local pod_name="$1"
  local phase="$2"
  local target_namespace="$3"
  local timeout="${4:-${job_timeout}}"

  if ! kubectl wait -n "${target_namespace}" --for="jsonpath={.status.phase}=${phase}" --timeout="${timeout}" "pod/${pod_name}"; then
    kubectl describe pod -n "${target_namespace}" "${pod_name}" >&2 || true
    kubectl logs -n "${target_namespace}" "pod/${pod_name}" --all-containers=true >&2 || true
    return 1
  fi
}

apply_tanka() {
  local force_verification_failure="$1"
  local restore_only="$2"

  tk apply "${script_dir}" \
    --ext-str imageTag="${image_tag}" \
    --ext-str restoreVerificationInterval="${restore_verification_interval}" \
    --ext-str forceVerificationFailure="${force_verification_failure}" \
    --ext-str restoreOnly="${restore_only}" \
    --auto-approve=always
}

apply_orchestrator_pod() {
  local pod_name="$1"
  local target_namespace="$2"
  local restic_image="$3"
  local max_concurrent_jobs="$4"
  local pending_timeout="${5:-}"
  local pending_timeout_env=""

  if [[ -n "${pending_timeout}" ]]; then
    pending_timeout_env="
        - name: RUNNER_PENDING_TIMEOUT_TEST
          value: ${pending_timeout}"
  fi

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${pod_name}
  namespace: ${target_namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --namespace=${target_namespace}
        - --restic-secret-namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
        - --default-snapshot-class=csi-hostpath-snapclass
        - --restic-secret-name=restic-repo-passwords
        - --restic-secret-key=default-password
        - --restic-image=${restic_image}
        - --cluster-name=minikube
        - --max-concurrent-jobs=${max_concurrent_jobs}
      env:
        - name: JOB_NAME
          value: ${pod_name}
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
        - name: RESTORE_VERIFICATION_INTERVAL
          value: ${restore_verification_interval}${pending_timeout_env}
EOF
}

apply_retention_maintenance_pod() {
  local pod_name="$1"
  local target_namespace="$2"
  local target_pvc="$3"

  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${pod_name}
  namespace: ${target_namespace}
spec:
  restartPolicy: Never
  serviceAccountName: backup-orchestrator
  containers:
    - name: backup-orchestrator
      image: ${image_ref}
      imagePullPolicy: IfNotPresent
      args:
        - --namespace=${target_namespace}
        - --run-retention-maintenance=${target_namespace}/${target_pvc}
        - --restic-secret-namespace=${namespace}
        - --nfs-server=127.0.0.1
        - --nfs-path=/tmp/restic-nfs-test
        - --nfs-csi-driver=hostPath
        - --restic-secret-name=restic-repo-passwords
        - --restic-secret-key=default-password
        - --restic-image=${image_ref}
        - --repository-scope=minikube
        - --max-concurrent-jobs=1
      env:
        - name: JOB_NAME
          value: ${pod_name}
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
EOF
}

prepare_isolated_namespace() {
  local target_namespace="$1"
  local binding_name="backup-orchestrator-${target_namespace}"

  kubectl create namespace "${target_namespace}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -f - <<EOF
apiVersion: v1
kind: ServiceAccount
metadata:
  name: backup-orchestrator
  namespace: ${target_namespace}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: ${binding_name}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: backup-orchestrator-role
subjects:
  - kind: ServiceAccount
    name: backup-orchestrator
    namespace: ${target_namespace}
EOF
}

run_parallel_tests() {
  local output_dir
  output_dir="$(mktemp -d "${TMPDIR:-/tmp}/restic-e2e-parallel.XXXXXX")"
  local names=()
  local pids=()
  local logs=()
  local spec name function_name log_file

  for spec in "$@"; do
    name="${spec%%:*}"
    function_name="${spec#*:}"
    log_file="${output_dir}/${#pids[@]}.log"
    names+=("${name}")
    logs+=("${log_file}")
    log "Starting parallel test: ${name}"
    ("${function_name}") >"${log_file}" 2>&1 &
    pids+=("$!")
  done

  local failed=0
  local index status
  for index in "${!pids[@]}"; do
    status=0
    wait "${pids[${index}]}" || status=$?
    printf '\n===== Parallel test output: %s =====\n' "${names[${index}]}"
    sed -n '1,$p' "${logs[${index}]}"
    if (( status != 0 )); then
      printf 'Parallel test failed: %s (exit %s)\n' "${names[${index}]}" "${status}" >&2
      failed=1
    else
      log "Parallel test passed: ${names[${index}]}"
    fi
  done

  rm -rf "${output_dir}"
  if (( failed != 0 )); then
    return 1
  fi
}

#!/usr/bin/env bash

set -euo pipefail

e2e_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/e2e" && pwd)"

# shellcheck source=e2e/config.sh
source "${e2e_dir}/config.sh"
# shellcheck source=e2e/common.sh
source "${e2e_dir}/common.sh"
# shellcheck source=e2e/cluster.sh
source "${e2e_dir}/cluster.sh"
# shellcheck source=e2e/tests-core.sh
source "${e2e_dir}/tests-core.sh"
# shellcheck source=e2e/tests-restore.sh
source "${e2e_dir}/tests-restore.sh"
# shellcheck source=e2e/tests-nfs.sh
source "${e2e_dir}/tests-nfs.sh"
# shellcheck source=e2e/suite.sh
source "${e2e_dir}/suite.sh"

main "$@"

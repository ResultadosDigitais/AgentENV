#!/usr/bin/env bash
# Static check for the build-time dependency reserve (OPSAI-6696).
#
# The Cloud Build config is only executed when the release owner submits it, so
# this suite asserts its structure without running anything: the destination
# repository, the linux/amd64 platform, the three staged files, the lock
# reference and the absence of any multi-architecture switch.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
config="${repo_root}/deploy/cloudbuild/agentenv-build-deps.cloudbuild.yaml"
dockerfile="${repo_root}/deploy/cloudbuild/Dockerfile.build-deps"

failures=0
fail() {
    echo "FAIL: $*" >&2
    failures=1
}

if [[ ! -f "$config" ]]; then
    echo "error: missing $config" >&2
    exit 1
fi
if [[ ! -f "$dockerfile" ]]; then
    echo "error: missing $dockerfile" >&2
    exit 1
fi

# Structural YAML sanity: no tabs in indentation, expected top-level keys.
if grep -n $'\t' "$config" >/dev/null; then
    fail "$config contains tabs; Cloud Build YAML needs spaces"
fi
for key in substitutions steps; do
    if ! grep -Eq "^${key}:$" "$config"; then
        fail "$config has no top-level ${key}: key"
    fi
done

step_block() {
    awk -v id="$1" '
        $0 ~ "^[[:space:]]*- id: " id "[[:space:]]*$" { inside = 1; print; next }
        inside && /^[[:space:]]*- id: / { exit }
        inside { print }
    ' "$config"
}

# Destination repository and tag are pinned.
grep -Eq '^[[:space:]]+_IMAGE:[[:space:]]+us-central1-docker\.pkg\.dev/rd-sre-stg-01/agentenv/agentenv-build-deps$' "$config" ||
    fail "_IMAGE does not name the rd-sre-stg-01/agentenv reserve repository"
grep -Eq '^[[:space:]]+_TAG:[[:space:]]+v0\.4\.46-1\.15\.1-patch-v1$' "$config" ||
    fail "_TAG does not match the pinned release"

# The config is the one authorized downloader, and it runs the staging script.
grep -Fq 'scripts/deps/stage_build_deps.sh' "$config" ||
    fail "the staging script is not invoked"
grep -Fq 'config/build_deps.lock.toml' "$config" ||
    fail "the lock file is not referenced"

# Single-architecture reserve build: linux/amd64, no multi-architecture switch.
# Scoped to the reserve image build step so the rootfs mirror step, which pulls
# an upstream image by digest, is not judged by this rule.
build_step="$(step_block build)"
if [[ -z "$build_step" ]]; then
    fail "the config has no build step"
fi
if ! printf '%s\n' "$build_step" | grep -Fq -- '--platform linux/amd64'; then
    fail "the image build does not pin --platform linux/amd64"
fi
if ! printf '%s\n' "$build_step" | grep -Fq 'deploy/cloudbuild/Dockerfile.build-deps'; then
    fail "the image build does not use deploy/cloudbuild/Dockerfile.build-deps"
fi
if printf '%s\n' "$build_step" | grep -Eqi 'arm64|aarch64|TARGETARCH|buildx|--manifest|multi-arch'; then
    fail "the reserve build step has a multi-architecture switch; the reserve is amd64 only"
fi

# --- Integration-test rootfs mirror (GHCR rate-limit follow-up). The mirror
# step pulls the pinned upstream image once and publishes it to the private
# Artifact Registry repository; agentenv-tests pulls the digest from there.
grep -Eq '^[[:space:]]+_TEST_ROOTFS_IMAGE:[[:space:]]+us-central1-docker\.pkg\.dev/rd-sre-stg-01/agentenv/agentenv-test-rootfs$' "$config" ||
    fail "_TEST_ROOTFS_IMAGE does not name the rd-sre-stg-01/agentenv test rootfs repository"
grep -Eq '^[[:space:]]+_TEST_ROOTFS_SOURCE:[[:space:]]+[a-z0-9./_-]+@sha256:[0-9a-f]{64}$' "$config" ||
    fail "_TEST_ROOTFS_SOURCE is not pinned as repo@sha256:<64 hex>"
grep -Eq '^[[:space:]]+_ROOTFS_TAG:[[:space:]]+noble-[0-9a-f]{12}$' "$config" ||
    fail "_ROOTFS_TAG is not noble-<12 hex>"

mirror_step="$(step_block mirror-test-rootfs)"
if [[ -z "$mirror_step" ]]; then
    fail "the config has no mirror-test-rootfs step"
else
    # shellcheck disable=SC2016 # the literal ${_TEST_ROOTFS_*} is what the YAML must contain
    printf '%s\n' "$mirror_step" | grep -Fq 'docker pull "${_TEST_ROOTFS_SOURCE}"' ||
        fail "the mirror step does not pull the pinned test rootfs source"
    # shellcheck disable=SC2016
    printf '%s\n' "$mirror_step" | grep -Fq 'docker push "${_TEST_ROOTFS_IMAGE}:${_ROOTFS_TAG}"' ||
        fail "the mirror step does not push the tag to the Artifact Registry mirror"
fi
# shellcheck disable=SC2016
grep -Fq 'gcloud artifacts docker images describe "${_TEST_ROOTFS_IMAGE}:${_ROOTFS_TAG}"' "$config" ||
    fail "the report step does not print the published mirror digest"

# The run publishes the tag and logs the digest plus every file digest.
# shellcheck disable=SC2016 # the literal ${_IMAGE}:${_TAG} is what the YAML must contain
grep -Fq '${_IMAGE}:${_TAG}' "$config" ||
    fail "the config does not publish \${_IMAGE}:\${_TAG}"
grep -Fq 'gcloud artifacts docker images describe' "$config" ||
    fail "the config does not log the published digest"
# The format expression is quoted: `get(image_summary.digest)` is an ordinary
# word with parentheses, which bash rejects as a syntax error.
if grep -Fq -- '--format=get(image_summary.digest)' "$config"; then
    fail "the config passes --format unquoted; bash rejects the parentheses"
fi
grep -Fq -- "--format='get(image_summary.digest)'" "$config" ||
    fail "the config does not quote --format='get(image_summary.digest)'"
grep -Fq 'sha256sum' "$config" ||
    fail "the config does not log the sha256 of each staged file"
grep -Fq 'gcloud builds submit --project rd-sre-stg-01 --config deploy/cloudbuild/agentenv-build-deps.cloudbuild.yaml --substitutions _TAG=v0.4.46-1.15.1-patch-v1,_ROOTFS_TAG=noble-4c2d74092d4a,_TEST_ROOTFS_SOURCE=ghcr.io/linuxserver/baseimage-ubuntu@sha256:4c2d74092d4a5b404233a4bf567ef63f5088e4c1e9e113e71635dc3a63adc882,_TEST_ROOTFS_IMAGE=us-central1-docker.pkg.dev/rd-sre-stg-01/agentenv/agentenv-test-rootfs .' "$config" ||
    fail "the header does not carry the exact owner command on one line"

# The reserve image holds exactly the three staged artifacts.
grep -Fqx 'FROM scratch' "$dockerfile" ||
    fail "the reserve Dockerfile is not FROM scratch"
for name in grpc_health_probe firecracker vmlinux; do
    if ! grep -Fqx "COPY ${name} /${name}" "$dockerfile"; then
        fail "the reserve Dockerfile does not copy ${name} to /${name}"
    fi
done
if grep -Eqi 'arm64|aarch64|TARGETARCH' "$dockerfile"; then
    fail "the reserve Dockerfile has an arm64 switch"
fi

if (( failures != 0 )); then
    echo "verify-build-deps-cloudbuild: FAILED" >&2
    exit 1
fi
echo "verify-build-deps-cloudbuild: OK"

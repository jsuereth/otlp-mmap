# Security Policy

## Supported Versions

| Version / Branch | Status |
| :--- | :--- |
| `0.2.x` (`main`) | Supported with security fixes |
| `v1` | Archived / unsupported |

## Reporting a Vulnerability

Please report suspected security vulnerabilities privately using [GitHub Security Advisories](https://github.com/jsuereth/otlp-mmap/security/advisories/new). Do not open public GitHub issues for security bugs.

Include as much of the following as you can:

- Affected component or SDK (for example `otlp-mmap-collector`, `otlp-mmap-core`, or a specific language SDK) and version/commit
- Steps to reproduce or a minimal proof of concept
- Expected impact and any suggested mitigation

### Response & Disclosure Process

This repository is maintained on a best-effort open-source basis:

- **Initial acknowledgment**: within 5 business days
- **Triage & severity assessment**: within 10 business days
- **Coordinated disclosure**: we ask reporters to keep vulnerability details private until a fix or mitigation is released (targeting a standard 90-day disclosure window, adjustable by mutual agreement). Reporters are credited in the published advisory unless they request anonymity.

## Security Model & Deployment Hardening

OTLP-MMAP shares memory-mapped `.otlp` files between co-located application processes and `otlp-mmap-collector`. The collector treats shared memory as an untrusted input boundary: it copies frames atomically into private scratch buffers before decoding, validates alignment and bounds, enforces hard caps on in-memory tables, and opens files with `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC` and regular-file (`fstat`) checks.

On POSIX filesystems, a co-located process with write access to an active `.otlp` file can still trigger `SIGBUS` in the reader by calling `ftruncate()`. All OTLP-MMAP SDKs avoid accidental truncation by creating files via atomic `rename()`, and production deployments should isolate tenants at the container or Pod boundary.

Apply these hardening settings in production (see [`docs/configuration-and-tuning.md`](docs/configuration-and-tuning.md) and [`docs/deploying-the-collector.md`](docs/deploying-the-collector.md) for full manifests and details):

- **Isolate per Pod**: Run `otlp-mmap-collector` as a Kubernetes native sidecar (one sidecar per Pod) rather than sharing one collector across mutually untrusted workloads.
- **Non-root UID/GID & restricted directory permissions**: Run the application and collector under a dedicated non-root user/group (such as `10001:10001`) and mount the shared directory with `0750` or `0770` permissions (never `0755` or `1777`).
- **Bound shared memory**: Always set `sizeLimit` on Kubernetes `emptyDir: { medium: Memory }` or `size=` on Docker `tmpfs` mounts.
- **Drop container privileges**: Set `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]` (`cap_drop: ["ALL"]`), `automountServiceAccountToken: false`, and restrict egress with a `NetworkPolicy`.
- **Encrypt non-local downstream export**: `otlp-mmap-collector` defaults to plaintext `http://127.0.0.1:4317` for localhost and logs a warning for non-loopback `http://` endpoints. Use TLS (`https://`, or an encrypted service mesh / local gateway) when exporting OTLP or OTAP traffic across a network.

For the full trust-boundary analysis and security audit register, see [`design/THREAT_MODEL.md`](design/THREAT_MODEL.md).

## Automated Supply-Chain Security

Continuous security checks run on pushes, pull requests, and a weekly schedule (see [`.github/workflows/security-audit.yml`](.github/workflows/security-audit.yml) and [`.github/workflows/docker-build.yml`](.github/workflows/docker-build.yml)):

- **Language dependency audits**: `cargo-audit` (Rust), `govulncheck` (Go), `pip-audit` (Python), and `npm audit --audit-level=high` (Node.js).
- **Repository & container scanning**: Trivy scans the repository (vulnerabilities, secrets, and Kubernetes/Dockerfile misconfigurations) and built container images, failing on `HIGH` and `CRITICAL` findings and uploading SARIF results to GitHub Security.
- **Hardened CI/CD**: All GitHub Actions are pinned to 40-character commit SHAs with least-privilege job permissions and `persist-credentials: false`.
- **Container attestations**: Published GHCR images include BuildKit SBOM and provenance attestations (`sbom: true`, `provenance: true`).

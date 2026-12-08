# Deployment profiles for persistent listeners

Status: draft design; no implementation or test evidence claimed.

## Goal
Maintain long-lived TCP/broker connectivity while business workers scale to zero, using existing managed infrastructure or a specialized Atto listener.

## Proposed contract and work
Define deployment profiles: AWS managed SQS event source mapping; GCP Pub/Sub push; Vercel managed queue push; resident Atto listener on VM, ECS service, Kubernetes or Cloud Run worker pool; external backlog autoscaler for pull workers. Cloudflare WebSocket hibernation is a separate managed option, not arbitrary TCP. A resident listener requires at least one live replica; use two or more where availability requires it, with broker partition assignment or fenced ownership. External autoscaling may scale business workers to zero, but must not remove the only connection owner. Specify health/readiness, drain deadlines, resource limits, workload identity, TLS, private networking and cost accounting. No cloud resources are provisioned by this proposal. Validate deployment manifests and exercise idle-to-active, rolling restart and outage recovery in staging.

## Admission gate
Implementation, meaningful failure tests and documented capability limits are required before promotion.

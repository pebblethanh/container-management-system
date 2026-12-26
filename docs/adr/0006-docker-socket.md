# 0006. Who may use the Docker socket

**Context.** Access to `/var/run/docker.sock` equals root on the host. NFR-08
allows it to container-service only. But Filebeat's autodiscovery and cAdvisor,
both required by the PRD, use the socket too.

**Decision.**
- Of the CMS services only container-service mounts it. The Docker client
  library can only be imported by `internal/container/adapters/docker`, enforced
  by the linter, and an end-to-end test checks the mounts.
- Filebeat and cAdvisor, unmodified third-party images without a published
  port, mount it too. The mount is marked `:ro`, but that only protects
  the socket *file*: it does not limit what can be asked through it.
- Managed containers run with `no-new-privileges`, never `--privileged`, with
  CPU and memory limits, on a network of their own (`cms-workloads`) that does
  not contain the databases or Kafka. Mounts and capabilities cannot be asked
  for through the API.

**Consequences.** Acceptable on a developer machine. Anywhere else, put a
filtering socket proxy in front of the two agents, or leave them out: the
platform works without them (`make up-core`).

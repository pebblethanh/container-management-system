# 0010. Go 1.27

**Context.** The PRD asks for the latest stable Go; the plan had settled on 1.25.
Current releases of several dependencies need at least 1.26.

**Decision.** `go.mod` asks for Go 1.27 with a pinned toolchain. Since Go 1.21 the
`go` command downloads that toolchain by itself, so any recent Go will do.

**Consequences.** Supported releases with security fixes of both Go and the
libraries (`make sec` is clean), at the cost of a one-time download.

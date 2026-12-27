# 0011. A small web page, served by the gateway

**Context.** The PRD leaves a web UI out of the first version: the REST API,
Swagger and Grafana are the interfaces. All of them suit engineers. None shows, at
a glance, a container being created, a failed request being undone, or an uptime
target being missed.

**Decision.** The gateway serves one page at `/`. **This departs from the PRD.**

- Plain HTML, CSS and JavaScript, embedded in the gateway's binary: no framework,
  no build step, no new Go module, no extra service.
- It is an ordinary client of the public API and has no routes of its own beyond
  its files. It can do exactly what the API key allows.
- The key is typed in, kept in the tab's `sessionStorage`, and sent only as the
  `X-API-Key` header. There is no cookie, so other sites cannot act for the user.
- A content security policy allows only the gateway's own files and API. API text
  becomes text nodes, never markup.
- It polls every 2 s, and every 0.4 s while a workflow runs, only while its tab is
  visible. Uptime is asked only for containers on screen. In use this stays well
  below the limit of 20 requests per second and key (measured: at most 8).
- A crashed container's state is still `RUNNING`, meaning it should run (ADR 0009).
  The page shows it as *Down* when a probe of the last 20 s failed.
- The typeface Barlow (SIL Open Font License, 65 KB) is included, because nothing
  may be loaded from other sites.

**Consequences.**
- Whoever can run script on this origin could read the key. The policy above is
  what prevents that; Swagger UI at `/docs`, on the same origin, is embedded too
  but has no such policy.
- The API has no list of workflows, so the page shows the steps only of those that
  were started in the same tab.
- Creating users, quotas and keys stays with the API.
- Go tests check that every file is served and locked down. What the page does was
  checked in a real browser by hand-run scripts; CI does not run a browser.

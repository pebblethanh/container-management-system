# 0001. Sagas are orchestrated, not choreographed

**Context.** Creating a container touches two databases and Docker. There is no
transaction across them, so a failure half-way has to be undone step by step.
In a *choreographed* saga each service reacts to the others' events; in an
*orchestrated* one a coordinator sends commands and reads replies.

**Decision.** One orchestrator owns every workflow. A saga is a list of steps,
each a command and its undo (`internal/orchestrator/domain`). The engine is a
pure function from state and reply to new state and next command; the database
and Kafka sit around it.

**Consequences.**
- One row answers "where is my request and what went wrong"
  (`GET /v1/sagas/{id}`), and the whole flow is readable in one file.
- user-service and container-service know nothing about workflows. They carry
  out commands.
- Every failure path is a unit test without I/O.
- The orchestrator is needed for progress. When it is down, requests get 503 and
  running sagas pause; after a restart they continue from the database.

# Results

Measured on 26 December 2026 with the full stack running (services, Kafka, Postgres,
Prometheus, Grafana, ELK) on a **cloud sandbox with 4 cores and 15.7 GB of memory**.
Client, services and managed containers share that machine. The PRD's reference is
a laptop with 8 cores; these numbers have not been repeated on one.

## Non-functional requirements

| ID | Required | Measured | Repeat with |
|---|---|---|---|
| NFR-01 | reads p95 < 100 ms at 200 req/s | p95 **3.7 ms**, 9,000 requests in 45 s, no errors | `make load` |
| NFR-02 | create p95 < 3 s, image cached | p95 **1.4 s**, average 1.0 s, 60 of 60 completed | `make load` |
| NFR-03 | 50 concurrent creates, no overshoot, no orphans | quota of 10: exactly **10 completed, 40 undone** in 3.9 s, no orphans | `make load` |
| NFR-04 | 500 containers, probe cycle < 5 s | 500 running after 52 s; cycle **0.26 s** on average, no failed probe (see below) | `make load` |
| NFR-05 | any service killed mid-saga, all sagas end within 2 min | all creates completed, at most **8.2 s** after the restart (also with Postgres killed) | `make chaos` |
| NFR-06 | Kafka gone for 60 s, nothing lost | 15 requests accepted during the outage, **15 completed** within 2 s of its end | `make chaos` |
| NFR-07 | all hand-made drift found within 2 cycles (120 s) | **3 of 3** found after 29 to 36 s | `make test-e2e` |
| NFR-08 | only container-service has the Docker socket; containers hardened | holds for **the five services**; Filebeat and cAdvisor mount it too ([ADR 0006](adr/0006-docker-socket.md)) | `make test-e2e` |
| NFR-09 | keys hashed, no secrets in git, scanners clean | gosec and govulncheck **clean**; no key found in the logs | `make lint`, `make sec` |
| NFR-10 | `make up` < 3 min | **59 s and 81 s** in two runs with images present; downloading them comes on top | `make clean`, `time make up` |
| NFR-11 | graceful stop, at most 20 s | **200 to 340 ms** per service, exit code 0 | `make chaos` |
| NFR-12 | domain and app coverage ≥ 70%, lint clean | **90.5%**, 0 issues | `make cover`, `make lint` |

**About NFR-04.** 500 containers do not fit in Linux's default neighbour (ARP)
table of 1024 entries. With the default, 18 containers never answered their probe,
the average cycle took 2.2 s, and at times the services could not reach each other.
The numbers above are with the limit raised to 8192. The test checks the limit first
and prints the command; the README has it too.

## Release checklist

| | Item | Evidence |
|---|---|---|
| ✓ | Every FR has a test that names it | table below |
| ✓ | create → running → stop → start → delete | `TestHappyPath_FR_OR_01_FR_CS_07` |
| ✓ | The 4 failure scenarios end compensated, quota restored, no orphans | `TestFailuresAreCompensated_FR_OR_01`, `TestOrchestratorKilledMidSaga_NFR_05_FR_OR_02` |
| ✓ | Orchestrator restart mid-saga recovers | same, and `TestKillEachService_NFR_05` |
| ✓ | Kafka outage loses nothing | `TestKafkaOutage_NFR_06` |
| ✓ | Concurrent creates never overshoot | `TestConcurrentCreates_NFR_03` |
| ✓ | Uptime matches a hand calculation to 0.01% | `TestUptime_FR_MS_03`, on the formula; not as a scripted sequence against a running stack |
| ✓ | SLA alert within 5 min of a container going down | fired **3 min 49 s** after the crash (`make demo`, 27 December 2026), 4 min 47 s at worst by calculation. The rule waits 3 min 30 s instead of the PRD's 5 min, with which it took 5 min 18 s ([ADR 0009](adr/0009-uptime-rules.md)) |
| ✓ | One `saga_id` search in Kibana finds all four services | `TestLogsOfOneSaga_FR_GW_03`, and looked at in Kibana |
| ✓ | Linters and scanners clean, coverage met | NFR-09, NFR-12 |
| – | README works on a clean machine | its commands were run in the sandbox; **not tried on another machine** |

Not in the PRD: `ContainerDown` reports any crashed container, whatever its SLA has
left. It fired **78 s** after the crash (`make demo`); a container stopped through
the API at the same time raised nothing.

Also not in the PRD: alerts on Discord. A test alert sent with the project's
Alertmanager configuration arrived in a real channel; real crash alerts were only
sent to a fake Discord server.

## Which test covers which requirement

| Requirement | Tests |
|---|---|
| FR-GW-01 | `TestDocs_FR_GW_01`, `TestEveryRouteMatchesTheSpec_FR_GW_01_FR_CS_07` |
| FR-GW-02 | `TestAccess_FR_GW_02_FR_US_05`, `TestAuthentication_FR_GW_02` |
| FR-GW-03 | `TestLogger_FR_GW_03_RequiredFields`, `TestLogsOfOneSaga_FR_GW_03`, `TestRequestID_FR_GW_03` |
| FR-GW-04 | `TestWorkflowsAreAsync_FR_GW_04` |
| FR-GW-05 | `TestRateLimit_FR_GW_05` |
| FR-GW-06 | `TestConcurrentRequestsWithOneKey_FR_GW_06`, `TestIdempotencyKey_FR_GW_06` |
| FR-US-01 | `TestAPIKeys_FR_US_01`, `TestKeysAreStoredHashed_FR_US_01_NFR_09`, `TestUsersAndKeys_FR_US_01` |
| FR-US-02 | `TestQuotaAllows_FR_US_02_FR_US_04` |
| FR-US-03 | `TestParallelReservations_FR_US_03_FR_US_04_NFR_03`, `TestQuotaCommands_FR_US_03_FR_US_04` |
| FR-US-04 | `TestParallelReservations_FR_US_03_FR_US_04_NFR_03`, `TestQuotaAllows_FR_US_02_FR_US_04`, `TestQuotaCommands_FR_US_03_FR_US_04` |
| FR-US-05 | `TestAccess_FR_GW_02_FR_US_05`, `TestOnlyOperatorsAdminister_FR_US_05` |
| FR-OR-01 | `TestCreateFailures_FR_OR_01_FR_OR_03`, `TestCreateHappyPath_FR_OR_01`, `TestCreate_FR_OR_01_FR_OR_05`, `TestDeleteIsRetried_FR_OR_01`, `TestDelete_FR_OR_01`, `TestFailuresAreCompensated_FR_OR_01`, `TestHappyPath_FR_OR_01_FR_CS_07` |
| FR-OR-02 | `TestOrchestratorKilledMidSaga_NFR_05_FR_OR_02`, `TestSagaSurvivesRestart_FR_OR_02_FR_OR_05`, `TestScan_FR_OR_02_FR_OR_03` |
| FR-OR-03 | `TestCreateFailures_FR_OR_01_FR_OR_03`, `TestDeadlineStartsWhenCommandIsSent_NFR_06_FR_OR_03`, `TestScan_FR_OR_02_FR_OR_03`, `TestScannersDoNotCollide_FR_OR_03` |
| FR-OR-04 | `TestCompensationRetries_FR_OR_04` |
| FR-OR-05 | `TestCreate_FR_OR_01_FR_OR_05`, `TestSagaSurvivesRestart_FR_OR_02_FR_OR_05` |
| FR-CS-01 | `TestDockerSettings_FR_CS_01_FR_CS_03_NFR_08` |
| FR-CS-02 | `TestCommandFailures_FR_CS_02`, `TestCommands_FR_CS_02_IdempotentAndSafeToFail`, `TestCreateCommands_FR_CS_02`, `TestDelete_FR_CS_02`, `TestDuplicateCommand_FR_CS_02`, `TestLifecycle_FR_CS_02_03_05_07_NFR_08`, `TestUndoCreate_FR_CS_02` |
| FR-CS-03 | `TestDockerSettings_FR_CS_01_FR_CS_03_NFR_08`, `TestNormalize_FR_CS_03` |
| FR-CS-04 | `TestMarkAndRestore_FR_CS_04`, `TestStateMachine_FR_CS_04_RejectsEveryIllegalTransition` |
| FR-CS-05 | `TestDockerEvents_FR_CS_05` |
| FR-CS-06 | `TestDriftIsFound_NFR_07_FR_CS_06`, `TestReconcile_FR_CS_06`, `TestReconciler_FR_CS_06_NFR_07`, `TestReconciler_FR_CS_06_ReportsOrphanAndLeavesItAlone` |
| FR-CS-07 | `TestActions_FR_CS_07`, `TestEveryRouteMatchesTheSpec_FR_GW_01_FR_CS_07`, `TestFollowLogs_FR_CS_07`, `TestHappyPath_FR_OR_01_FR_CS_07`, `TestLogs_FR_CS_07`, `TestStats_FR_CS_07` |
| FR-MS-01 | `TestApplyAndAssess_FR_MS_01_FR_MS_02_FR_MS_04`, `TestProbeAll_FR_MS_01_FR_MS_02`, `TestProbe_FR_MS_01` |
| FR-MS-02 | `TestApplyAndAssess_FR_MS_01_FR_MS_02_FR_MS_04`, `TestProbeAll_FR_MS_01_FR_MS_02`, `TestProbeRows_FR_MS_02_FR_MS_04` |
| FR-MS-03 | `TestCrashBreachesSLA_FR_MS_03_FR_MS_04`, `TestErrorBudget_FR_MS_03`, `TestGauges_FR_MS_03_FR_MS_05`, `TestNewWindow_FR_MS_03`, `TestUptime_FR_MS_03`, `TestWindowsAcrossRollup_FR_MS_03` |
| FR-MS-04 | `TestApplyAndAssess_FR_MS_01_FR_MS_02_FR_MS_04`, `TestCrashBreachesSLA_FR_MS_03_FR_MS_04`, `TestEvents_FR_MS_04_FR_MS_05`, `TestProbeRows_FR_MS_02_FR_MS_04` |
| FR-MS-05 | `TestContainerUp_FR_MS_05`, `TestEvents_FR_MS_04_FR_MS_05`, `TestGauges_FR_MS_03_FR_MS_05` |

# Command surface (U2). Everything runs in containers; the host needs Docker, Compose and git.
# Scripts are called through their interpreter because the workspace mount drops exec bits.

# Recipes run in bash with errexit and pipefail. A command substitution inside an argument is
# not checked even then, so a recipe assigns it to a variable first (KTD55).
SHELL := bash
.SHELLFLAGS := -euo pipefail -c

export UID := $(shell id -u)
export GID := $(shell id -g)

COMPOSE := docker compose
DEV := $(COMPOSE) run --rm --no-deps dev
EXCLUSIVE := bash scripts/run_exclusive.sh
# CI, oracle and scenario runs each bring up a stack in a compose project of their own and tear
# down only that project (KTD56); the *-steps targets are what runs inside it.
RUN_PROJECT := bash scripts/run_project.sh
RAW := docs/evidence/raw
STAMP := $(shell date -u +%Y%m%dT%H%M%SZ)
FACTS ?= $(RAW)/facts-$(STAMP)
DEMO_PROFILES := --profile core --profile analytics --profile ops
NOT_YET = @echo "$@: not yet implemented" >&2; exit 2

.PHONY: help build up up-core down stop-extras facts check-compose test-py test-java test-host \
	evidence-header ci ci-steps lock fixtures-doc migrate job-jar check-job-lib scenarios-m2 scenarios-m3 scenario \
	scenario-steps scenarios-m2-steps scenarios-m3-steps scenarios-evidence pytest pytest-steps m5-evidence m5-evidence-steps m6-evidence m6-evidence-steps m6-timing m6-timing-steps m6-controls m6-controls-steps monitoring-check monitoring-check-steps slo-run-steps m6-targets m6-targets-steps analytics-oracle analytics-oracle-steps \
	oracle-check dbt-build test-dashboard slo-run demo verify analytics-demo \
	warehouse-run warehouse-backfill benchmark-query

help:
	@echo "build up up-core down check-compose test-py test-java test-host evidence-header ci lock"

# The flink-job image copies flink/target/lib, so the job jar is built first.
build: job-jar
	$(COMPOSE) --profile '*' build

# The demo combination: core, analytics and ops (2.90 CPUs, 5056 MiB of limits). Starting
# goes through run_exclusive.sh too, so it refuses beside a dev run or past the budget.
up:
	services=$$($(COMPOSE) $(DEMO_PROFILES) config --services | tr '\n' ' '); \
	$(EXCLUSIVE) --starts "$$services" up -- \
		bash scripts/stack_baseline.sh up $(DEMO_PROFILES)

up-core:
	services=$$($(COMPOSE) --profile core config --services | tr '\n' ' '); \
	$(EXCLUSIVE) --starts "$$services" up-core -- \
		bash scripts/stack_baseline.sh up --profile core

down:
	$(COMPOSE) --profile '*' down -v

# dev only runs beside core (the test combination), so every analytics and ops service stops
# first; the list comes from the profiles, so a new service there is stopped too.
# scripts/run_exclusive.sh still refuses if the running dc containers plus dev exceed the budget.
stop-extras:
	services=$$($(COMPOSE) --profile analytics --profile ops config --services); \
	[ -n "$$services" ]; \
	$(COMPOSE) --profile analytics --profile ops stop $$services

# One facts directory per make run; targets in the same run (make ci) share it.
facts:
	test -d $(FACTS) || bash scripts/docker_facts.sh $(FACTS)

check-compose: facts stop-extras
	$(EXCLUSIVE) check-compose -- $(DEV) python scripts/check_compose.py --facts $(FACTS)

# The compose tests read the live `docker compose config` from the facts directory.
test-py: stop-extras up-core facts
	$(EXCLUSIVE) test-py -- $(DEV) env SRP_FACTS=$(FACTS) python -m pytest

test-java: stop-extras
	$(EXCLUSIVE) test-java -- $(DEV) mvn -B -f flink/pom.xml test

test-host: stop-extras up-core
	$(EXCLUSIVE) test-host -- bash tests/infra/test_run_exclusive.sh
	bash tests/infra/test_errexit.sh
	bash tests/infra/test_stack_baseline.sh
	bash tests/infra/test_scratch.sh
	bash tests/infra/test_run_project.sh
	bash tests/infra/test_oracle_isolation.sh
	bash tests/infra/test_runtime_secrets.sh

# The oracle container (KTD57): filesystem walk, regeneration with a byte-for-byte drift check,
# and the reference replay of the analytics expectations with its planted-error control.
oracle-check: stop-extras
	$(EXCLUSIVE) --starts oracle oracle-check -- $(COMPOSE) run --rm --no-deps oracle

evidence-header: stop-extras
	$(EXCLUSIVE) evidence-header -- $(DEV) python scripts/evidence.py header --postgres \
		--facts $(FACTS) --out $(RAW)/header-$(STAMP).json $(CHECKS)

# Local CI (R41): each step must exit 0 before the next runs, so the header lists them as passed.
ci:
	$(RUN_PROJECT) ci ci-steps

ci-steps: stop-extras up-core
	$(MAKE) check-compose FACTS=$(FACTS)
	$(MAKE) test-py FACTS=$(FACTS)
	$(MAKE) test-java
	$(MAKE) test-host
	$(MAKE) check-job-lib
	$(MAKE) oracle-check
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) \
		CHECKS="--check check-compose=passed --check test-py=passed --check test-java=passed --check test-host=passed --check check-job-lib=passed --check oracle-check=passed"

# Migrates the stack's database (booking); tests and scenarios migrate databases of their own.
migrate: stop-extras
	$(EXCLUSIVE) migrate -- $(DEV) python database/migrate.py

fixtures-doc: stop-extras
	$(EXCLUSIVE) fixtures-doc -- $(DEV) sh -c 'python scripts/render_fixtures.py > docs/fixtures.md'

lock: stop-extras
	$(EXCLUSIVE) lock -- $(COMPOSE) run --rm --no-deps -e HOME=/tmp dev sh -c 'pip install -q --user uv==0.13.0 && \
		/tmp/.local/bin/uv pip compile --quiet --generate-hashes --python-version 3.12 \
		--python-platform x86_64-unknown-linux-gnu --no-header -o requirements.lock requirements.in'

# The job jar that flink-client submits (flink/target/booking-job.jar).
# target/lib is emptied first, so a dependency removed from the pom cannot linger in the image.
job-jar: stop-extras
	$(EXCLUSIVE) job-jar -- $(DEV) sh -c 'rm -rf flink/target/lib && mvn -B -q -f flink/pom.xml -DskipTests package'

check-job-lib:
	bash scripts/check_job_lib.sh

# One stream scenario run (KTD40). Its steps start one tools container at a time, the largest
# being dev, so the budget check counts dev.
scenario:
	$(RUN_PROJECT) scenario scenario-steps SCENARIO=$(SCENARIO)

scenario-steps: stop-extras up-core
	$(EXCLUSIVE) --starts dev scenario-$(SCENARIO) -- bash scripts/scenario.sh $(SCENARIO)

M2_SCENARIOS := duplicate reorder conflict tombstone uncancel contract-rejections late
scenarios-m2:
	$(RUN_PROJECT) scenarios scenarios-m2-steps

scenarios-m2-steps:
	for s in $(M2_SCENARIOS); do $(MAKE) scenario-steps SCENARIO=$$s || exit 1; done

# M3 recovery runs (KTD48): the TaskManager halt and its negative control (fault off), a
# JobManager restart, a PostgreSQL outage and a full replay.
scenarios-m3:
	$(RUN_PROJECT) scenarios scenarios-m3-steps

scenarios-m3-steps:
	$(MAKE) scenario-steps SCENARIO=crash
	FAULT=off $(MAKE) scenario-steps SCENARIO=crash
	$(MAKE) scenario-steps SCENARIO=jobmanager-restart
	$(MAKE) scenario-steps SCENARIO=db-outage
	$(MAKE) scenario-steps SCENARIO=replay

# Any pytest selection in a run project of its own: make pytest ARGS="tests/analytics -k metrics".
pytest:
	$(RUN_PROJECT) pytest pytest-steps ARGS="$(ARGS)"

pytest-steps: stop-extras up-core
	$(EXCLUSIVE) pytest -- $(DEV) python -m pytest $(ARGS)

# M5 (U11, U12): metric SQL against the oracle (results kept), the dashboard AppTests, and the
# mutation controls in a scratch clone of HEAD, in one run project, then a header.
m5-evidence:
	$(RUN_PROJECT) m5 m5-evidence-steps

m5-evidence-steps: stop-extras up-core facts
	$(EXCLUSIVE) m5-metrics -- $(DEV) env SRP_M5_METRICS_DIR=docs/evidence/raw/m5/metrics-$(STAMP) \
		python -m pytest -v tests/analytics/test_metrics.py tests/db/test_publication.py tests/dashboard
	$(EXCLUSIVE) m5-controls -- bash scripts/m5_controls.sh
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) \
		CHECKS="--check m5-metrics=passed --check m5-dashboard=passed --check m5-controls=passed"

# M6 (U13-U15): the runner, schedule, check and recovery suites with stage logs and the
# equivalence checksums kept; the timing-sensitive tests 20 times; the mutation controls in a
# scratch clone; the make targets on the booking database; the replay and scheduled scenarios;
# then a header. One run project.
M6_RUNS ?= 20
m6-evidence:
	$(RUN_PROJECT) m6 m6-evidence-steps

m6-evidence-steps: stop-extras up-core facts
	$(EXCLUSIVE) m6-suites -- $(DEV) env SRP_M6_DIR=docs/evidence/raw/m6/suites-$(STAMP) python -m pytest -v \
		tests/runner tests/db/test_schedule_check.py tests/db/test_recovery_checks.py tests/db/test_roles.py tests/dashboard
	$(MAKE) m6-timing-steps STAMP=$(STAMP)
	$(MAKE) m6-controls-steps
	$(MAKE) m6-targets-steps
	$(MAKE) scenario-steps SCENARIO=replay
	$(MAKE) scenario-steps SCENARIO=scheduled
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) \
		CHECKS="--check m6-suites=passed --check m6-timing=passed --check m6-controls=passed --check m6-targets=passed --check scenario-replay=passed --check scenario-scheduled=passed"

# Each part on its own, in a run project of its own.
m6-timing:
	$(RUN_PROJECT) m6 m6-timing-steps

m6-timing-steps: stop-extras up-core
	$(EXCLUSIVE) m6-timing -- $(DEV) bash scripts/m6_repeat.sh $(M6_RUNS) docs/evidence/raw/m6/timing-$(STAMP)

m6-controls:
	$(RUN_PROJECT) m6 m6-controls-steps

m6-controls-steps: stop-extras up-core
	$(EXCLUSIVE) m6-controls -- bash scripts/m6_controls.sh

m6-targets:
	$(RUN_PROJECT) m6 m6-targets-steps

m6-targets-steps: stop-extras up-core
	$(EXCLUSIVE) m6-targets -- bash scripts/m6_targets.sh

# Both sets in one run project, then an evidence header naming it.
scenarios-evidence:
	$(RUN_PROJECT) scenarios facts scenarios-m2-steps scenarios-m3-steps evidence-header \
		CHECKS="--check scenarios-m2=passed --check scenarios-m3=passed"

# M4 (U9, U10): every analytics scenario built phase by phase with dbt and compared with its
# oracle; the per-scenario comparison is kept as evidence.
analytics-oracle:
	$(RUN_PROJECT) oracle analytics-oracle-steps

analytics-oracle-steps: stop-extras up-core facts
	$(EXCLUSIVE) analytics-oracle -- $(DEV) env SRP_M4_COMPARE_DIR=docs/evidence/raw/m4/compare-$(STAMP) \
		python -m pytest -v tests/analytics tests/db/test_manifest.py
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) CHECKS="--check analytics-oracle=passed"

# M6 (U13-U15): one warehouse run, or a backfill over [FROM, TO) (UTC dates), against the running
# stack's booking database, in a one-off warehouse-runner container (make up first). The runner
# waits up to 120 s for the writer lock, then records a skip (exit 3). INPUT=fixture for a closed input.
INPUT ?= live
warehouse-run:
	$(EXCLUSIVE) --starts warehouse-runner warehouse-run -- \
		$(COMPOSE) run --rm --no-deps warehouse-runner python -m runner.cli run --input $(INPUT)

warehouse-backfill:
	@[ -n "$(FROM)" ] && [ -n "$(TO)" ] || { echo "usage: make warehouse-backfill FROM=YYYY-MM-DD TO=YYYY-MM-DD" >&2; exit 2; }
	$(EXCLUSIVE) --starts warehouse-runner warehouse-backfill -- \
		$(COMPOSE) run --rm --no-deps warehouse-runner python -m runner.cli backfill --from $(FROM) --to $(TO) --input $(INPUT)

# M7 (U16, U17): live runs of the m7 combination in a run project of their own
# (scripts/live_run.sh). monitoring-check streams 6 minutes and checks every Prometheus target and
# Grafana panel from the probe; slo-run is the R37 30-minute reference run with its evaluation.
M7_STARTS := warehouse-runner prometheus grafana producer probe
monitoring-check:
	$(RUN_PROJECT) live monitoring-check-steps

monitoring-check-steps: stop-extras up-core facts
	$(EXCLUSIVE) --starts "$(M7_STARTS)" live-monitoring -- bash scripts/live_run.sh monitoring
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) CHECKS="--check monitoring-check=passed"

slo-run:
	$(RUN_PROJECT) live slo-run-steps

slo-run-steps: stop-extras up-core facts
	$(EXCLUSIVE) --starts "$(M7_STARTS)" live-reference -- bash scripts/live_run.sh reference
	$(MAKE) evidence-header FACTS=$(FACTS) STAMP=$(STAMP) CHECKS="--check slo-run-executed=passed"

dbt-build test-dashboard demo verify analytics-demo benchmark-query:
	$(NOT_YET)

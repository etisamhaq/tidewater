SHELL := /bin/bash
DBT := cd dbt && uv run dbt
export AWS_REQUEST_CHECKSUM_CALCULATION := when_required


.PHONY: daily-batch up-bi up-stream trending catch-up promote gameday dr-drill
.PHONY: help setup up down nuke status test test-integration lint fmt dbt-build \
        transform maintain erasure bench kind-up kind-down dashboard

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

setup:  ## Install Python deps (uv) for dev, orchestration and the Spark job
	uv sync --group dev --group orchestration --group spark

up:  ## Build images and start the whole stack (live ingest begins immediately)
	docker compose up -d --build

up-bi:  ## Also start Superset (http://localhost:8088, admin/admin or analyst/analyst)
	docker compose --profile bi up -d --build

up-stream:  ## Also start Flink + the trending-posts job (UI :8091)
	docker compose --profile stream up -d --build

trending:  ## Latest committed window from the Flink job
	uv run firehose trending

down:  ## Stop the stack, keep data
	docker compose --profile bi --profile stream down

nuke:  ## Stop the stack and DELETE all data volumes
	docker compose down -v

status:  ## Service status and memory
	@docker compose ps --format 'table {{.Service}}\t{{.Status}}'
	@docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}' | grep firehose

lint:  ## Ruff lint + format check
	uv run ruff check . && uv run ruff format --check .

fmt:  ## Auto-format
	uv run ruff format . && uv run ruff check --fix .

test:  ## Unit tests (no services needed)
	uv run pytest -q

test-integration:  ## Exactly-once, fencing and erasure proofs (pauses the live writer, see below)
	@# The erasure test runs maintenance with 0 s retention. With a live writer
	@# that could delete files it uploaded but has not committed, so pause it.
	docker compose stop writer ingest dagster-daemon
	uv run firehose init
	uv run pytest -m integration -q; status=$$?; \
	  docker compose start writer ingest dagster-daemon; exit $$status

daily-batch:  ## Run the exact daily rollup for DAY (default yesterday) and reconcile it with Trino
	uv run python spark/jobs/daily_rollup.py $(if $(DAY),--day $(DAY))
	uv run python -c "from datetime import date, timedelta; from firehose.config import get_settings; \
	  from firehose.reconcile import reconcile_day; \
	  print(reconcile_day(get_settings(), date.fromisoformat('$(DAY)') if '$(DAY)' else date.today() - timedelta(days=1)))"

catch-up:  ## After an outage: run silver in bounded batches until it has all of bronze
	@until uv run python -c "from firehose.erasure import connect, execute; from firehose.config import get_settings; \
	  behind = execute(connect(get_settings()), \
	    \"SELECT count(*) FROM lake.bronze.events WHERE ingested_at > (SELECT max(_ingested_at) FROM lake.silver.events)\")[0][0]; \
	  print(f'{behind} bronze rows not yet in silver'); raise SystemExit(behind > 0)"; do \
	  $(DBT) run --select silver --profiles-dir . --quiet || exit 1; cd ..; \
	done

dbt-build:  ## dbt models + data tests against local Trino
	$(DBT) build --profiles-dir .

transform:  ## Run the Dagster transform job once (silver -> erasure -> gold)
	docker compose exec dagster-daemon dagster job execute -m firehose_orchestration.definitions -j transform

maintain:  ## Run the Dagster maintenance job once (compaction, expiry, orphans)
	docker compose exec dagster-daemon dagster job execute -m firehose_orchestration.definitions -j maintenance_job

bench:  ## Record 3 min of live traffic, then run the writer and compaction benchmarks
	uv run firehose record --seconds 180 --out .data/recording.jsonl
	uv run python scripts/bench_writer.py --repeat 20 --writers 1 3
	uv run python -m scripts.bench_compaction --repeat 4 --batch-rows 2000

dashboard:  ## Regenerate the Grafana dashboard JSON
	python3 infra/grafana/build_dashboard.py

kind-up:  ## Deploy to a local kind cluster (stop `make up` first: ~4 GB RAM each)
	kind create cluster --name firehose --config k8s/kind-cluster.yaml
	docker compose build
	docker build -q -f docker/app.Dockerfile --target spark -t firehose-spark:dev .
	kind load docker-image firehose-app:dev firehose-orchestration:dev firehose-spark:dev firehose-catalog:dev --name firehose
	kubectl apply -k k8s/overlays/kind
	kubectl -n firehose wait --for=condition=complete job/init --timeout=10m
	kubectl -n firehose rollout status deploy/writer deploy/ingest --timeout=5m

gameday:  ## Break one service and check its alert fires: make gameday SCENARIO=writer-down (or all)
	uv run python scripts/gameday.py $(or $(SCENARIO),--list)

dr-drill:  ## Break and recover the lake, timed: make dr-drill DRILL=lost-files (or all; stop the writer first)
	uv run python scripts/dr_drill.py $(or $(DRILL),--list)

promote:  ## Promote image tags one environment up and open a PR: make promote FROM=dev TO=staging
	@test -n "$(FROM)" -a -n "$(TO)" || { echo "usage: make promote FROM=dev TO=staging"; exit 2; }
	git switch -c promote-$(FROM)-to-$(TO)-$$(date +%Y%m%d%H%M)
	python3 scripts/promote.py --from $(FROM) --to $(TO) $(if $(SKIP_HEALTH_CHECK),--skip-health-check)
	git commit -am "Promote $(FROM) to $(TO)"
	git push -u origin HEAD
	gh pr create --fill --base main

kind-down:  ## Delete the kind cluster
	kind delete cluster --name firehose

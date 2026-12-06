-include .env

PYTHON ?= python3.12
VENV_PYTHON ?= .venv/bin/python
COMPOSE ?= docker compose
RUN_ID ?=
MODE := $(or $(MODE),$(REPLAY_MODE),immediate)
SPEED := $(or $(SPEED),$(REPLAY_SPEED),10000)
RATE := $(or $(RATE),$(REPLAY_RATE),100)
BURST_SIZE ?= 100
BURST_INTERVAL_S ?= 1
WAIT_TIMEOUT_S ?= 300
export RUN_ID BURST_SIZE BURST_INTERVAL_S WAIT_TIMEOUT_S
export REPLAY_MODE := $(MODE)
export REPLAY_SPEED := $(SPEED)
export REPLAY_RATE := $(RATE)

.PHONY: help init install build check up replay wait export report verify demo test test-integration test-build test-local logs down

help:
	@echo "init build check up replay wait export report verify demo test logs down"
	@echo "make demo RUN_ID=demo-001; make replay RUN_ID=load-100 MODE=fixed RATE=100"

init:
	@test -f .env || cp .env.example .env
	mkdir -p outputs

install:
	$(PYTHON) -m venv .venv
	$(VENV_PYTHON) -m pip install -r requirements.lock
	$(VENV_PYTHON) -m pip install --no-deps -e .

build:
	$(COMPOSE) build tools
	$(COMPOSE) pull rabbitmq

check:
	$(COMPOSE) run --rm --no-deps tools check

up:
	$(COMPOSE) up -d --wait --wait-timeout 120 rabbitmq worker

replay:
	$(COMPOSE) run --rm --no-deps -e RUN_ID -e REPLAY_MODE -e REPLAY_SPEED -e REPLAY_RATE -e BURST_SIZE -e BURST_INTERVAL_S producer replay

wait:
	$(COMPOSE) run --rm --no-deps -e RUN_ID -e WAIT_TIMEOUT_S tools wait

export:
	$(COMPOSE) run --rm --no-deps -e RUN_ID tools export

report:
	$(COMPOSE) run --rm --no-deps -e RUN_ID tools report

verify:
	$(COMPOSE) run --rm --no-deps -e RUN_ID tools verify --offline

demo:
	$(MAKE) init
	$(MAKE) build
	$(MAKE) check
	$(MAKE) up
	$(MAKE) replay
	$(MAKE) wait
	$(MAKE) export
	$(MAKE) report
	$(MAKE) verify

test:
	$(COMPOSE) run --rm --no-deps tools test

test-integration:
	$(COMPOSE) up -d --wait --wait-timeout 120 rabbitmq
	$(COMPOSE) run --rm --no-deps -e INTEGRATION_TESTS=1 tools test

test-build:
	$(COMPOSE) build tools
	docker build --progress plain -f tests/Dockerfile.integration --target results --output type=local,dest=outputs/build-validation .

test-local:
	OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 $(VENV_PYTHON) -B -m unittest discover -s tests -v

logs:
	$(COMPOSE) logs --tail 100 -f rabbitmq worker

down:
	$(COMPOSE) down

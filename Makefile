.PHONY: run run-all test clean
DATE ?= $(shell date +%Y-%m-%d)
ENV  ?= dev
JOB  ?= wm_05_curated_portfolios
run:
	spark-submit --master local[*] jobs/$(JOB).py --date $(DATE) --env $(ENV)
run-all:
	bash scripts/run_all.sh $(DATE) $(ENV)
test:
	pytest tests/unit/ -v
clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true

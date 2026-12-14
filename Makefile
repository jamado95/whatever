.PHONY: build run validate describe test lint fmt tidy check

GO := go

CONFIG ?= configs/data_logger.json

build:
	$(GO) build -o whatever ./cmd

run:
	$(GO) run ./cmd --config $(CONFIG)

lint:
	staticcheck ./...

# Validate a config without running the engine. No market data is fetched and
# no export files are written.
validate:
	$(GO) run ./cmd --config $(CONFIG) --validate-only

# Write a config's manifest — the config and what the engine builds from it —
# without running the engine, to data/manifests/<config stem>.manifest.json.
describe:
	$(GO) run ./cmd --config $(CONFIG) --describe data/manifests/$(basename $(notdir $(CONFIG))).manifest.json

# Script paths
BINANCE_KLINES := cmd/scripts/binance_download_klines/binance_download_klines.go
BINANCE_MARKET := cmd/scripts/binance_market_info/binance_market_info.go
COINBASE_CANDLES := cmd/scripts/coinbase_download_candles/coinbase_download_candles.go

# ------------------------
# Binance: Download klines
# ------------------------
# Usage:
# make binance-klines SYMBOL=BTCUSDT INTERVAL=1h START=2024-01-01 END=2024-01-31 OUT=./data/binance

binance-klines:
	$(GO) run $(BINANCE_KLINES) \
		-symbol $(SYMBOL) \
		-interval $(INTERVAL) \
		-start $(START) \
		-end $(END) \
		$(if $(OUT),-out $(OUT),)

# ------------------------
# Binance: Market info
# ------------------------
# Usage examples:
# make binance-pairs QUOTE=USDT
# make binance-pairs SEARCH=BTC
# make binance-ticker SYMBOL=BTCUSDT
# make binance-tickers QUOTE=USDT JSON=1

binance-pairs:
	$(GO) run $(BINANCE_MARKET) \
		-cmd pairs \
		$(if $(QUOTE),-quote $(QUOTE),) \
		$(if $(SEARCH),-search $(SEARCH),) \
		$(if $(JSON),-json,)

binance-ticker:
	$(GO) run $(BINANCE_MARKET) \
		-cmd ticker \
		-symbol $(SYMBOL) \
		$(if $(JSON),-json,)

binance-tickers:
	$(GO) run $(BINANCE_MARKET) \
		-cmd tickers \
		$(if $(QUOTE),-quote $(QUOTE),) \
		$(if $(JSON),-json,)

# ------------------------
# Coinbase: Download candles
# ------------------------
# Usage:
# make coinbase-candles PRODUCT=all INTERVAL=1d,1h [START=2024-01-01] [END=2025-01-01] [OUT=./data/coinbase] [FILL=1]

coinbase-candles:
	$(GO) run $(COINBASE_CANDLES) \
		-product $(PRODUCT) \
		-interval $(INTERVAL) \
		$(if $(START),-start $(START),) \
		$(if $(END),-end $(END),) \
		$(if $(OUT),-out $(OUT),) \
		$(if $(FILL),-fill,)


# ------------------------
# Make Utilities
# ------------------------

test:
	go test ./...

fmt:
	goimports -w .

tidy:
	go mod tidy

check: fmt tidy test lint

# ------------------------
# Python visualization
# ------------------------
# Python tooling is managed by uv (https://docs.astral.sh/uv/).
# Dependencies are declared in pyproject.toml and pinned in uv.lock.
# `uv run` provisions the interpreter and syncs .venv on demand, so the
# plot targets below need no separate setup step.
UV := uv
PYTHON := $(UV) run

# Where the engine's exporter writes JSONL (must match "output_dir" in the configs)
EXPORT_DIR := data/exports

# Explicitly materialise .venv from uv.lock (optional; `uv run` does this itself)
.PHONY: py-sync
py-sync:
	$(UV) sync

# Re-resolve dependencies and update uv.lock after editing pyproject.toml
.PHONY: py-lock
py-lock:
	$(UV) lock

.PHONY: plot
plot:
	@if [ -z "$(FILE)" ]; then \
		echo "Error: FILE parameter required"; \
		echo "Usage: make plot FILE=$(EXPORT_DIR)/BTCUSDT_1h_data_logger_<start>_<end>.jsonl"; \
		exit 1; \
	fi
	@if [ ! -f "$(FILE)" ]; then \
		echo "Error: File not found: $(FILE)"; \
		exit 1; \
	fi
	@cmd="$(PYTHON) scripts/plot_market_data.py $(FILE)"; \
	if [ -n "$(START)" ]; then cmd="$$cmd --start $(START)"; fi; \
	if [ -n "$(END)" ]; then cmd="$$cmd --end $(END)"; fi; \
	if [ -n "$(INDICATORS)" ]; then cmd="$$cmd --indicators $(INDICATORS)"; fi; \
	echo "$$cmd"; \
	$$cmd

# Plot the most recently written export. Export filenames carry a timestamp
# range, so there is no fixed name to target.
.PHONY: quick-plot
quick-plot:
	@latest=$$(ls -t $(EXPORT_DIR)/*.jsonl 2>/dev/null | head -1); \
	if [ -z "$$latest" ]; then \
		echo "Error: no .jsonl exports found in $(EXPORT_DIR)"; \
		echo "Run 'make run' with an exporter configured to produce one"; \
		exit 1; \
	fi; \
	echo "$(PYTHON) scripts/plot_market_data.py $$latest"; \
	$(PYTHON) scripts/plot_market_data.py $$latest

# ------------------------
# Data quality
# ------------------------
# Report completeness and continuity of a candle file: a Binance kline CSV or a
# Coinbase .jsonl. INTERVAL overrides the interval parsed from the filename.
# Usage:
# make csv-quality FILE=data/binance/BTCUSDT/BTCUSDT-1h-2024-01.csv [INTERVAL=1h]
# make csv-quality FILE=data/coinbase/BTC-USD/BTC-USD-1h-2024-01_advtrade.jsonl
.PHONY: csv-quality
csv-quality:
	@if [ -z "$(FILE)" ]; then \
		echo "Error: FILE parameter required"; \
		echo "Usage: make csv-quality FILE=<kline .csv | Coinbase _exchange/_advtrade .jsonl> [INTERVAL=1h]"; \
		exit 1; \
	fi
	@if [ ! -f "$(FILE)" ]; then \
		echo "Error: File not found: $(FILE)"; \
		exit 1; \
	fi
	@cmd="$(PYTHON) scripts/csv_quality.py $(FILE)"; \
	if [ -n "$(INTERVAL)" ]; then cmd="$$cmd --interval $(INTERVAL)"; fi; \
	echo "$$cmd"; \
	$$cmd

# Pad Coinbase candles to the zero-volume standard: a _padded copy beside each
# year-file with a quiet interval. Defaults: every product and interval under
# ./data/coinbase, one job per CPU.
# Usage:
# make coinbase-pad [PRODUCT=BTC-USD,ETH-USD] [INTERVAL=1h,1m] [DIR=./data/coinbase] [JOBS=12]
.PHONY: coinbase-pad
coinbase-pad:
	$(PYTHON) scripts/coinbase_pad.py \
		$(if $(DIR),--dir $(DIR),) \
		$(if $(PRODUCT),--product $(PRODUCT),) \
		$(if $(INTERVAL),--interval $(INTERVAL),) \
		$(if $(JOBS),--jobs $(JOBS),)

# Write the quality report of a provider folder; to stdout without OUT.
# Usage:
# make quality-report DIR=data/coinbase [OUT=data/coinbase/quality-report.md] [INTERVAL=1h,1d] [JOBS=8]
.PHONY: quality-report
quality-report:
	@if [ -z "$(DIR)" ]; then \
		echo "Error: DIR parameter required"; \
		echo "Usage: make quality-report DIR=data/<provider> [OUT=report.md] [INTERVAL=1h,1d] [JOBS=8]"; \
		exit 1; \
	fi
	$(PYTHON) scripts/quality_report.py $(DIR) \
		$(if $(INTERVAL),--interval $(INTERVAL),) \
		$(if $(JOBS),--jobs $(JOBS),) \
		$(if $(OUT),--out $(OUT),)

# Clean virtual environment
.PHONY: clean-venv
clean-venv:
	rm -rf .venv

# ------------------------
# UI
# ------------------------
# The TypeScript SPA in ui/ (docs/plans/ui), driven by pnpm. Run make ui-install
# once, and again whenever ui/pnpm-lock.yaml changes.
PNPM := pnpm
UI_DIR := ui

.PHONY: ui-install ui-dev ui-build ui-preview ui-check ui-fmt ui-test

# Install ui/'s dependencies exactly as locked
ui-install:
	$(PNPM) --dir $(UI_DIR) install --frozen-lockfile

# Serve the UI on http://localhost:5173 with hot reload
ui-dev:
	$(PNPM) --dir $(UI_DIR) dev

# Type-check and build the UI into ui/dist
ui-build:
	$(PNPM) --dir $(UI_DIR) build

# Serve ui/dist, as built, on http://localhost:4173, with the same /api routes
ui-preview:
	$(PNPM) --dir $(UI_DIR) preview

# Type-check, lint and check formatting; writes nothing
ui-check:
	$(PNPM) --dir $(UI_DIR) check

# Format and apply safe lint fixes
ui-fmt:
	$(PNPM) --dir $(UI_DIR) fmt

# Run the UI's unit tests
ui-test:
	$(PNPM) --dir $(UI_DIR) test

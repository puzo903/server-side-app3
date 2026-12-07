#!/usr/bin/env bash
set -euo pipefail

python -m src.server --config config.json "$@"
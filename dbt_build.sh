#!/usr/bin/env bash
set -euo pipefail

set -a
source .env
set +a

printf '%s\n' "$SNOWFLAKE_PRIVATE_KEY" > /tmp/rsa_key.p8
chmod 600 /tmp/rsa_key.p8

dbt build --target prod
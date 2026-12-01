#!/usr/bin/env bash
set -euo pipefail

if ! command -v confluent >/dev/null 2>&1; then
  echo "Install the Confluent CLI first: https://docs.confluent.io/confluent-cli/current/install.html" >&2
  exit 1
fi

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

if [[ -z "${CC_REGION:-}" ]]; then
  echo "Set CC_REGION in .env before running this script." >&2
  exit 1
fi
if [[ -z "${CONFLUENT_ENVIRONMENT_ID:-}" ]]; then
  echo "Set CONFLUENT_ENVIRONMENT_ID in .env before running this script." >&2
  exit 1
fi
if [[ -z "${KAFKA_CLUSTER_ID:-}" ]]; then
  echo "Set KAFKA_CLUSTER_ID in .env before running this script." >&2
  exit 1
fi

if [[ "$CC_REGION" != "us-east-1" && -z "${ALLOW_NONDEMO_REGION:-}" ]]; then
  echo "CC_REGION does not match the confirmed demo region us-east-1." >&2
  exit 1
fi

echo "Target: AWS $CC_REGION / environment $CONFLUENT_ENVIRONMENT_ID / cluster $KAFKA_CLUSTER_ID"
echo "This enables usage-billed Lightning Tables. Press Ctrl-C to stop, or Enter to continue."
read -r

for topic in parts_usage inventory suppliers demand_forecast reorder_decisions; do
  confluent rtce rtce-topic create \
    --cloud aws \
    --region "$CC_REGION" \
    --environment "$CONFLUENT_ENVIRONMENT_ID" \
    --cluster "$KAFKA_CLUSTER_ID" \
    --topic-name "$topic" \
    --description "PartsCast demo: $topic"
done

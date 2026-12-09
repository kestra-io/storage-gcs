#!/usr/bin/env bash
set -euo pipefail

GCS_TEST_BUCKET="kestra-unit-test-storage-gcs-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
gcloud storage buckets create "gs://${GCS_TEST_BUCKET}" \
  --project=kestra-unit-test \
  --location=europe-west1 \
  --uniform-bucket-level-access \
  --public-access-prevention
echo "GCS_TEST_BUCKET=${GCS_TEST_BUCKET}" >> "$GITHUB_ENV"

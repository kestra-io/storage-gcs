#!/usr/bin/env bash
set -uo pipefail

if [ -n "${GCS_TEST_BUCKET:-}" ]; then
  gcloud storage rm --recursive --quiet "gs://${GCS_TEST_BUCKET}" \
    || echo "::warning::Could not delete the test bucket gs://${GCS_TEST_BUCKET}"
fi

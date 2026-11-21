#!/bin/bash
set -e

echo "=== Running Data Generator ==="
cd /opt/db-course/data-generator
node master-coordinator.js --profile demo --api-base http://n1:8080 --mode http
echo "Data generator completed (exit=$?)"

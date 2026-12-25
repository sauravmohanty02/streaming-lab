#!/usr/bin/env bash
# Start a Flink job that uses the 3-server cluster.
# ./scripts/run-on-cluster.sh unpaid_job
set -euo pipefail
JOB=$1
SERVERS=kafka-1:29092,kafka-2:29092,kafka-3:29092

# Copy the SQL files inside the container, with the new address in place of the old one.
for file in orders "$JOB"; do
  docker exec jobmanager bash -c "sed 's/kafka:29092/$SERVERS/' /opt/sql/$file.sql > /tmp/$file.sql"
done
docker exec jobmanager /opt/flink/bin/sql-client.sh -i /tmp/orders.sql -f "/tmp/$JOB.sql"

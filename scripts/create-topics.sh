#!/usr/bin/env bash
# ./scripts/create-topics.sh            on the single server
# ./scripts/create-topics.sh kafka-1    on the 3-server cluster (ask any one of them)
set -euo pipefail
SERVER=${1:-kafka}          # the first word after the script name, or "kafka" if there is none
KT="docker exec $SERVER /opt/kafka/bin/kafka-topics.sh --bootstrap-server $SERVER:29092"

# No --replication-factor: each cluster uses its own default (1 copy on the single server, 3 on the cluster).
$KT --create --if-not-exists --topic orders   --partitions 3
$KT --create --if-not-exists --topic netcheck --partitions 1
$KT --create --if-not-exists --topic revenue_per_window --partitions 3
$KT --create --if-not-exists --topic payments      --partitions 3
$KT --create --if-not-exists --topic unpaid_orders --partitions 3
$KT --create --if-not-exists --topic orders_dlq    --partitions 3
$KT --create --if-not-exists --topic orders_avro   --partitions 3
$KT --describe --topic orders

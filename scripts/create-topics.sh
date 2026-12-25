#!/usr/bin/env bash
set -euo pipefail
KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$KT --create --if-not-exists --topic orders   --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic netcheck --partitions 1 --replication-factor 1
$KT --create --if-not-exists --topic revenue_per_window --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic payments      --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic unpaid_orders --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic orders_dlq    --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic orders_avro   --partitions 3 --replication-factor 1
$KT --describe --topic orders
#!/bin/sh

set -eu

usage() {
  printf '%s\n' "Usage: $0 {ready|init|publish}" >&2
  exit 2
}

[ "$#" -eq 1 ] || usage
action=$1

case "$action" in
  ready|init)
    username=admin
    password=${LOCAL_KAFKA_ADMIN_PASSWORD:-}
    ;;
  publish)
    username=treasury
    password=${LOCAL_KAFKA_TREASURY_PASSWORD:-}
    ;;
  *)
    usage
    ;;
esac

if [ -z "$password" ]; then
  printf '%s\n' "Missing password for Kafka user '$username'." >&2
  exit 1
fi

umask 077
config=$(mktemp "${TMPDIR:-/tmp}/kafka-client.XXXXXX") || {
  printf '%s\n' 'Unable to create a temporary Kafka client configuration.' >&2
  exit 1
}
trap 'rm -f "$config"' 0
trap 'exit 1' HUP INT TERM

cat >"$config" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="$username" password="$password";
EOF

case "$action" in
  ready)
    /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:29092 \
      --command-config "$config" \
      --list
    ;;
  init)
    /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:29092 \
      --command-config "$config" \
      --create --if-not-exists \
      --topic program-reconciliation \
      --partitions 1 \
      --replication-factor 1
    /opt/kafka/bin/kafka-acls.sh \
      --bootstrap-server kafka:29092 \
      --command-config "$config" \
      --add --allow-principal User:treasury --operation WRITE \
      --topic program-reconciliation
    /opt/kafka/bin/kafka-acls.sh \
      --bootstrap-server kafka:29092 \
      --command-config "$config" \
      --add --allow-principal User:capacity --operation READ \
      --topic program-reconciliation
    /opt/kafka/bin/kafka-acls.sh \
      --bootstrap-server kafka:29092 \
      --command-config "$config" \
      --add --allow-principal User:capacity --operation READ \
      --group program-capacity
    ;;
  publish)
    /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:29092 \
      --producer.config "$config" \
      --topic program-reconciliation \
      --property parse.key=true \
      --property key.separator=:
    ;;
esac

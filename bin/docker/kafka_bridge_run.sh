#!/usr/bin/env bash
set -e
set +x

# Clean-up /tmp directory from files which might have remained from previous container restart
# We ignore any errors which might be caused by files injected by different agents which we do not have the rights to delete
rm -rfv /tmp/* || true

MYPATH="$(dirname "$0")"

# Generate and print the bridge config file
echo "Kafka Bridge configuration:"
tee /tmp/kafka-bridge.properties < "$STRIMZI_HOME/custom-config/application.properties" | sed \
  -e 's/password=.*/password=[hidden]/g' \
  -e 's/sasl.jaas.config=.*/sasl.jaas.config=[hidden]/g' \
  -e 's/ssl.keystore.key=.*/ssl.keystore.key=[hidden]/g' \
  -e 's/ssl.keystore.certificate.chain=.*/ssl.keystore.certificate.chain=[hidden]/g' \
  -e 's/ssl.truststore.certificates=.*/ssl.truststore.certificates=[hidden]/g' \
  -e 's/sasl.oauthbearer.client.credentials.client.secret=.*/sasl.oauthbearer.client.credentials.client.secret=[hidden]/g' \
  -e 's/sasl.oauthbearer.assertion.private.key.passphrase=.*/sasl.oauthbearer.assertion.private.key.passphrase=[hidden]/g' \
  -e 's/http.ssl.key=.*/http.ssl.key=[hidden]/g' \
  -e 's/http.ssl.certificate=.*/http.ssl.certificate=[hidden]/g'
echo ""

# Configure logging for Kubernetes deployments
export KAFKA_BRIDGE_LOG4J_OPTS="-Dlog4j2.configurationFile=file:$STRIMZI_HOME/custom-config/log4j2.properties"

# Configure Memory
. "${MYPATH}"/dynamic_resources.sh

if [ -n "$KAFKA_HEAP_OPTS" ]; then
  export JAVA_OPTS="${KAFKA_HEAP_OPTS} ${JAVA_OPTS}"
fi

export MALLOC_ARENA_MAX=2

# Configure GC logging for memory tracking
function get_gc_opts {
  if [ "${STRIMZI_GC_LOG_ENABLED}" == "true" ]; then
    echo "-Xlog:gc*:stdout:time -XX:NativeMemoryTracking=summary"
  else
    # no gc options
    echo ""
  fi
}

export JAVA_OPTS="${JAVA_OPTS} $(get_gc_opts)"

if [ -n "$STRIMZI_JAVA_SYSTEM_PROPERTIES" ]; then
    export JAVA_OPTS="${JAVA_OPTS} ${STRIMZI_JAVA_SYSTEM_PROPERTIES}"
fi

if [ -n "$STRIMZI_JAVA_OPTS" ]; then
    export JAVA_OPTS="${JAVA_OPTS} ${STRIMZI_JAVA_OPTS}"
fi

# Disable FIPS if needed
if [ "$FIPS_MODE" = "disabled" ]; then
    export JAVA_OPTS="${JAVA_OPTS} -Dredhat.crypto-policies=false"
fi

# Enable native access for unnamed modules to avoid warnings about restricted methods when compressions such as zstd are used
export JAVA_OPTS="${JAVA_OPTS} --enable-native-access=ALL-UNNAMED"

# starting Kafka Bridge with final configuration
exec /usr/bin/tini -s -w -e 143 -- "${MYPATH}"/../kafka_bridge_run.sh --config-file=/tmp/kafka-bridge.properties "$@"

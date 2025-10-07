#!/bin/bash

set -eoi pipefail

if [ -z "${KAFKA_HOME}" ]; then
  echo "Error: KAFKA_HOME is not set." >&2
  exit 1
fi

mkdir kafka-ssl
cd kafka-ssl
KAFKA_LOG_DIR=$(mktemp -d)

# gen CA
openssl genrsa -out ca-key.pem 2048
openssl req -new -x509 -key ca-key.pem -out ca-cert.pem -days 365 -subj "/C=NZ/ST=Canterbury/L=Christchurch/O=MyOrg/OU=Dev/CN=localhost"

# gen broker keystore and truststore

keytool -genkeypair -alias kafka-broker -keyalg RSA -keystore broker-keystore.jks -dname "CN=localhost" -storepass mypassword -keypass mypassword
keytool -certreq -alias kafka-broker -file broker-csr.pem -keystore broker-keystore.jks -storepass mypassword
openssl x509 -req -in broker-csr.pem -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial -out broker-cert.pem -days 365
keytool -importcert -alias ca-root -file ca-cert.pem -keystore broker-keystore.jks -storepass mypassword -noprompt
keytool -importcert -alias kafka-broker -file broker-cert.pem -keystore broker-keystore.jks -storepass mypassword
keytool -importcert -alias ca-root -file ca-cert.pem -keystore broker-truststore.jks -storepass mypassword -noprompt

# gen client keystore and truststore
keytool -genkeypair -alias kafka-client -keyalg RSA -keystore client-keystore.jks -dname "CN=client" -storepass mypassword -keypass mypassword
keytool -certreq -alias kafka-client -file client-csr.pem -keystore client-keystore.jks -storepass mypassword
openssl x509 -req -in client-csr.pem -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial -out client-cert.pem -days 365
keytool -importcert -alias ca-root -file ca-cert.pem -keystore client-keystore.jks -storepass mypassword -noprompt
keytool -importcert -alias kafka-client -file client-cert.pem -keystore client-keystore.jks -storepass mypassword
keytool -importcert -alias ca-root -file ca-cert.pem -keystore client-truststore.jks -storepass mypassword -noprompt
keytool -importcert -alias kafka-broker -file broker-cert.pem -keystore client-truststore.jks -storepass mypassword -noprompt

# gen untrusted client keystore and truststore
openssl genrsa -out ca-2-key.pem 2048
openssl req -new -x509 -key ca-2-key.pem -out ca-2-cert.pem -days 365 -subj "/C=NZ/ST=Canterbury/L=Christchurch/O=MyOrg/OU=Dev/CN=anotherhost"
keytool -genkeypair -alias kafka-client -keyalg RSA -keystore client-2-keystore.jks -dname "CN=client2" -storepass mypassword -keypass mypassword
keytool -certreq -alias kafka-client -file client-2-csr.pem -keystore client-2-keystore.jks -storepass mypassword
openssl x509 -req -in client-2-csr.pem -CA ca-2-cert.pem -CAkey ca-2-key.pem -CAcreateserial -out client-2-cert.pem -days 365
keytool -importcert -alias ca-2-root -file ca-2-cert.pem -keystore client-2-keystore.jks -storepass mypassword -noprompt
keytool -importcert -alias kafka-client -file client-2-cert.pem -keystore client-2-keystore.jks -storepass mypassword
# trust broker
keytool -importcert -alias kafka-broker -file broker-cert.pem -keystore client-2-truststore.jks -storepass mypassword -noprompt

KAFKA_CLUSTER_ID="$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)"
cat << EOF > server.properties
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
listeners=SSL://:9092,CONTROLLER://:9093
inter.broker.listener.name=SSL
advertised.listeners=SSL://localhost:9092,CONTROLLER://localhost:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL
security.protocol=SSL
ssl.keystore.location=$(pwd)/broker-keystore.jks
ssl.keystore.password=mypassword
ssl.key.password=mypassword
ssl.truststore.location=$(pwd)/broker-truststore.jks
ssl.truststore.password=mypassword
ssl.client.auth=requested
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=${KAFKA_LOG_DIR}
num.partitions=1
num.recovery.threads.per.data.dir=1
offsets.topic.replication.factor=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
EOF
${KAFKA_HOME}/bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c server.properties
cat << EOF > client-with-cert-trusted-by-broker.properties
bootstrap.servers=localhost:9093
security.protocol=SSL
ssl.keystore.location=$(pwd)/client-keystore.jks
ssl.keystore.password=mypassword
ssl.key.password=mypassword
ssl.truststore.location=$(pwd)/client-truststore.jks
ssl.truststore.password=mypassword
EOF
cat << EOF > client-with-no-cert-matching-broker-issuer.properties
bootstrap.servers=localhost:9093
security.protocol=SSL
ssl.keystore.location=$(pwd)/client-2-keystore.jks
ssl.keystore.password=mypassword
ssl.key.password=mypassword
ssl.truststore.location=$(pwd)/client-2-truststore.jks
ssl.truststore.password=mypassword
EOF
echo "run the broker in a terminal with: ${KAFKA_HOME}/bin/kafka-server-start.sh $(pwd)/server.properties"
echo "create topic successfully with: ${KAFKA_HOME}/bin/kafka-topics.sh --create --topic mtls-test --bootstrap-server localhost:9092 --command-config $(pwd)/client-with-cert-trusted-by-broker.properties"
echo "observe topic also created successfully with ${KAFKA_HOME}/bin/kafka-topics.sh --create --topic mtls-test-2 --bootstrap-server localhost:9092 --command-config $(pwd)/client-with-no-cert-matching-broker-issuer.properties"
echo "run the client commands with KAFKA_OPTS=\"-Djavax.net.debug=ssl,handshake\" to observe that client-with-cert-trusted-by-broker.properties sends certificates to the broker, where client-with-no-cert-matching-broker-issuer.properties sends no certificates"

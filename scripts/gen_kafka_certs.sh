#!/usr/bin/env bash
set -euo pipefail

CERT_DIR="$(cd "$(dirname "$0")/.." && pwd)/certs"
mkdir -p "$CERT_DIR"
cd "$CERT_DIR"

PASS="changeit"

if [[ -f ca.crt && -f kafka.keystore.p12 ]]; then
    echo "Certs already exist in $CERT_DIR"
    exit 0
fi

echo "Generating local CA and Kafka SSL broker certificate in $CERT_DIR..."

# 1. Local CA
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
    -keyout ca.key -out ca.crt \
    -subj "/CN=Quake3-Kafka-Local-CA"

# 2. Broker key & CSR with SAN for 127.0.0.1 and localhost
cat > broker.ext <<'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names
[alt_names]
DNS.1 = localhost
IP.1 = 127.0.0.1
EOF

openssl req -newkey rsa:2048 -nodes \
    -keyout broker.key -out broker.csr \
    -subj "/CN=localhost"

openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out broker.crt -days 3650 -extfile broker.ext

# 3. PKCS12 keystore & truststore for Apache Kafka
openssl pkcs12 -export \
    -in broker.crt -inkey broker.key -certfile ca.crt \
    -name kafka-broker \
    -out kafka.keystore.p12 -passout "pass:$PASS"

chmod 644 ca.crt broker.crt kafka.keystore.p12
printf '%s' "$PASS" > keystore_creds
chmod 644 keystore_creds
echo "Generated CA ($CERT_DIR/ca.crt) and broker keystore ($CERT_DIR/kafka.keystore.p12)."

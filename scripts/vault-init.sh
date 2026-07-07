#!/bin/bash
set -e

# Configuration
VAULT_CONTAINER="vault"
KEYS_FILE="./.vault-keys.json"
TOKEN_FILE="./.vault-token"

echo "Checking if Vault is running and ready..."
until [ "$(docker inspect -f '{{.State.Running}}' ${VAULT_CONTAINER} 2>/dev/null)" == "true" ]; do
    echo "Waiting for Vault container to start..."
    sleep 2
done

# Wait for vault port to be responsive
echo "Waiting for Vault API port 8200..."
until curl -s http://127.0.0.1:8200/v1/sys/health > /dev/null; do
    sleep 1
done

# Helper function for executing vault commands with HTTP address
vault_cmd() {
    docker exec -e VAULT_ADDR="http://127.0.0.1:8200" ${VAULT_CONTAINER} vault "$@"
}

vault_cmd_i() {
    docker exec -i -e VAULT_ADDR="http://127.0.0.1:8200" ${VAULT_CONTAINER} vault "$@"
}

# Fetch status json safely (vault status returns exit code 2 when sealed)
set +e
STATUS_JSON=$(vault_cmd status -format=json 2>/dev/null)
set -e

INIT_STATUS=$(echo "$STATUS_JSON" | grep -o '"initialized":[^,]*' | cut -d: -f2 | tr -d ' "')
if [ -z "$INIT_STATUS" ]; then
    INIT_STATUS="false"
fi

echo "Vault initialization status parsed: '$INIT_STATUS'"

if [ "$INIT_STATUS" != "true" ]; then
    echo "Vault is not initialized. Initializing..."
    
    # Initialize with 1 share and threshold of 1 for local convenience
    INIT_JSON=$(vault_cmd operator init -key-shares=1 -key-threshold=1 -format=json)
    
    echo "$INIT_JSON" > ${KEYS_FILE}
    chmod 600 ${KEYS_FILE}
    echo "Keys saved to ${KEYS_FILE}"
else
    echo "Vault is already initialized."
fi

# Step 2: Extract keys and unseal using python3
if [ -f "${KEYS_FILE}" ]; then
    UNSEAL_KEY=$(python3 -c "import json; print(json.load(open('${KEYS_FILE}'))['unseal_keys_b64'][0])")
    ROOT_TOKEN=$(python3 -c "import json; print(json.load(open('${KEYS_FILE}'))['root_token'])")
else
    echo "Error: ${KEYS_FILE} not found. Cannot automatically unseal."
    exit 1
fi

# Fetch status again after init if needed
set +e
STATUS_JSON=$(vault_cmd status -format=json 2>/dev/null)
set -e
SEAL_STATUS=$(echo "$STATUS_JSON" | grep -o '"sealed":[^,]*' | cut -d: -f2 | tr -d ' "')
if [ -z "$SEAL_STATUS" ]; then
    SEAL_STATUS="true"
fi

echo "Vault seal status parsed: '$SEAL_STATUS'"

if [ "$SEAL_STATUS" == "true" ]; then
    echo "Vault is sealed. Unsealing..."
    vault_cmd operator unseal "${UNSEAL_KEY}"
    echo "Vault unsealed."
else
    echo "Vault is already unsealed."
fi

echo "Authenticating and configuring Vault..."

# Step 3: Enable KV version 2 secrets engine
# We check if KV secret engine is enabled first
if ! docker exec -e VAULT_ADDR="http://127.0.0.1:8200" -e VAULT_TOKEN="${ROOT_TOKEN}" ${VAULT_CONTAINER} vault secrets list | grep -q "^secret/"; then
    echo "Enabling KV-V2 secret engine at path 'secret'..."
    docker exec -e VAULT_ADDR="http://127.0.0.1:8200" -e VAULT_TOKEN="${ROOT_TOKEN}" ${VAULT_CONTAINER} vault secrets enable -path=secret kv-v2
fi

# Step 4: Write credentials secrets
echo "Provisioning secrets to 'secret/data/go-micro-stack'..."
docker exec -e VAULT_ADDR="http://127.0.0.1:8200" -e VAULT_TOKEN="${ROOT_TOKEN}" ${VAULT_CONTAINER} vault kv put secret/go-micro-stack \
    postgres_url="postgres://postgres:postgrespassword@postgres:5432/orders?sslmode=disable" \
    redis_url="redis:6379" \
    kafka_brokers="kafka:9092"

# Step 5: Write restricted read-only policy for microservices
echo "Creating microservices HCL policy..."
POLICY_HCL='path "secret/data/go-micro-stack" { capabilities = ["read"] }'
echo "${POLICY_HCL}" | docker exec -i -e VAULT_ADDR="http://127.0.0.1:8200" -e VAULT_TOKEN="${ROOT_TOKEN}" ${VAULT_CONTAINER} vault policy write go-micro-stack -

# Step 6: Create restricted token for services
echo "Generating restricted token for microservices..."
SERVICE_TOKEN=$(docker exec -e VAULT_ADDR="http://127.0.0.1:8200" -e VAULT_TOKEN="${ROOT_TOKEN}" ${VAULT_CONTAINER} vault token create -policy=go-micro-stack -format=json | python3 -c "import json, sys; print(json.load(sys.stdin)['auth']['client_token'])")

echo "${SERVICE_TOKEN}" > ${TOKEN_FILE}
chmod 600 ${TOKEN_FILE}
echo "Microservice access token written to ${TOKEN_FILE}"
echo "Vault Initialization Complete."

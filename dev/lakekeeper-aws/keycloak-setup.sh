#!/usr/bin/env bash
# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0
#
# Keycloak for the test stand: a realm `iceberg` whose tokens live five minutes, a client scope
# `lakekeeper` that puts Lakekeeper in a token's audience, and two machine clients — `txd` and
# `pyiceberg` — that get tokens with client credentials. No token exchange: txd is to renew its
# token without it, as against a Keycloak nobody configured for it.
#
# Run by compose.yaml's `keycloak-setup` once Keycloak answers; safe to run again, since it creates
# only what is missing. Uses only bash and kcadm.sh, both in the Keycloak image.
# Prints each client's `credential`, client_id:secret, at the end:
#   docker compose logs keycloak-setup
set -euo pipefail

KCADM="${KCADM:-/opt/keycloak/bin/kcadm.sh}"
SERVER="${SERVER:-http://keycloak:8080}"
CONFIG="${CONFIG:-/tmp/kcadm.config}"
kc() { "$KCADM" "$@" --config "$CONFIG"; }

kc config credentials --server "$SERVER" --realm master \
  --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD"

if ! kc get realms/iceberg --fields realm >/dev/null 2>&1; then
  kc create realms -s realm=iceberg -s enabled=true -s accessTokenLifespan=300
fi

scope=""
while IFS=, read -r id name; do
  if [ "$name" = lakekeeper ]; then scope=$id; fi
done < <(kc get client-scopes -r iceberg --fields id,name --format csv --noquotes)
if [ -z "$scope" ]; then
  scope=$(kc create client-scopes -r iceberg -i \
    -s name=lakekeeper -s protocol=openid-connect -s 'attributes."include.in.token.scope"=false')
  kc create "client-scopes/$scope/protocol-mappers/models" -r iceberg \
    -s name=lakekeeper-audience -s protocol=openid-connect -s protocolMapper=oidc-audience-mapper \
    -s 'config."included.custom.audience"=lakekeeper' \
    -s 'config."access.token.claim"=true' -s 'config."introspection.token.claim"=true'
fi

for name in txd pyiceberg; do
  id=$(kc get clients -r iceberg -q clientId="$name" --fields id --format csv --noquotes)
  if [ -z "$id" ]; then
    id=$(kc create clients -r iceberg -i \
      -s clientId="$name" -s protocol=openid-connect -s publicClient=false \
      -s serviceAccountsEnabled=true -s standardFlowEnabled=false -s directAccessGrantsEnabled=false)
    kc update "clients/$id/default-client-scopes/$scope" -r iceberg
  fi
  secret=$(kc get "clients/$id/client-secret" -r iceberg --fields value --format csv --noquotes)
  echo "credential for $name: $name:$secret"
done

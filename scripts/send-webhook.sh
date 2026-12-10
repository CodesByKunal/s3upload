#!/usr/bin/env bash
# Send one signed webhook with curl, the way the partner would.
#
#   scripts/send-webhook.sh                      # audio, fake partner URL
#   ORDER_ID=NC-ORD-1 TYPE=VIDEO scripts/send-webhook.sh
#   URL='http://simulator:9100/...' scripts/send-webhook.sh
#
# Without a reachable URL the service accepts the webhook (200) and the worker
# then records a FAILED/retry for the download; use cmd/simulator for a full
# round trip.
set -euo pipefail

SECRET="${WEBHOOK_SECRET:-local-dev-secret}"
ENDPOINT="${ENDPOINT:-http://localhost:8080/webhooks/consultation-recordings}"
ORDER_ID="${ORDER_ID:-NC-ORD-$(date +%Y%m%d)-$RANDOM}"
TYPE="${TYPE:-AUDIO}"
EXT=mp3; [ "$TYPE" = VIDEO ] && EXT=mp4
PATH_IN_BUCKET="$(date +%d-%b-%Y)/$(uuidgen 2>/dev/null || echo 76b39117-9d2a-4865-a72c-fb75ae24225c).$EXT"
URL="${URL:-http://host.docker.internal:9100/$PATH_IN_BUCKET?X-Amz-Expires=3600}"
NOW_MS=$(( $(date +%s) * 1000 ))
EXP_MS=$(( NOW_MS + 3600 * 1000 ))

SIG=$(printf '%s' "$ORDER_ID" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $NF}')

BODY=$(cat <<JSON
{
  "pharmacyOrderId": "$ORDER_ID",
  "myrxReferenceId": "7a43b293-5c1e-47ab-be42-e015fce4d142",
  "status": "${TYPE}_RECORDING_AVAILABLE",
  "reason": null, "orderCancelCode": null, "doctor": null, "callerId": null,
  "maxHoldThresholdReached": null,
  "updateTimeMillis": $NOW_MS,
  "recordingType": "$TYPE",
  "recordingPath": "$PATH_IN_BUCKET",
  "recordingUrl": "$URL",
  "recordingUrlExpiresAtMillis": $EXP_MS
}
JSON
)

echo "POST $ENDPOINT  order=$ORDER_ID  signature=$SIG"
curl -sS -w '\nHTTP %{http_code}\n' -X POST "$ENDPOINT" \
  -H 'Content-Type: application/json' \
  -H "x-order-signature: $SIG" \
  --data "$BODY"
echo "status: curl -s http://localhost:9090/recordings/$ORDER_ID"

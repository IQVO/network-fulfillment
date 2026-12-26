#!/usr/bin/env bash
# Chart render assertions for charts/network-fulfillment (run in CI by the
# chart-tests job, next to the python tests in this directory).
#
# Postgres and Kafka are the only runtime: the binaries exit at boot without
# DATABASE_URL and KAFKA_BROKERS (no in-memory mode, no log sink, no localhost
# broker default), so the chart refuses to render without a source for each,
# refuses a non-kafka publisher and a disabled capability-offer pipeline, and
# still renders with the values warehouse-infra really passes
# (tests/warehouse-infra-*-values.yaml, copied from warehouse-infra
# origin/develop helm-values/).
#
# Run: bash charts/network-fulfillment/tests/render_test.sh
set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
release=network-fulfillment
# Dummy DSN (no password) and broker: the chart refuses to render without them.
base=(--set database.url=postgres://u@example.invalid:5432/db
  --set kafka.brokers=kafka.invalid:9092)
everything=(--set analytics.enabled=true
  --set analytics.database.url=postgres://a@example.invalid:5432/analytics
  --set mcp.enabled=true
  --set a2a.enabled=true)

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

render() { helm template "$release" "$chart_dir" "${base[@]}" "$@"; }

# env_value DOC NAME: the value of the first `- name: NAME` entry in DOC.
env_value() {
  awk -v n="$2" '$0 ~ "- name: " n "$" {found=1; next} found && /value:/ {gsub(/^ *value: *"?|"?$/, ""); print; exit} found {exit}' <<<"$1"
}

# --- the chart renders a real runtime ------------------------------------
api_deployment="$(render --show-only templates/deployment.yaml)"
all_docs="$(render "${everything[@]}")"

[[ "$(env_value "$api_deployment" EVENT_PUBLISHER)" == "kafka" ]] || fail "EVENT_PUBLISHER must default to kafka"
[[ "$(env_value "$api_deployment" KAFKA_BROKERS)" == "kafka.invalid:9092" ]] || fail "KAFKA_BROKERS is not rendered from kafka.brokers"
grep -A4 'name: DATABASE_URL$' <<<"$api_deployment" | grep -q 'secretKeyRef:' || fail "DATABASE_URL must come from a Secret (secretKeyRef)"
grep -q 'terminationGracePeriodSeconds: 30' <<<"$api_deployment" || fail "terminationGracePeriodSeconds must default to 30"
if grep -qiE 'value: "?(log|permissive|off)"?$' <<<"$all_docs"; then fail "the render carries a log/permissive/off value, which the binaries reject at boot"; fi
if grep -q 'DATABASE_URL: ""' <<<"$all_docs"; then fail "an empty DATABASE_URL must never be rendered"; fi
if grep -qi 'in-memory' <<<"$all_docs"; then fail "the render mentions an in-memory mode"; fi

# Every optional component renders its mandatory variable.
mcp_doc="$(render "${everything[@]}" --show-only templates/mcp-deployment.yaml)"
grep -A4 'name: DATABASE_URL$' <<<"$mcp_doc" | grep -q 'secretKeyRef:' || fail "mcp must render DATABASE_URL from a Secret"
# The A2A agent (ADR 0030) is READ-ONLY like mcp: real Postgres, no Kafka, no publisher.
a2a_doc="$(render "${everything[@]}" --show-only templates/a2a-deployment.yaml)"
grep -A4 'name: DATABASE_URL$' <<<"$a2a_doc" | grep -q 'secretKeyRef:' || fail "a2a must render DATABASE_URL from a Secret"
[[ "$(env_value "$a2a_doc" A2A_ADDR)" == ":8093" ]] || fail "the a2a agent must listen on :8093 (8090 is mcp, 8091 the projector admin, 8092 the reports API)"
grep -q 'command: \["/app/a2a"\]' <<<"$a2a_doc" || fail "the a2a Deployment must run /app/a2a"
if grep -qE 'name: (KAFKA_BROKERS|EVENT_PUBLISHER)$' <<<"$a2a_doc"; then fail "the a2a Deployment is read-only: it must not render KAFKA_BROKERS or EVENT_PUBLISHER (no publisher, outbox or relay runs there)"; fi
if grep -q 'REPORTS_BASE_URL' <<<"$a2a_doc"; then fail "the a2a agent has no reports client; REPORTS_BASE_URL must not be rendered"; fi
# The Agent Card must advertise a dialable absolute URL: it defaults to the
# release's in-cluster Service DNS (namespace-derived, so pattern-match) and
# stays overridable.
a2a_url="$(env_value "$a2a_doc" A2A_AGENT_URL || true)" # a missing var must reach the fail message below, not abort under set -e
[[ "$a2a_url" =~ ^http://[a-z0-9.-]+-a2a\.[a-z0-9-]+\.svc\.cluster\.local:8093/$ ]] || fail "A2A_AGENT_URL default is not the in-cluster Service DNS: $a2a_url"
a2a_override="$(render --set a2a.enabled=true --set a2a.agentUrl=http://gw.example/api/a2a/network-fulfillment/ --show-only templates/a2a-deployment.yaml)"
[[ "$(env_value "$a2a_override" A2A_AGENT_URL || true)" == "http://gw.example/api/a2a/network-fulfillment/" ]] || fail "a2a.agentUrl does not override A2A_AGENT_URL"
# A2A is off by default: no a2a resource renders unless asked for.
if render --show-only templates/a2a-deployment.yaml 2>/dev/null | grep -q 'kind: Deployment'; then fail "the a2a Deployment rendered with default values"; fi
# Every variable cmd/a2a's boot config names as REQUIRED is rendered, derived
# from the Go source so a new mandatory variable fails until the chart has it.
repo_dir="$(cd "$chart_dir/../.." && pwd)"
a2a_sources=()
while IFS= read -r f; do a2a_sources+=("$f"); done < <(find "$repo_dir/cmd/a2a" -name '*.go' ! -name '*_test.go')
a2a_vars="$(grep -ho '[A-Z][A-Z0-9_]\{2,\} is required' "${a2a_sources[@]}" | sed -E 's/ is required//' | sort -u)"
[[ -n "$a2a_vars" ]] || fail "found no mandatory variables for cmd/a2a; the scan is looking in the wrong place"
for var in $a2a_vars; do
  grep -q "name: $var\$" <<<"$a2a_doc" || fail "the a2a Deployment does not render $var, which cmd/a2a requires"
done
proj_doc="$(render "${everything[@]}" --show-only templates/projector-deployment.yaml)"
grep -q 'name: ANALYTICS_DATABASE_URL$' <<<"$proj_doc" || fail "projector must render ANALYTICS_DATABASE_URL"
[[ "$(env_value "$proj_doc" KAFKA_BROKERS)" == "kafka.invalid:9092" ]] || fail "projector must render KAFKA_BROKERS"
reports_doc="$(render "${everything[@]}" --show-only templates/reports-deployment.yaml)"
grep -q 'name: ANALYTICS_DATABASE_URL$' <<<"$reports_doc" || fail "reports must render ANALYTICS_DATABASE_URL"

# --- the chart refuses to render without its mandatory inputs -----------
expect_refusal() {
  local why="$1" needle="$2"
  shift 2
  local err
  if err="$(helm template "$release" "$chart_dir" "$@" 2>&1 >/dev/null)"; then
    fail "the chart must refuse to render: $why"
  fi
  grep -qF -- "$needle" <<<"$err" || fail "the refusal for '$why' does not name '$needle': $err"
}
db=(--set database.url=postgres://u@example.invalid:5432/db)
kafka=(--set kafka.brokers=kafka.invalid:9092)
expect_refusal "no database source" "database.url or database.existingSecret" "${kafka[@]}"
expect_refusal "mcp without a database" "database.url or database.existingSecret" "${kafka[@]}" --set mcp.enabled=true
expect_refusal "a2a without a database" "database.url or database.existingSecret" "${kafka[@]}" --set a2a.enabled=true
expect_refusal "no kafka brokers" "kafka.brokers is required" "${db[@]}"
expect_refusal "empty kafka.brokers" "kafka.brokers is required" "${db[@]}" --set kafka.brokers=
expect_refusal "kafka.enabled=false" "kafka.enabled=false is not supported" "${base[@]}" --set kafka.enabled=false
expect_refusal "log publisher" "config.eventPublisher" "${base[@]}" --set config.eventPublisher=log
expect_refusal "EVENT_PUBLISHER=log in extraEnv" "EVENT_PUBLISHER" "${base[@]}" \
  --set 'extraEnv[0].name=EVENT_PUBLISHER' --set 'extraEnv[0].value=log'
expect_refusal "CAPABILITY_OFFER_ENABLED=false in extraEnv" "CAPABILITY_OFFER_ENABLED" "${base[@]}" \
  --set 'extraEnv[0].name=CAPABILITY_OFFER_ENABLED' --set 'extraEnv[0].value=false'
expect_refusal "EVENT_PUBLISHER=log in mcp.extraEnv" "mcp.extraEnv" "${base[@]}" \
  --set 'mcp.extraEnv[0].name=EVENT_PUBLISHER' --set 'mcp.extraEnv[0].value=log'
expect_refusal "CAPABILITY_OFFER_ENABLED=false in mcp.extraEnv" "CAPABILITY_OFFER_ENABLED" "${base[@]}" \
  --set 'mcp.extraEnv[0].name=CAPABILITY_OFFER_ENABLED' --set 'mcp.extraEnv[0].value=false'
expect_refusal "EVENT_PUBLISHER=log in a2a.extraEnv" "a2a.extraEnv" "${base[@]}" \
  --set 'a2a.extraEnv[0].name=EVENT_PUBLISHER' --set 'a2a.extraEnv[0].value=log'
expect_refusal "CAPABILITY_OFFER_ENABLED=false in a2a.extraEnv" "a2a.extraEnv" "${base[@]}" \
  --set 'a2a.extraEnv[0].name=CAPABILITY_OFFER_ENABLED' --set 'a2a.extraEnv[0].value=false'
expect_refusal "grace period under 20" "terminationGracePeriodSeconds" "${base[@]}" --set terminationGracePeriodSeconds=10
expect_refusal "analytics without a DSN source" "analytics.database.url or analytics.database.existingSecret" \
  "${base[@]}" --set analytics.enabled=true

# --- NETWORK_MODE=live (ADR 0026) ------------------------------------------
# Live takes a base URL and a vendor id and no credential; the chart refuses what
# the binary refuses at boot, and nothing else (tests/test_env_parity.py owns the
# exact variable list, tests/test_credential_wiring.py the Secret wiring).
live=(--set config.networkMode=live
  --set config.networkBaseUrl=https://vendor.invalid
  --set config.networkVendorId=V-1
  --set config.inboundReceivingUrl=http://inbound-receiving.invalid
  --set config.productMasterUrl=http://product-master.invalid
  --set config.inboundReceiptConsumerGroup=network-fulfillment-inbound-receipts)
expect_refusal "live without a base URL and a vendor id" "config.networkBaseUrl" "${base[@]}" --set config.networkMode=live
expect_refusal "live without a vendor id" "config.networkVendorId" "${base[@]}" \
  --set config.networkMode=live --set config.networkBaseUrl=https://vendor.invalid
expect_refusal "live without a database" "database.url or database.existingSecret" "${kafka[@]}" "${live[@]}"
expect_refusal "an unsupported network mode" "config.networkMode" "${base[@]}" --set config.networkMode=sandbox

live_cm="$(render "${live[@]}" --show-only templates/configmap.yaml)" || fail "live mode with its values must render"
grep -q 'NETWORK_BASE_URL: "https://vendor.invalid"' <<<"$live_cm" || fail "live: NETWORK_BASE_URL is not rendered"
grep -q 'NETWORK_VENDOR_ID: "V-1"' <<<"$live_cm" || fail "live: NETWORK_VENDOR_ID is not rendered"
grep -q 'NETWORK_PROFILE_INTERVAL: "5m"' <<<"$live_cm" || fail "live: NETWORK_PROFILE_INTERVAL must default to 5m (ADR 0027)"
# "0" switches the declaration off, so it must reach the process rather than be dropped as empty.
zero_cm="$(render "${live[@]}" --set config.networkProfileInterval=0 --show-only templates/configmap.yaml)" || fail "live: networkProfileInterval=0 must render"
grep -q 'NETWORK_PROFILE_INTERVAL: "0"' <<<"$zero_cm" || fail "live: NETWORK_PROFILE_INTERVAL=0 was not rendered"
grep -q 'NETWORK_INVENTORY_INTERVAL: "5m"' <<<"$live_cm" || fail "live: NETWORK_INVENTORY_INTERVAL must default to 5m (ADR 0027 part 2)"
# Same for the inventory feed: "0" switches it off and has to reach the process, and it is its own knob.
inv_cm="$(render "${live[@]}" --set config.networkInventoryInterval=0 --show-only templates/configmap.yaml)" || fail "live: networkInventoryInterval=0 must render"
grep -q 'NETWORK_INVENTORY_INTERVAL: "0"' <<<"$inv_cm" || fail "live: NETWORK_INVENTORY_INTERVAL=0 was not rendered"
grep -q 'NETWORK_PROFILE_INTERVAL: "5m"' <<<"$inv_cm" || fail "live: switching the inventory feed off must not touch NETWORK_PROFILE_INTERVAL"
grep -q 'INBOUND_RECEIVING_URL: "http://inbound-receiving.invalid"' <<<"$live_cm" || fail "live: INBOUND_RECEIVING_URL is not rendered"
grep -q 'PRODUCT_MASTER_URL: "http://product-master.invalid"' <<<"$live_cm" || fail "live: PRODUCT_MASTER_URL is not rendered"
grep -q 'INBOUND_INTAKE_INTERVAL: "30s"' <<<"$live_cm" || fail "live: INBOUND_INTAKE_INTERVAL is not rendered"
grep -q 'INBOUND_RECEIPT_CONSUMER_GROUP: "network-fulfillment-inbound-receipts"' <<<"$live_cm" || fail "live: INBOUND_RECEIPT_CONSUMER_GROUP is not rendered"
# The outbound-shipping consumer group renders in EVERY mode (ADR 0014 addendum:
# the topic is a fleet integration topic, not a network-adapter leg).
grep -q 'OUTBOUND_SHIPPING_CONSUMER_GROUP: "network-fulfillment-outbound-shipping"' <<<"$live_cm" || fail "live: OUTBOUND_SHIPPING_CONSUMER_GROUP is not rendered"
expect_refusal "live without the receipt consumer group" "config.inboundReceiptConsumerGroup" "${base[@]}" \
  --set config.networkMode=live --set config.networkBaseUrl=https://vendor.invalid --set config.networkVendorId=V-1 \
  --set config.inboundReceivingUrl=http://inbound-receiving.invalid --set config.productMasterUrl=http://product-master.invalid
expect_refusal "live without the inbound loop's sibling URLs" "config.inboundReceivingUrl" "${base[@]}" \
  --set config.networkMode=live --set config.networkBaseUrl=https://vendor.invalid --set config.networkVendorId=V-1
expect_refusal "live without product-master" "config.productMasterUrl" "${base[@]}" \
  --set config.networkMode=live --set config.networkBaseUrl=https://vendor.invalid --set config.networkVendorId=V-1 \
  --set config.inboundReceivingUrl=http://inbound-receiving.invalid
live_api="$(render "${live[@]}" --show-only templates/deployment.yaml)"
[[ "$(env_value "$live_api" NETWORK_MODE)" == "live" ]] || fail "live: NETWORK_MODE must reach the api Deployment"
if grep -qE '(^  |- name: )NETWORK_(CLIENT|REFRESH)' <<<"$(render "${live[@]}")"; then fail "live mode renders a credential variable that no code reads"; fi
stub_cm="$(render --show-only templates/configmap.yaml)"
if grep -qE '^  (NETWORK_(BASE_URL|VENDOR_ID|NODES_FILE|PROFILE_INTERVAL|INVENTORY_INTERVAL)|INBOUND_RECEIVING_URL|PRODUCT_MASTER_URL|INBOUND_INTAKE_INTERVAL|INBOUND_RECEIPT_CONSUMER_GROUP):' <<<"$stub_cm"; then fail "stub mode renders a live-only variable"; fi

# --- NETWORK_SITE_MAP (ADR 0035) -------------------------------------------
# Optional and read in EVERY mode (the order-management planner is wired in
# both), so it renders in stub and live when set and in neither when empty. The
# binary validates the value at boot; the chart only carries it.
if grep -q 'NETWORK_SITE_MAP' <<<"$stub_cm"; then fail "stub: NETWORK_SITE_MAP is rendered with no config.networkSiteMap (an empty map must render nothing)"; fi
if grep -q 'NETWORK_SITE_MAP' <<<"$live_cm"; then fail "live: NETWORK_SITE_MAP is rendered with no config.networkSiteMap (an empty map must render nothing)"; fi
stub_map_cm="$(render --set config.networkSiteMap=site-1=AUS3 --show-only templates/configmap.yaml)" || fail "stub: config.networkSiteMap must render"
grep -q 'NETWORK_SITE_MAP: "site-1=AUS3"' <<<"$stub_map_cm" || fail "stub: NETWORK_SITE_MAP is not rendered from config.networkSiteMap"
live_map_cm="$(render "${live[@]}" --set config.networkSiteMap=site-1=AUS3 --show-only templates/configmap.yaml)" || fail "live: config.networkSiteMap must render"
grep -q 'NETWORK_SITE_MAP: "site-1=AUS3"' <<<"$live_map_cm" || fail "live: NETWORK_SITE_MAP is not rendered from config.networkSiteMap"
pairs_cm="$(render --set 'config.networkSiteMap=site-1=AUS3\,site-2=DAL1' --show-only templates/configmap.yaml)" || fail "several pairs must render"
grep -q 'NETWORK_SITE_MAP: "site-1=AUS3,site-2=DAL1"' <<<"$pairs_cm" || fail "NETWORK_SITE_MAP does not carry several pairs verbatim"
# The map is data for the binary, not a reason to refuse a render: a value the
# binary would refuse still renders, and the boot is where it is refused.
render --set config.networkSiteMap=site-1=aus3 >/dev/null || fail "the chart must not validate NETWORK_SITE_MAP itself (the binary refuses to boot on a bad map)"
# Nothing else moves: the node the service adopts is SITE_ID, never a chart value.
if grep -q 'SITE_ID' <<<"$stub_map_cm"; then fail "NETWORK_SITE_MAP must not render SITE_ID"; fi

# Tolerated: a legacy kafka.enabled: true, and the explicit real values.
render --set kafka.enabled=true >/dev/null || fail "kafka.enabled=true (legacy) must still render"
render --set config.eventPublisher=kafka \
  --set 'extraEnv[0].name=CAPABILITY_OFFER_ENABLED' --set 'extraEnv[0].value=true' >/dev/null \
  || fail "EVENT_PUBLISHER=kafka and CAPABILITY_OFFER_ENABLED=true must render"

# --- the values warehouse-infra really passes still render --------------
# Same layering as the ArgoCD Application: _platform, the app file, then the
# kind CPU overlay.
infra=(--values "$chart_dir/tests/warehouse-infra-platform-values.yaml"
  --values "$chart_dir/tests/warehouse-infra-values.yaml"
  --values "$chart_dir/tests/warehouse-infra-kind-resources-values.yaml")
infra_all="$(helm template "$release" "$chart_dir" "${infra[@]}")" || fail "the warehouse-infra values no longer render"
infra_api="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/deployment.yaml)"
[[ "$(env_value "$infra_api" KAFKA_BROKERS)" == "kafka.warehouse-systems.svc.cluster.local:9092" ]] || fail "infra values: KAFKA_BROKERS"
[[ "$(env_value "$infra_api" EVENT_PUBLISHER)" == "kafka" ]] || fail "infra values: EVENT_PUBLISHER"
[[ "$(env_value "$infra_api" CAPABILITY_OFFER_ENABLED)" == "true" ]] || fail "infra values: CAPABILITY_OFFER_ENABLED"
grep -A4 'name: DATABASE_URL$' <<<"$infra_api" | grep -q 'network-fulfillment-db' || fail "infra values: DATABASE_URL must come from the network-fulfillment-db secret"
# A duplicate env entry breaks ArgoCD's diff (extraEnv names KAFKA_BROKERS too).
dups="$(grep -E '^ {12}- name: ' <<<"$infra_api" | sort | uniq -d)"
[[ -z "$dups" ]] || fail "infra values: duplicate env entries in the api Deployment: $dups"
infra_mcp="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/mcp-deployment.yaml)"
grep -A4 'name: DATABASE_URL$' <<<"$infra_mcp" | grep -q 'network-fulfillment-db' || fail "infra values: mcp DATABASE_URL"
infra_a2a="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/a2a-deployment.yaml)" || fail "infra values: a2a"
grep -A4 'name: DATABASE_URL$' <<<"$infra_a2a" | grep -q 'network-fulfillment-db' || fail "infra values: a2a DATABASE_URL"
helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/a2a-route.yaml | grep -q "replacePrefixMatch: /$" || fail "infra values: the a2a route must rewrite to /"
infra_proj="$(helm template "$release" "$chart_dir" "${infra[@]}" --show-only templates/projector-deployment.yaml)"
grep -A4 'name: ANALYTICS_DATABASE_URL$' <<<"$infra_proj" | grep -q 'network-fulfillment-analytics-db' || fail "infra values: projector ANALYTICS_DATABASE_URL"
[[ "$(env_value "$infra_proj" KAFKA_BROKERS)" == "kafka.warehouse-systems.svc.cluster.local:9092" ]] || fail "infra values: projector KAFKA_BROKERS"
for component in api mcp a2a analytics-projector analytics-reports frontend; do
  grep -q "app.kubernetes.io/component: $component" <<<"$infra_all" || fail "infra values: component $component not rendered"
done

# The chart's own readinessProbe is /readyz (a real dependency check).
grep -A3 'readinessProbe:' <<<"$api_deployment" | grep -A2 'httpGet:' | grep -q 'path: /readyz' || fail "readinessProbe must hit /readyz"

# --- observability (ADR 0041) -------------------------------------------
# Every Go component, standalone or colocated, gets the OTLP endpoint, its own
# service name, the version and the environment.
for spec in deployment:network-fulfillment mcp-deployment:network-fulfillment-mcp \
  a2a-deployment:network-fulfillment-a2a projector-deployment:netfulfil-projector \
  reports-deployment:netfulfil-reports; do
  doc="$(render "${everything[@]}" --set environment=obs-env --show-only "templates/${spec%%:*}.yaml")"
  [[ "$(env_value "$doc" OTEL_SERVICE_NAME)" == "${spec##*:}" ]] || fail "${spec%%:*}: OTEL_SERVICE_NAME"
  [[ "$(env_value "$doc" ENVIRONMENT)" == "obs-env" ]] || fail "${spec%%:*}: ENVIRONMENT"
  [[ -n "$(env_value "$doc" OTEL_EXPORTER_OTLP_ENDPOINT)" ]] || fail "${spec%%:*}: OTEL_EXPORTER_OTLP_ENDPOINT"
  [[ -n "$(env_value "$doc" SERVICE_VERSION)" ]] || fail "${spec%%:*}: SERVICE_VERSION"
done
agents_doc="$(render "${everything[@]}" --set agents.colocate=true --show-only templates/agents-deployment.yaml)"
for name in network-fulfillment-mcp network-fulfillment-a2a; do
  grep -qE "value: \"?${name}\"?$" <<<"$agents_doc" || fail "colocated agents: OTEL_SERVICE_NAME $name"
done

echo "PASS: network-fulfillment chart render assertions"

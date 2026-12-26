package main

// Environment-variable configuration for the composition root. Every
// knob read at startup lives here so the env surface can be audited in
// one file; the wiring files call these accessors rather than reading
// the environment inline.

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/claudioed/network-fulfillment/internal/application/errdesc"

	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/ordermanagement"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/retailnetwork"
	"github.com/claudioed/network-fulfillment/internal/adapters/outbound/telemetry"
	"github.com/claudioed/network-fulfillment/internal/domain/shared"
)

// bootConfig is the mandatory configuration of the OLTP service: the two
// real dependencies it cannot run without. loadBootConfig refuses to
// return one that is incomplete, so the process exits before it binds the
// listener or dials anything (the real-wiring ADR).
type bootConfig struct {
	databaseURL  string
	kafkaBrokers []string
	network      networkConfig
	inbound      inboundConfig
	// siteMap is NETWORK_SITE_MAP (ADR 0035), already validated: empty means
	// no translation, which is the behaviour before the variable existed.
	siteMap networkSiteMap
}

// networkConfig is the retail-network side of the boot configuration (ADR 0009
// §4, ADR 0026 Decision 10). Stub is the default; everything else is read only
// in live mode.
type networkConfig struct {
	mode     retailnetwork.Mode
	baseURL  string // NETWORK_BASE_URL, required in live mode
	vendorID string // NETWORK_VENDOR_ID, required in live mode
	// nodesFile is NETWORK_NODES_FILE, optional: without it live mode relies
	// on every site already being a node on the network (adoption).
	nodesFile string
}

// loadNetworkConfig reads NETWORK_MODE and, in live mode, the variables the
// Vendor API adapter cannot run without. A missing one stops the boot with one
// error naming every variable that is absent, before anything is dialled.
// envFunc reads one environment variable: os.Getenv in production, a map lookup
// in tests. run() and everything it wires take it as a parameter instead of
// reading the process environment, so two runs can boot in one test binary
// side by side (t.Setenv forbids t.Parallel).
type envFunc = func(string) string

func loadNetworkConfig(get func(string) string) (networkConfig, error) {
	cfg := networkConfig{mode: retailnetwork.ParseMode(get("NETWORK_MODE"))}
	if cfg.mode != retailnetwork.ModeLive {
		// Not read in stub mode: a stale NETWORK_BASE_URL on a stub deployment
		// is harmless, and the stub never dials it.
		return cfg, nil
	}
	cfg.baseURL = strings.TrimSpace(get("NETWORK_BASE_URL"))
	cfg.vendorID = strings.TrimSpace(get("NETWORK_VENDOR_ID"))
	cfg.nodesFile = strings.TrimSpace(get("NETWORK_NODES_FILE"))
	var missing []string
	if cfg.baseURL == "" {
		missing = append(missing, "NETWORK_BASE_URL")
	}
	if cfg.vendorID == "" {
		missing = append(missing, "NETWORK_VENDOR_ID")
	}
	if len(missing) > 0 {
		return networkConfig{}, fmt.Errorf("NETWORK_MODE=live requires %s to be set", strings.Join(missing, " and "))
	}
	return cfg, nil
}

// loadBootConfig reads and validates the mandatory configuration through
// get (os.Getenv in production, a map lookup in the tests). Every problem
// is an error that names the variable.
func loadBootConfig(get func(string) string) (bootConfig, error) {
	var cfg bootConfig
	cfg.databaseURL = strings.TrimSpace(get("DATABASE_URL"))
	if cfg.databaseURL == "" {
		return bootConfig{}, errors.New("DATABASE_URL is required: this context runs on a real Postgres")
	}
	cfg.kafkaBrokers = splitBrokers(get("KAFKA_BROKERS"))
	if len(cfg.kafkaBrokers) == 0 {
		return bootConfig{}, errors.New("KAFKA_BROKERS is required: this context runs on a real Kafka (comma-separated host:port list)")
	}
	if err := checkEventPublisher(get("EVENT_PUBLISHER")); err != nil {
		return bootConfig{}, err
	}
	if err := checkCapabilityOffer(get("CAPABILITY_OFFER_ENABLED")); err != nil {
		return bootConfig{}, err
	}
	// After DATABASE_URL on purpose: live mode keeps its submission ledger and
	// identifier maps in Postgres (ADR 0025, ADR 0026 Decision 4), so a live
	// boot without a database is refused by the check above, by name.
	network, err := loadNetworkConfig(get)
	if err != nil {
		return bootConfig{}, err
	}
	cfg.network = network
	inbound, err := loadInboundConfig(get, network.mode)
	if err != nil {
		return bootConfig{}, err
	}
	cfg.inbound = inbound
	// The planner is wired in every mode, so the map is read in every mode.
	siteMap, err := parseNetworkSiteMap(get("NETWORK_SITE_MAP"))
	if err != nil {
		return bootConfig{}, err
	}
	cfg.siteMap = siteMap
	return cfg, nil
}

// splitBrokers splits a comma-separated broker list, dropping blanks.
func splitBrokers(raw string) []string {
	var brokers []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	return brokers
}

// checkEventPublisher keeps EVENT_PUBLISHER accepted (warehouse-infra sets
// it) but only with the value kafka: events always leave through the
// transactional outbox and its relay. The old default (unset = log) and
// log itself are refused so a stale deployment fails loudly instead of
// silently dropping every event.
func checkEventPublisher(raw string) error {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" || v == "kafka" {
		return nil
	}
	return fmt.Errorf("EVENT_PUBLISHER=%s is not supported: this context publishes through the transactional outbox to real Kafka (unset it or use kafka)", raw)
}

// checkCapabilityOffer keeps CAPABILITY_OFFER_ENABLED accepted
// (warehouse-infra sets it to true) but the capability-offer pipeline and
// its two Kafka cache consumers are always on now: anything that turns it
// off is a boot error, never a silently disabled consumer.
func checkCapabilityOffer(raw string) error {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" || v == "true" {
		return nil
	}
	return fmt.Errorf("CAPABILITY_OFFER_ENABLED=%s is not supported: the capability-offer Kafka caches always run on this context (unset it or use true)", raw)
}

// durationEnv parses key as a time.Duration, falling back on absence or a
// malformed value (logged only implicitly: the relay interval is a
// tuning knob, not a contract worth failing boot over).
func durationEnv(get envFunc, key string, fallback time.Duration) time.Duration {
	v := get(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// outboxMaxAttempts parses OUTBOX_MAX_ATTEMPTS (ADR 0021): how many failed
// sends exclude an outbox row from the relay's claims. Unset means
// postgres.DefaultOutboxMaxAttempts (20); 0 means unlimited (the pre-ADR
// behaviour, where one poison row blocks the relay forever).
func outboxMaxAttempts(get envFunc, logger *slog.Logger) int {
	return envInt(get, logger, "OUTBOX_MAX_ATTEMPTS", postgres.DefaultOutboxMaxAttempts)
}

// envInt parses a non-negative integer env var. Unset yields def; an invalid
// or negative value logs a warning and yields def, so a typo can never
// silently remove a limit. "0" is valid and its meaning is the caller's.
func envInt(get envFunc, logger *slog.Logger, key string, def int) int {
	raw := get(key)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		logger.Warn("invalid integer env var, using default", "key", key, "value", raw, "default", def, "error", errdesc.Log(err))
		return def
	}
	return n
}

// siteId is the single site CapabilityOffer recompute targets (ADR 0001
// §8's inherited single-site simplification — see
// RecomputeCapabilityOffers's own doc comment on SiteId).
func siteId(get envFunc) shared.SiteId {
	if v := get("SITE_ID"); v != "" {
		return shared.SiteId(v)
	}
	return shared.SiteId("site-1")
}

// networkSiteMap translates the network's site id (what SITE_ID and the
// network node are called: "site-1") to the warehouse site id that order-
// management accepts as fulfillmentSiteId (the facility-layout code of the
// building that serves it: "AUS3"). ADR 0035.
type networkSiteMap = map[shared.SiteId]shared.SiteId

// parseNetworkSiteMap parses NETWORK_SITE_MAP: comma-separated
// networkSite=warehouseSite pairs, whitespace around every part trimmed.
// Empty or blank means no map. It is strict because the planner has no way to
// tell a typo from an intent: a duplicate key, an empty half, an entry with no
// "=", an empty entry (a stray comma) or a warehouse site that is not a site
// code refuses the boot, naming the variable and the entry, instead of
// leaving held orders without a site that looks healthy. Two network sites may
// share one warehouse site (one building serving two nodes).
func parseNetworkSiteMap(raw string) (networkSiteMap, error) {
	siteMap := networkSiteMap{}
	if strings.TrimSpace(raw) == "" {
		return siteMap, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		network, warehouse, err := parseSiteMapEntry(entry)
		if err != nil {
			return nil, err
		}
		if _, dup := siteMap[network]; dup {
			return nil, fmt.Errorf("NETWORK_SITE_MAP: duplicate network site %q (entry %q)", network, entry)
		}
		siteMap[network] = warehouse
	}
	return siteMap, nil
}

// parseSiteMapEntry parses one already-trimmed networkSite=warehouseSite pair.
func parseSiteMapEntry(entry string) (network, warehouse shared.SiteId, err error) {
	if entry == "" {
		return "", "", errors.New("NETWORK_SITE_MAP: empty entry (a stray comma?); each entry is networkSite=warehouseSite")
	}
	left, right, found := strings.Cut(entry, "=")
	if !found {
		return "", "", fmt.Errorf("NETWORK_SITE_MAP: entry %q is not networkSite=warehouseSite", entry)
	}
	left, right = strings.TrimSpace(left), strings.TrimSpace(right)
	if left == "" {
		return "", "", fmt.Errorf("NETWORK_SITE_MAP: entry %q has an empty network site", entry)
	}
	if right == "" {
		return "", "", fmt.Errorf("NETWORK_SITE_MAP: entry %q has an empty warehouse site", entry)
	}
	if !ordermanagement.ValidSiteCode(right) {
		return "", "", fmt.Errorf("NETWORK_SITE_MAP: entry %q: warehouse site %q is not a site code (uppercase ASCII letters and digits only)", entry, right)
	}
	return shared.SiteId(left), shared.SiteId(right), nil
}

// recomputeInterval bounds how often RecomputeCapabilityOffers runs.
func recomputeInterval(get envFunc) time.Duration {
	return durationEnv(get, "RECOMPUTE_INTERVAL", time.Minute)
}

func pollInterval(get envFunc) time.Duration {
	if v := get("POLL_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	// Well under the 24h acknowledgement window, so a restart or a brief
	// outage cannot eat a meaningful fraction of it.
	return time.Minute
}

func sweepInterval(get envFunc) time.Duration {
	if v := get("SWEEP_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return time.Minute
}

// defaultProfileInterval is how often the node profile is re-derived and, when
// its content changed, declared (ADR 0027 §6). The profile changes with the
// schedule and the cycle times, not with orders, so minutes are plenty.
const defaultProfileInterval = 5 * time.Minute

// profileInterval parses NETWORK_PROFILE_INTERVAL (ADR 0027 §6), a Go duration.
// Unset yields defaultProfileInterval; "0" (or "0s") is valid and disables the
// declaration worker, which is why this cannot reuse durationEnv (it treats a
// zero duration as malformed). A negative or malformed value logs a warning and
// yields the default, so a typo cannot silently switch the declaration off.
// The bool is false when the worker is disabled.
func profileInterval(get envFunc, logger *slog.Logger) (time.Duration, bool) {
	return switchableInterval(logger, "NETWORK_PROFILE_INTERVAL", get("NETWORK_PROFILE_INTERVAL"), defaultProfileInterval)
}

// defaultInventoryInterval is how often the inventory feed is planned and, when
// the content changed, sent (ADR 0027 §11). The offers it reads are recomputed
// every minute by default, so a few minutes is as fresh as the network needs;
// the gateway itself holds an unchanged feed back for an hour.
const defaultInventoryInterval = 5 * time.Minute

// inventoryInterval parses NETWORK_INVENTORY_INTERVAL (ADR 0027 §11), a Go
// duration, with the rules of NETWORK_PROFILE_INTERVAL: unset yields
// defaultInventoryInterval, "0" disables the feed worker, a negative or
// malformed value warns and yields the default. The bool is false when the
// worker is disabled.
func inventoryInterval(get envFunc, logger *slog.Logger) (time.Duration, bool) {
	return switchableInterval(logger, "NETWORK_INVENTORY_INTERVAL", get("NETWORK_INVENTORY_INTERVAL"), defaultInventoryInterval)
}

// switchableInterval parses the value of the variable called name as a Go
// duration that may also be zero, which switches the worker it paces off (so it
// cannot reuse durationEnv: that treats a zero duration as malformed). A
// negative or malformed value logs a warning and yields def, so a typo cannot
// silently switch a worker off. The callers read the variable themselves, by
// its literal name, which is how the chart's environment parity test finds it.
func switchableInterval(logger *slog.Logger, name, value string, def time.Duration) (time.Duration, bool) {
	raw := strings.TrimSpace(value)
	if raw == "" {
		return def, true
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		logger.Warn("invalid "+name+", using the default", "value", raw, "default", def, "error", errdesc.Log(err))
		return def, true
	}
	return d, d > 0
}

// defaultOrphanHoldGrace is how long past acknowledgeBy the orphaned-hold
// sweep (ADR 0024) waits before it counts a hold as orphaned. It leaves room
// for RejectOverdueOrders, which runs on the same ticker, to do its own work
// first, so the sweep is a backstop and never a second actor racing it.
const defaultOrphanHoldGrace = time.Hour

// orphanHoldSweepEnabled reports ORPHAN_HOLD_SWEEP_ENABLED (ADR 0024 §5).
// Unlike CAPABILITY_OFFER_ENABLED this is ON by default: a leaked hold keeps
// real inventory reserved forever, which is the worse failure. Anything
// strconv.ParseBool accepts is honoured case-insensitively; an unparseable
// value keeps it ON and logs a warning, so a typo can never switch the safety
// net off silently.
func orphanHoldSweepEnabled(get envFunc, logger *slog.Logger) bool {
	raw := strings.TrimSpace(get("ORPHAN_HOLD_SWEEP_ENABLED"))
	if raw == "" {
		return true
	}
	enabled, err := strconv.ParseBool(raw)
	if err != nil {
		logger.Warn("invalid ORPHAN_HOLD_SWEEP_ENABLED, keeping the orphaned-hold sweep on", "value", raw, "error", errdesc.Log(err))
		return true
	}
	return enabled
}

// orphanHoldGrace parses ORPHAN_HOLD_GRACE (ADR 0024 §5), a Go duration added
// to acknowledgeBy. Unset yields defaultOrphanHoldGrace. "0" (or "0s") is valid
// and means no grace, which is why this cannot reuse durationEnv: that treats a
// zero duration as malformed. A negative or malformed value logs a warning and
// yields the default.
func orphanHoldGrace(get envFunc, logger *slog.Logger) time.Duration {
	raw := strings.TrimSpace(get("ORPHAN_HOLD_GRACE"))
	if raw == "" {
		return defaultOrphanHoldGrace
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		logger.Warn("invalid ORPHAN_HOLD_GRACE, using the default", "value", raw, "default", defaultOrphanHoldGrace, "error", errdesc.Log(err))
		return defaultOrphanHoldGrace
	}
	return d
}

func addr(get envFunc) string {
	if p := get("PORT"); p != "" {
		return ":" + p
	}
	return ":8080"
}

// migrationsPath is where the migrations live in the container image (see
// Dockerfile), overridable for a local run from the repo root.
func migrationsPath(get envFunc) string {
	if p := get("MIGRATIONS_PATH"); p != "" {
		return p
	}
	return "/app/migrations"
}

// getenv returns the environment variable key, or fallback when it is unset
// or empty.
func envOr(get envFunc, key, fallback string) string {
	if v := get(key); v != "" {
		return v
	}
	return fallback
}

// newLogger builds the process logger: JSON to stdout at the level LOG_LEVEL
// names (debug, info, warn or warning, error; case-insensitive). Unset or
// any other value is info. Same vocabulary as the projector and reports
// binaries (gap fix D22).
func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(telemetry.WithTraceContext(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})))
}

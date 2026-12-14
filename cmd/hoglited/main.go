package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"hoglite/internal/hoglite"
)

// newDaemonMetrics builds the daemon metrics with a best-effort diagnostic
// logger for caller-session manifest reads backed by a duplicated stdout
// descriptor (fd > 2). Using a non-standard fd avoids os.Stderr lock
// contention with log.Default() and turns a broken stdout pipe into a normal
// EPIPE error instead of Go's SIGPIPE process termination on fd 1/2. When
// stdout and stderr refer to the same underlying file or pipe (for example
// `hoglited 2>&1 | ...`), diagnostics are discarded so they cannot fill the
// shared pipe buffer and stall shutdown logging.
func newDaemonMetrics() *hoglite.Metrics {
	return &hoglite.Metrics{
		Logger:            log.Default(),
		ReadSessionLogger: log.New(newReadSessionLogWriter(os.Stdout, os.Stderr), "", log.LstdFlags),
	}
}

func newReadSessionLogWriter(target, daemonErr *os.File) io.Writer {
	if target == nil {
		return io.Discard
	}
	if daemonErr != nil {
		tInfo, tErr := target.Stat()
		eInfo, eErr := daemonErr.Stat()
		if tErr == nil && eErr == nil && os.SameFile(tInfo, eInfo) {
			return io.Discard
		}
	}
	fd, err := syscall.Dup(int(target.Fd()))
	if err != nil {
		return io.Discard
	}
	syscall.CloseOnExec(fd)
	return os.NewFile(uintptr(fd), "read-session-log")
}

func main() {
	if handled, code := runVersion(os.Args[1:], os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
	// Register for normal help; runVersion handles inspection before startup.
	flag.Bool("version", false, versionUsage)
	var (
		id              = flag.String("id", envOr("HL_ID", defaultID()), "replica id (default: host-pid-random)")
		addr            = flag.String("addr", envOr("HL_ADDR", ":9101"), "listen address")
		metricsPort     = flag.String("metrics-port", envOr("HL_METRICS_PORT", "0"), "metrics-only listener port on the API's bind host (0 = disabled)")
		class           = flag.String("class", envOr("HL_CLASS", "standard"), "replica class")
		dir             = flag.String("dir", envOr("HL_DIR", "/tmp/hoglite-"+envOr("HL_ID", "r1")), "local cache dir")
		bucket          = flag.String("bucket", envOr("HL_BUCKET", ""), "S3 bucket")
		prefix          = flag.String("prefix", envOr("HL_PREFIX", "hl"), "S3 key prefix")
		dataBkt         = flag.String("data-bucket", envOr("HL_DATA_BUCKET", ""), "separate data-plane bucket (e.g. S3 Express); default: same as -bucket")
		peersFl         = flag.String("peers", envOr("HL_PEERS", ""), "id=url,id=url")
		maxOpen         = flag.Int("max-open", 5000, "max simultaneously open tenants")
		leaseMs         = flag.Int("lease-ms", 12000, "pod lease length (crash failover bound)")
		hbMs            = flag.Int("heartbeat-ms", 1000, "pod lease heartbeat interval")
		batchMs         = flag.Int("batch-window-ms", 5, "group commit window")
		whaleRate       = flag.Float64("whale-rate", 0, "commits/s sustained that promotes a tenant to whale class (0 = off; enable only when a whale pool exists)")
		sweep           = flag.Bool("sweep", true, "run the orphan-object sweeper (self-elected across replicas)")
		forceFormat     = flag.Bool("force-format", false, "adopt a pre-marker prefix as the current format (dangerous: old-layout tenants are invisible)")
		satCommitMs     = flag.Float64("sat-commit-ms", 500, "commit-latency budget in ms for the saturation metric (1.0 = at limit)")
		satInflight     = flag.Float64("sat-inflight-cap", 128, "in-flight segment cap for the saturation metric")
		compress        = flag.Bool("compress", envBool("HL_COMPRESS", true), "publish new generations zstd-compressed (base and every WAL segment; applies from the next checkpoint per tenant; reads accept both). Pods of a build without compression support cannot take over a compressed tenant: set false while such pods may still run, then enable in a second rollout")
		deltaCkpt       = flag.Bool("delta-checkpoints", envBool("HL_DELTA_CHECKPOINTS", true), "checkpoints upload page deltas instead of full bases (needs -compress; applies from the next checkpoint per tenant; reads accept both). Pods of a build without delta support cannot take over such a tenant: set false while such pods may still run, then enable in a second rollout")
		maxQueries      = flag.Int("max-queries", 0, "pod-wide cap on queries admitted at once across all tenants (0 = 2 x GOMAXPROCS, min 4)")
		maxReaders      = flag.Int("max-readers", 4, "concurrent read snapshots per tenant")
		maxParked       = flag.Int64("max-parked-bytes", 0, "pod-wide cap on estimated bytes of read results that wait for durability (0 = max-queries x max-result-bytes; negative = off; a single result above the cap parks alone, so set it to at least max-result-bytes for a strict cap)")
		queryTO         = flag.Duration("query-timeout", 5*time.Second, "execution deadline of a read (/query, read-only /tx); negative = off")
		writeTO         = flag.Duration("write-timeout", 10*time.Second, "execution deadline of a write transaction; it holds the tenant actor; negative = off")
		maxRows         = flag.Int("max-result-rows", 100_000, "max rows per read response (/query, read-only /tx); negative = off")
		maxBytes        = flag.Int64("max-result-bytes", 64<<20, "max estimated bytes per response, reads and write transactions; negative = off")
		memFrac         = flag.Float64("mem-fraction", 0.9, "share of the cgroup memory limit for the Go soft limit plus the SQLite hard heap limit (GOMEMLIMIT in the environment wins for Go)")
		sqliteFrac      = flag.Float64("sqlite-heap-fraction", 0.4, "share of the cgroup memory limit for the SQLite hard heap limit")
		sqliteHard      = flag.Int64("sqlite-heap-limit", 0, "SQLite hard heap limit in bytes, process wide (0 = -sqlite-heap-fraction of the cgroup limit, negative = off)")
		sqliteSoft      = flag.Int64("sqlite-soft-heap-limit", 0, "SQLite soft heap limit in bytes (0 = 80% of the hard limit, negative = the hard limit)")
		cacheKiB        = flag.Int("sqlite-cache-kib", 0, "page cache bound per SQLite connection in KiB (0 = default, negative = SQLite default)")
		usageTopN       = flag.Int("usage-top-n", 20, "tenants with the most read plus write time that get their own series in /metrics (negative = none)")
		usageEvery      = flag.Duration("usage-interval", 10*time.Second, "sample period of the per-tenant usage rates")
		usageHalf       = flag.Duration("usage-half-life", time.Minute, "half-life of the decayed per-tenant usage rates")
		interior        = flag.Bool("interior-reads", envBool("HL_INTERIOR_READS", false), "serve read-only /tx requests that set \"interior\" without the durability wait, fenced to this incarnation (default off; off serves them as ordinary parked reads, which is the rollback). Only for reads whose result decides a write of the same caller and is shown to no one")
		authMode        = flag.String("auth-mode", envOr("HL_AUTH_MODE", "off"), "API authentication: off, token, or enforce")
		authToken       = flag.String("auth-token", envOr("HL_AUTH_TOKEN", ""), "static bearer token for auth-mode=token")
		authTokenFile   = flag.String("auth-token-file", envOr("HL_AUTH_TOKEN_FILE", ""), "file containing static bearer token for auth-mode=token")
		authIssuer      = flag.String("auth-issuer", envOr("HL_AUTH_ISSUER", ""), "trusted JWT issuer")
		authBackend     = flag.String("auth-backend-id", envOr("HL_AUTH_BACKEND_ID", ""), "this backend's UUID")
		authFile        = flag.String("auth-jwks-file", envOr("HL_AUTH_JWKS_FILE", ""), "public JWKS file")
		authURL         = flag.String("auth-jwks-url", envOr("HL_AUTH_JWKS_URL", ""), "public JWKS URL")
		authUpstream    = flag.String("auth-upstream-audience", envOr("HL_AUTH_UPSTREAM_AUDIENCE", ""), "upstream metadata audience (default hoglake)")
		scopedNamespace = flag.Bool("scoped-namespace", envBool("HL_SCOPED_NAMESPACE", false), "enable scoped namespace reads on the API listener")
		scopedFields    = flag.String("scoped-namespace-predicate-fields", envOr("HL_SCOPED_NAMESPACE_PREDICATE_FIELDS", ""), "exact comma-separated predicate fields for scoped namespace reads")
		rsProfile       = flag.String("scoped-namespace-read-session-profile", envOr("HL_SCOPED_NAMESPACE_READ_SESSION_PROFILE", ""), "enable dedicated read-session JWT verification on the scoped namespace route (empty = off)")
		rsTargets       = flag.String("scoped-namespace-read-session-remote-targets", envOr("HL_SCOPED_NAMESPACE_READ_SESSION_REMOTE_TARGETS", ""), "two comma-separated remote storage targets for the dedicated read-session profile")
		rsRegion        = flag.String("scoped-namespace-read-session-region", envOr("HL_SCOPED_NAMESPACE_READ_SESSION_REGION", ""), "exact AWS region for caller-credential manifest reads")
		rsEndpoint      = flag.String("scoped-namespace-read-session-s3-endpoint", envOr("HL_SCOPED_NAMESPACE_READ_SESSION_S3_ENDPOINT", ""), "optional HTTPS S3 endpoint URL for caller-credential manifest reads")
		rsPathStyle     = flag.Bool("scoped-namespace-read-session-s3-path-style", envBool("HL_SCOPED_NAMESPACE_READ_SESSION_S3_PATH_STYLE", false), "use path-style S3 requests for caller-credential manifest reads")
		rsReadOnlyNs    = flag.String("scoped-namespace-read-only-patterns", envOr("HL_SCOPED_NAMESPACE_READ_ONLY_PATTERNS", ""), "optional comma-separated case-insensitive regexes blocking all mutations on matching namespaces")
		rsProtectedNs   = flag.String("scoped-namespace-protected-schema-patterns", envOr("HL_SCOPED_NAMESPACE_PROTECTED_SCHEMA_PATTERNS", ""), "optional comma-separated case-insensitive regexes blocking schema create/drop on matching namespaces")
	)
	flag.Parse()
	metricsAddr, err := metricsAddress(*addr, *metricsPort)
	if err != nil {
		log.Fatal(err)
	}
	var predicateFields []string
	if *scopedFields != "" {
		predicateFields = strings.Split(*scopedFields, ",")
	}
	readSession, readSessionS3, err := buildReadSessionConfig(*rsProfile, *rsTargets, *bucket, *prefix, *rsRegion, *rsEndpoint, *rsPathStyle)
	if err != nil {
		log.Fatal(err)
	}
	if readSession != nil {
		if *rsReadOnlyNs != "" {
			readSession.ReadOnlyNamespaces = strings.Split(*rsReadOnlyNs, ",")
		}
		if *rsProtectedNs != "" {
			readSession.ProtectedSchemaLifecycle = strings.Split(*rsProtectedNs, ",")
		}
	}
	auth, err := hoglite.NewJWTAuth(context.Background(), hoglite.AuthConfig{
		Mode: *authMode, Token: *authToken, TokenFile: *authTokenFile,
		Issuer: *authIssuer, BackendID: *authBackend, JWKSFile: *authFile, JWKSURL: *authURL,
		UpstreamAudience: *authUpstream, ScopedNamespaceEnabled: *scopedNamespace,
		ScopedNamespacePredicateFields: predicateFields, ReadSession: readSession,
	})
	if err != nil {
		log.Fatal(err)
	}
	// Log the effective settings before storage initialization.
	log.Printf("-compress=%v -delta-checkpoints=%v -interior-reads=%v", *compress, *deltaCkpt, *interior)
	// memory caps first: before any tenant opens (memory.go). A cap that
	// cannot be set stops the start; -sqlite-heap-limit=-1 opts out of
	// the SQLite cap.
	plan, err := hoglite.StartMemoryCaps(hoglite.MemoryConfig{
		Fraction: *memFrac, SQLiteFraction: *sqliteFrac, SQLiteHard: *sqliteHard, SQLiteSoft: *sqliteSoft})
	if err != nil {
		log.Fatal(err)
	}
	log.Print(plan)
	log.Print(hoglite.EffectiveMemory())
	if *bucket == "" {
		log.Fatal("-bucket / HL_BUCKET required")
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}
	// standard retry mode: adaptive mode's client-side rate limiter blocks
	// unrelated tenants on one SlowDown, and it never refills its retry
	// quota on success (upstream bug aws-sdk-go-v2#3550). hoglite wraps
	// every S3 call in its own deadline and in-order ack pipeline, so the
	// SDK retry quota only turns long S3 slowness into permanent-looking
	// errors. Disable it; the enclosing deadlines bound every attempt.
	cfg.RetryMaxAttempts = 10
	cfg.Retryer = func() aws.Retryer {
		return retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxAttempts = 10
			o.RateLimiter = ratelimit.None
		})
	}
	// two clients, so a burst of WAL-segment PUTs cannot starve manifest
	// CAS and heartbeats. Both share one bucket; isolation comes from the
	// separate retryers and HTTP pools.
	// two clients, so a burst of WAL-segment PUTs cannot starve manifest
	// CAS and heartbeats. Both share one bucket; isolation comes from the
	// separate retryers and HTTP pools. BuildableClient keeps the SDK's
	// timeouts and TLS/proxy defaults; only the pool sizes differ.
	ctrlCli := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
			t.MaxIdleConns = 64
			t.MaxIdleConnsPerHost = 64
		})
	})
	dataCli := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
			t.MaxIdleConns = 256
			t.MaxIdleConnsPerHost = 256
		})
	})
	// the lease heartbeat gets its own client: a manifest or segment storm
	// must never starve the fence
	leaseCli := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
			t.MaxIdleConns = 8
			t.MaxIdleConnsPerHost = 8
		})
	})
	store := hoglite.NewStore(ctrlCli, *bucket, *prefix)
	store = store.WithDataPlane(dataCli, *bucket)
	store = store.WithLeasePlane(leaseCli)
	if *dataBkt != "" && *dataBkt != *bucket {
		store = store.WithDataPlane(dataCli, *dataBkt)
	}

	// storage-format gate: never serve a prefix whose layout belongs to a
	// different build. A rolling deploy across formats fails fast here
	// instead of split-braining (old pods write t/, new pods write <hh>/t/).
	v, found, err := store.ReadFormatMarker(ctx)
	if err != nil {
		log.Fatalf("format marker: %v", err)
	}
	if !found {
		// no marker: either a fresh prefix or one written by a pre-marker
		// build. Refuse to claim a prefix that has old-layout data unless
		// the operator explicitly overrides. Check BOTH layouts: sharded
		// (<hh>/t/) and pre-shard (t/).
		ids, lerr := store.ListTenantIDs(ctx)
		if lerr != nil {
			log.Fatalf("format marker: list tenants: %v", lerr)
		}
		oldKeys, lerr := store.ListPrefix(ctx, strings.Trim(*prefix, "/")+"/t/")
		if lerr != nil {
			log.Fatalf("format marker: list old layout: %v", lerr)
		}
		if (len(ids) > 0 || len(oldKeys) > 0) && !*forceFormat {
			log.Fatalf("prefix %q has data (%d tenants, %d old-layout keys) but no FORMAT marker. Use a fresh prefix, or -force-format to adopt it as format %s", *prefix, len(ids), len(oldKeys), hoglite.FormatVersion)
		}
		if err := store.WriteFormatMarker(ctx, hoglite.FormatVersion); err != nil {
			log.Fatalf("write format marker: %v", err)
		}
	} else if v != hoglite.FormatVersion {
		log.Fatalf("prefix %q is format %s, this build serves %s: deploy with a fresh prefix or migrate", *prefix, v, hoglite.FormatVersion)
	}

	opts := hoglite.DefaultOpts()
	opts.Lease = time.Duration(*leaseMs) * time.Millisecond
	opts.HeartbeatEvery = time.Duration(*hbMs) * time.Millisecond
	if opts.HeartbeatEvery <= 0 {
		log.Fatal("-heartbeat-ms must be > 0")
	}
	if opts.HeartbeatEvery*3 >= opts.Lease {
		log.Fatalf("-heartbeat-ms (%v) must be well under -lease-ms (%v): the gate margin is lease/3", opts.HeartbeatEvery, opts.Lease)
	}
	opts.BatchWindow = time.Duration(*batchMs) * time.Millisecond
	opts.Compress = *compress
	if !*deltaCkpt {
		opts.DeltaMaxChain = 0
	}
	if *maxQueries > 0 {
		opts.PodMaxQueries = *maxQueries
	}
	if *maxReaders > 0 {
		opts.MaxReaders = *maxReaders
	}
	opts.PodMaxParkedBytes = *maxParked
	// zero keeps the default, negative turns a guard off (TenantOpts)
	opts.QueryTimeout = *queryTO
	opts.WriteTimeout = *writeTO
	opts.MaxResultRows = *maxRows
	opts.MaxResultBytes = *maxBytes
	opts.CacheKiB = *cacheKiB
	opts.UsageTopN = *usageTopN
	opts.UsageInterval = *usageEvery
	opts.UsageHalfLife = *usageHalf
	opts.InteriorReads = *interior
	if opts.WriteTimeout < 0 || opts.WriteTimeout >= 60*time.Second {
		log.Printf("WARNING: -write-timeout %v: a write holds the tenant actor; the actor watchdog fails a tenant over after about 70s without progress", opts.WriteTimeout)
	}
	ctrl := hoglite.ControllerOpts{Enabled: *whaleRate > 0, ScanEvery: 15 * time.Second,
		WhaleThreshold: *whaleRate, SustainedScans: 2, Dwell: 5 * time.Minute}
	// fencing arithmetic: the last PUT an owner can start is at
	// owner_until - lease/3; it completes by +PutTimeout. An acquirer lists
	// segments at owner_until + SkewMargin. Require the completion to
	// precede the list, or late writes could land in a dead gen AFTER the
	// new owner already replayed it.
	if opts.PutTimeout >= opts.Lease/3+opts.SkewMargin {
		log.Printf("WARNING: fencing margin violated: PutTimeout %v must be < lease/3 + skew %v", opts.PutTimeout, opts.SkewMargin)
	}
	metrics := newDaemonMetrics()
	mgr := hoglite.NewManagerSat(store, *prefix, *id, *class, *dir, opts, *maxOpen, metrics, ctrl, *satCommitMs*1000, *satInflight)
	if *sweep {
		sw := hoglite.NewSweeper(mgr, store, *prefix, opts, metrics)
		go sw.Run(ctx)
	}

	peers := map[string]string{}
	for _, p := range strings.Split(*peersFl, ",") {
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) == 2 {
			peers[kv[0]] = strings.TrimRight(kv[1], "/")
		}
	}
	srv := hoglite.NewServer(mgr, peers).WithAuth(auth)
	if readSession != nil {
		srv = srv.WithReadSessionS3(readSessionS3)
	}

	httpSrv := &http.Server{Addr: *addr, Handler: srv.Handler()}
	var metricsSrv *http.Server
	if metricsAddr != "" {
		metricsSrv = &http.Server{Addr: metricsAddr, Handler: srv.MetricsHandler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			log.Printf("metrics-only listener on %s", metricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatal(err)
			}
		}()
	}
	go func() {
		log.Printf("hoglited %s class=%s listening on %s bucket=%s prefix=%s", *id, *class, *addr, *bucket, *prefix)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	s := <-sig
	log.Printf("signal %v: checkpoint+release all tenants", s)
	done := make(chan struct{})
	go func() { mgr.ShutdownAll(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		log.Printf("drain timed out; exiting anyway")
	}
	if err := httpSrv.Shutdown(context.Background()); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	if metricsSrv != nil {
		if err := metricsSrv.Shutdown(context.Background()); err != nil {
			log.Printf("metrics shutdown: %v", err)
		}
	}
}

func buildReadSessionConfig(profile, targetsCSV, bucket, prefix, region, endpoint string, pathStyle bool) (*hoglite.ReadSessionConfig, hoglite.ReadSessionS3Config, error) {
	if profile == "" {
		return nil, hoglite.ReadSessionS3Config{}, nil
	}
	var targets []string
	if targetsCSV != "" {
		targets = strings.Split(targetsCSV, ",")
	}
	rs := &hoglite.ReadSessionConfig{
		Profile:       profile,
		RemoteTargets: targets,
		Bucket:        bucket,
		Prefix:        prefix,
		Region:        region,
	}
	rsS3 := hoglite.ReadSessionS3Config{
		BaseEndpoint: endpoint,
		UsePathStyle: pathStyle,
	}
	if err := hoglite.ValidateReadSessionS3Config(rsS3); err != nil {
		return nil, hoglite.ReadSessionS3Config{}, err
	}
	return rs, rsS3, nil
}

func defaultID() string {
	h, _ := os.Hostname()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%d-%s", h, os.Getpid(), hex.EncodeToString(b))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// envBool uses the same Boolean spellings as flag.Bool.
// An unset or empty variable uses def. An invalid value stops startup.
func envBool(k string, def bool) bool {
	raw := os.Getenv(k)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "hoglited: %s: %v\n", k, err)
		os.Exit(2)
	}
	return v
}

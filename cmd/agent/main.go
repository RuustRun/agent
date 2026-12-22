// Command agent is the Ruust host agent: a single static Go binary deployed to
// workload hosts. It implements the pull-based reconciliation loop from the
// build plan (phase 1).
//
// The agent needs no inbound ports. It polls the control plane on an interval
// with jitter, diffs desired state against the containers it owns on the host
// (those carrying the ruust.blob label prefix), converges (start missing, stop
// extra, restart unhealthy or crashed), and reports actual state back. If the
// control plane is unreachable the agent keeps the existing containers running
// and simply retries on the next tick: workloads keep running when the control
// plane is down. Every operation is idempotent and safely retryable.
//
// Configuration comes from the environment, with a token read from disk:
//
//	RUUST_CONTROL_PLANE_URL   base URL of the control plane (for example
//	                          https://cp.eu-west.ruust.internal)
//	RUUST_HOST_ID             this host's id
//	RUUST_HOST_TOKEN          bearer token (inline), or
//	RUUST_HOST_TOKEN_FILE     path to a file holding the token (default
//	                          /etc/ruust/host.token)
//	RUUST_REGION              region slug, for structured logging only
//	RUUST_POLL_INTERVAL       base poll interval (default 10s)
//	RUUST_POLL_JITTER         max extra random delay per tick (default 3s)
//
// British English throughout. No em dashes. The customer-facing unit is an Egg;
// "Blob" is internal only and never logged in a way a customer would read.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/RuustRun/agent/internal/build"
	"github.com/RuustRun/agent/internal/cgroups"
	"github.com/RuustRun/agent/internal/contract"
	"github.com/RuustRun/agent/internal/dbbackup"
	"github.com/RuustRun/agent/internal/dbimport"
	"github.com/RuustRun/agent/internal/docker"
	"github.com/RuustRun/agent/internal/hostcap"
	"github.com/RuustRun/agent/internal/hostfacts"
	"github.com/RuustRun/agent/internal/ingress"
	"github.com/RuustRun/agent/internal/provision"
	"github.com/RuustRun/agent/internal/reconcile"
	"github.com/RuustRun/agent/internal/shaping"
)

// agentVersion is the version string reported to the control plane. Set via
// -ldflags "-X main.agentVersion=..." at build time.
var agentVersion = "dev"

// config holds the resolved runtime configuration.
type config struct {
	controlPlaneURL string
	hostID          string
	hostToken       string
	region          string
	pollInterval    time.Duration
	pollJitter      time.Duration

	// Ingress: the local Caddy admin API, where the agent serves the on-demand
	// TLS ask endpoint, how Caddy reaches Egg containers, and the ask URL Caddy
	// calls (reachable from the Caddy container).
	//
	// ingressEnabled gates all of it: only a node provisioned as an ingress node
	// (RUUST_CADDY_ADMIN explicitly set, which enroll-node.sh does only under
	// RUUST_WITH_INGRESS) runs Caddy. A workload or build host never terminates
	// ingress, so it must not try to configure a Caddy that is not there (which
	// would log a connection-refused every tick forever).
	ingressEnabled bool
	caddyAdminURL  string
	ingressAskAddr string
	upstreamHost   string
	askEndpoint    string
	localTLS       bool
}

func main() {
	// Tee the agent's own logs to a bounded ring as well as stdout, so recent
	// agent output can be shipped with status reports and streamed in the console.
	logs := newLogRing(300)
	logger := slog.New(slog.NewJSONHandler(io.MultiWriter(os.Stdout, logs), &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// Subcommands. `provision` is the root host-provisioning reconciler, run by its own
	// systemd unit on a timer, separately from the main loop. It needs no Docker and must
	// not touch the self-update probation counter (which tracks main-loop boots), so it
	// dispatches before anything else.
	if len(os.Args) > 1 && os.Args[1] == "provision" {
		os.Exit(runProvision(logger))
	}

	// If we just self-updated, count this boot before doing anything that could
	// fail: a bad build that crashes during startup still increments the attempt
	// count, and after a few tries we roll back to the previous binary. Must be the
	// first thing in main so a crash in config or Docker setup is still counted.
	handleUpdateProbation(logger)

	cfg, err := loadConfig()
	if err != nil {
		logger.Error("invalid configuration", "err", err)
		os.Exit(1)
	}

	log := logger.With("hostId", cfg.hostID, "regionId", cfg.region, "agentVersion", agentVersion)
	log.Info("Ruust agent starting",
		"controlPlaneUrl", cfg.controlPlaneURL,
		"pollInterval", cfg.pollInterval.String(),
		"pollJitter", cfg.pollJitter.String(),
	)

	dcli, err := docker.NewEngineClient()
	if err != nil {
		// A missing Docker daemon is fatal at start, but the loop below tolerates
		// a control plane that is down.
		log.Error("cannot reach the Docker daemon", "err", err)
		os.Exit(1)
	}
	defer func() { _ = dcli.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	a := &agent{
		cfg:      cfg,
		docker:   dcli,
		http:     &http.Client{Timeout: 15 * time.Second},
		migHTTP:  &http.Client{Timeout: 10 * time.Minute},
		stats:    cgroups.NewReader(),
		log:      log,
		logs:     logs,
		ingress:  ingress.New(cfg.caddyAdminURL, cfg.upstreamHost, cfg.askEndpoint, cfg.localTLS, log),
		builder:  build.New(),
		importer: dbimport.New(),

		restartLimiter:    reconcile.NewCrashLoopLimiter(reconcile.DefaultMaxCrashRestarts, reconcile.DefaultCrashCooldown),
		egressUnshapeable: map[string]bool{},
	}
	// The Backuper relays snapshots to and from a Vault through the control-plane
	// staging endpoints, host-token authorised (see backupUpload/backupDownload).
	a.backuper = dbbackup.New(dbbackup.Relay{Upload: a.backupUpload, Download: a.backupDownload})

	// Serve the on-demand TLS ask endpoint that Caddy calls before issuing a
	// certificate. Only an ingress node runs it; a workload or build host has no
	// Caddy to call it, so it never binds the port. A failure to bind is logged but
	// not fatal (ingress just will not issue new certs until it is reachable).
	if cfg.ingressEnabled {
		go func() {
			mux := http.NewServeMux()
			mux.HandleFunc("/ask", a.ingress.AskHandler())
			if err := http.ListenAndServe(cfg.ingressAskAddr, mux); err != nil {
				log.Warn("ingress ask endpoint stopped", "err", err)
			}
		}()
	}

	a.run(ctx)
	log.Info("Ruust agent stopped")
}

// agent bundles the loop's dependencies.
type agent struct {
	cfg    config
	docker docker.Client
	http   *http.Client
	stats  *cgroups.Reader

	log     *slog.Logger
	logs    *logRing
	ingress *ingress.Reconciler

	// builder builds host-placement (BYO) Egg images locally, so the customer's
	// source and build never leave their own machine.
	builder *build.Builder
	// Set each tick by the host-side build phase and consumed by reportStatus: the
	// build report to ship for a workload, plus (for one still building or failed)
	// the identity to synthesise a container health entry when there is no container
	// yet. Reset at the start of every tick.
	buildReports  map[string]*contract.BuildReport
	pendingBuilds map[string]pendingBuild

	// importer runs one-off data imports into a database Egg's own container
	// (pg_dump of an external source piped into the Egg's local psql). importReports
	// is set each tick and consumed by reportStatus, keyed by workload id.
	importer      *dbimport.Importer
	importReports map[string]*contract.ImportReport

	// backuper captures and restores snapshots of a database Egg (pg_dump to a
	// durable host file, and restore back). backupReports is set each tick and
	// consumed by reportStatus, keyed by workload id.
	backuper      *dbbackup.Backuper
	backupReports map[string]*contract.BackupReport

	// appliedVersion is the last desired-state version the agent successfully
	// converged to. It lets the agent no-op cheaply whilst the hash is unchanged.
	appliedVersion string

	// shellActive tracks interactive shell sessions currently being handled (keyed by
	// session id), so a session that lingers in desired-state until closed is only ever
	// bridged once. Written from goroutines, so a sync.Map.
	shellActive sync.Map

	// logSince tracks, per container ID, the timestamp of the newest log line
	// already shipped, so each report carries only new output (incremental). The
	// poll loop is single-goroutine, so this needs no lock.
	logSince map[string]string

	// migHTTP is a separate HTTP client with a generous timeout for migration
	// snapshot transfers, which can be far larger and slower than a normal
	// control-plane call. The default a.http (15s) would abort a big dump.
	migHTTP *http.Client

	// migrationDone guards against re-running a migration role already completed in
	// this process (keyed "<migrationId>:<role>"), so a report that raced the control
	// plane's state transition does not re-snapshot or re-restore. Poll loop is
	// single-goroutine, so this needs no lock.
	migrationDone map[string]bool

	// diskUsage caches the last measured volume usage per container id, so du runs at
	// most once per diskMeasureTTL per container rather than on every status report.
	diskUsage map[string]diskSample

	// shapedEgress records the egress rate cap (bytes/second, 0 = uncapped) currently
	// applied to each container id, so egress reconciliation only runs tc when a
	// container's cap or identity actually changes. Poll loop is single-goroutine, so
	// this needs no lock.
	shapedEgress map[string]int64

	// rebootIssued is set once this process has issued a reboot for the current request,
	// so we do not spam `systemctl reboot` on every tick whilst the box is shutting down.
	// A fresh process after the reboot starts false, and the boot-time check then keeps
	// it from rebooting again (the request predates the new boot). Single-goroutine loop.
	rebootIssued bool

	// rebootFailures counts consecutive failed reboot attempts for the CURRENT request, so a
	// reboot the box cannot perform (for example polkit denies it) is retried a few times and
	// then abandoned rather than fired on every poll forever. rebootError carries the last
	// failure to the control plane so an operator can see why the box never rebooted.
	// rebootHandledAt is the RebootRequestedAt value we last acted on, so a changed request
	// (cleared, or a fresh timestamp) resets all of this and is retried afresh.
	// Single-goroutine loop.
	rebootFailures  int
	rebootError     string
	rebootHandledAt string

	// restartLimiter caps how many times a crashed container is restarted before it is left
	// stopped (cracked), so a hard crash-loop cannot bounce forever and churn its neighbours.
	restartLimiter *reconcile.CrashLoopLimiter

	// egressUnshapeable records container ids whose netns the agent cannot enter to apply tc
	// (a host where the agent lacks the privilege), so the failure is logged once per
	// container rather than on every poll. Pruned when the container is gone.
	egressUnshapeable map[string]bool

	// latestAgentUpdate is the agent-update pin from the most recent desired-state poll:
	// the expected binary hash per arch, delivered over the authenticated channel. The
	// self-update path reads it to verify a download against a hash that did not travel
	// beside the binary. nil until the first poll (self-update then falls back to the
	// published .sha256). Written in tick and read in maybeSelfUpdate, both on the single
	// poll-loop goroutine, so it needs no lock.
	latestAgentUpdate *contract.AgentUpdate
}

// diskSample is a cached volume-usage measurement (bytes) and when it was taken.
type diskSample struct {
	at    time.Time
	bytes int64
}

// diskMeasureTTL bounds how often the (heavier) du runs per container.
const diskMeasureTTL = 60 * time.Second

// run drives the poll loop until the context is cancelled. Each tick fires after
// the base interval plus a random jitter, which spreads load across a fleet so
// hosts do not stampede the control plane in lockstep.
func (a *agent) run(ctx context.Context) {
	// We reached the run loop, so startup succeeded. If we are on probation after a
	// self-update, commit it once we have stayed up for the probation window, which
	// clears the rollback state and makes the new build permanent.
	go func() {
		select {
		case <-ctx.Done():
		case <-time.After(updateCommitWindow):
			commitUpdate(a.log)
		}
	}()

	// Check for a newer build shortly after starting, then periodically. This is
	// how the fleet updates itself after a deploy, with no operator action.
	a.maybeSelfUpdate(ctx)

	ticks := 0
	for {
		delay := a.cfg.pollInterval + jitter(a.cfg.pollJitter)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			a.safeTick(ctx)
			ticks++
			if ticks%updateCheckEveryTicks == 0 {
				a.maybeSelfUpdate(ctx)
			}
		}
	}
}

// updateCheckEveryTicks spaces out the self-update probe so it is cheap: at the
// default 10s poll that is roughly every five minutes.
const updateCheckEveryTicks = 30

// safeTick runs one tick and recovers from any panic, so a single bad cycle (a
// converge bug, an ingress hiccup, a malformed desired state) can never crash the
// agent. The loop keeps going, existing containers keep running, and the next tick
// tries again. This is the agent's core self-healing property; systemd is the
// backstop if the process ever does exit.
func (a *agent) safeTick(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			a.log.Error("tick panicked; recovered and continuing",
				"panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
		}
	}()
	a.tick(ctx)
}

// maybeSelfUpdate checks whether the control plane is serving a newer agent build
// and, if so, downloads it, atomically replaces this binary, and exits so systemd
// restarts into the new version. Pull-based and best effort: any failure is logged
// and the agent keeps running the current build. The control plane advertises the
// current version in the X-Ruust-Agent-Version header on the download endpoint.
func (a *agent) maybeSelfUpdate(ctx context.Context) {
	url := fmt.Sprintf("%s/downloads/ruust-agent-linux-%s",
		strings.TrimRight(a.cfg.controlPlaneURL, "/"), runtime.GOARCH)

	head, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return
	}
	hres, err := a.http.Do(head)
	if err != nil {
		a.log.Warn("self-update check failed", "err", err)
		return
	}
	target := hres.Header.Get("X-Ruust-Agent-Version")
	_ = hres.Body.Close()
	// Nothing to do when the control plane advertises no version, the same version,
	// or a placeholder dev build (never auto-replace a hand-built dev binary).
	if target == "" || target == agentVersion || agentVersion == "dev" {
		return
	}

	self, err := selfPath()
	if err != nil {
		a.log.Warn("self-update: cannot resolve own path", "err", err)
		return
	}
	// Do not re-fetch a version that already failed and was rolled back on this node.
	// We wait for a different (presumably fixed) build to be served.
	if quarantinedVersions(self)[target] {
		a.log.Warn("self-update: target is quarantined after a previous failed update, skipping", "target", target)
		return
	}

	a.log.Info("newer agent build available, self-updating", "from", agentVersion, "to", target)

	get, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	res, err := a.http.Do(get)
	if err != nil {
		a.log.Warn("self-update download failed", "err", err)
		return
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		a.log.Warn("self-update download bad status", "status", res.StatusCode)
		return
	}

	// Integrity: verify the download against the sha256 the control plane PINNED over the
	// authenticated desired-state channel (host-token, TLS), which an attacker on the open
	// download path cannot have chosen. Pinning is MANDATORY: with no authenticated pin for
	// this version and architecture we do NOT update. We never trust a checksum fetched
	// beside the binary on the open path, so a tampered or corrupt binary is never exec'd as
	// root. The control plane always pins (it serves no "latest"), so a missing pin means an
	// older or racing control plane, and holding on the current build is the safe outcome.
	expected, authenticated := pinnedUpdateHash(a.latestAgentUpdate, target, runtime.GOARCH)
	if !authenticated {
		a.log.Warn("self-update: no control-plane-pinned hash for this version/arch, skipping (pinning is mandatory)")
		return
	}
	a.log.Info("self-update: verifying against the control-plane-pinned hash")

	// Write to a temp file in the SAME directory so the rename is atomic on one
	// filesystem, then swap it into place over the running binary (allowed on Linux
	// even while executing: the open handle keeps the old inode until exit).
	tmp, err := os.CreateTemp(filepath.Dir(self), ".ruust-agent-*")
	if err != nil {
		a.log.Warn("self-update: temp file failed", "err", err)
		return
	}
	tmpName := tmp.Name()
	// Hash the bytes as they are written, so we never re-read the file to verify.
	hash := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, hash), res.Body); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		a.log.Warn("self-update: write failed", "err", err)
		return
	}
	_ = tmp.Close()
	if got := hex.EncodeToString(hash.Sum(nil)); !strings.EqualFold(got, expected) {
		_ = os.Remove(tmpName)
		a.log.Warn("self-update: checksum mismatch, refusing to install", "expected", expected, "got", got)
		return
	}
	if err := os.Chmod(tmpName, 0o755); err != nil {
		_ = os.Remove(tmpName)
		a.log.Warn("self-update: chmod failed", "err", err)
		return
	}
	// Keep the current binary and write a probation marker BEFORE swapping, so if the
	// new build fails to stay up, handleUpdateProbation can roll back to this one.
	if err := copyFile(self, self+prevBinarySuffix); err != nil {
		_ = os.Remove(tmpName)
		a.log.Warn("self-update: could not keep previous binary, skipping for safety", "err", err)
		return
	}
	if b, merr := json.Marshal(updateState{FromVersion: agentVersion, ToVersion: target}); merr == nil {
		_ = os.WriteFile(self+updateStateSuffix, b, 0o600)
	}

	if err := os.Rename(tmpName, self); err != nil {
		_ = os.Remove(tmpName)
		_ = os.Remove(self + prevBinarySuffix)
		_ = os.Remove(self + updateStateSuffix)
		a.log.Warn("self-update: swap failed", "err", err)
		return
	}

	a.log.Info("agent updated, restarting into new build (on probation)", "version", target)
	os.Exit(0) // systemd (Restart=always) brings it straight back on the new binary.
}

// isHexSha256 reports whether s is exactly 64 lowercase hex characters.
func isHexSha256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// pinnedUpdateHash returns the control-plane-pinned expected sha256 for a self-update,
// taken from the authenticated desired-state, and true when one applies. It applies only
// when the pin names the same version the download endpoint is serving (so the hash and
// the bytes are the same build) and carries a well-formed digest for this architecture.
// Otherwise it returns ("", false) and the caller falls back to the published checksum.
func pinnedUpdateHash(au *contract.AgentUpdate, targetVersion, goarch string) (string, bool) {
	if au == nil || au.Version == "" || au.Version != targetVersion {
		return "", false
	}
	h := strings.ToLower(au.Sha256.For(goarch))
	if !isHexSha256(h) {
		return "", false
	}
	return h, true
}

// tick performs one poll-diff-converge-report cycle. It never returns an error:
// a control plane that is down, or a converge that partly fails, is logged and
// retried next tick, whilst existing containers keep running.
func (a *agent) tick(ctx context.Context) {
	desired, changed, err := a.fetchDesiredState(ctx)
	if err != nil {
		// Control plane unreachable or erroring: keep running, try again later.
		a.log.Warn("could not fetch desired state, keeping current containers running", "err", err)
		return
	}

	// Remember the authenticated agent-update pin for the self-update path, which runs
	// on its own cadence and verifies a download against this hash rather than one
	// fetched beside the binary. Absent (older control plane) leaves it nil.
	a.latestAgentUpdate = desired.AgentUpdate

	if changed {
		a.log.Info("desired state changed, converging", "version", desired.Version, "workloads", len(desired.Workloads))
	}

	// Fetch the out-of-band secrets and attach the decrypted env to each workload
	// before converging, so Create injects them. A secrets failure must not stop
	// reconciliation: log and proceed. Values are never logged.
	if secrets, tokens, importURLs, serr := a.fetchSecrets(ctx); serr != nil {
		a.log.Warn("could not fetch secrets, proceeding without updated env", "err", serr)
	} else {
		for i := range desired.Workloads {
			if env, ok := secrets[desired.Workloads[i].ID]; ok {
				desired.Workloads[i].EnvValues = env
			}
			if tok, ok := tokens[desired.Workloads[i].ID]; ok {
				desired.Workloads[i].BuildToken = tok
			}
			if src, ok := importURLs[desired.Workloads[i].ID]; ok {
				desired.Workloads[i].ImportSourceURL = src
			}
		}
	}

	// Stop any build the control plane cancelled (a customer/admin cancel, or a newer
	// deploy that superseded it). Best-effort and idempotent: an unknown or finished
	// deployment is a no-op. Done before the build phase so a cancelled build is not
	// re-launched and a running one is torn down promptly.
	for _, id := range desired.CancelledDeploymentIDs {
		a.builder.Cancel(id)
	}

	// Host-side build phase (bring your own host). For any workload whose image the
	// control plane asked us to build locally, ensure it is built (async) before it
	// can run. A workload still building, or whose build failed, is held out of the
	// reconcile below since there is nothing to run yet; its build progress is
	// reported on the status endpoint.
	desired.Workloads = a.runHostBuilds(ctx, desired.Workloads)

	// Reconcile actual against desired on EVERY tick, not only when the desired
	// version changes. The version hash tells us when the control plane has moved
	// something, but a container can also drift on the host on its own: killed by
	// hand, crashed, or OOM killed. Converge diffs actual against desired and only
	// acts on drift, so an unchanged desired state with no drift is a cheap no-op
	// (a single container list), whilst a missing or unhealthy container is healed
	// here. This is what makes a hand-killed container come back.
	plan, cerr := reconcile.ConvergeGoverned(ctx, a.docker, desired, a.restartLimiter)
	for _, step := range plan.Steps {
		// blobId is internal; it is safe in host-side structured logs but must
		// never be rendered to a customer.
		a.log.Info("converge step", "action", string(step.Action), "workloadId", step.WorkloadID, "blobId", step.BlobID)
	}
	// Log each Egg the crash-loop cap has just slowed down, exactly once. It stays cracked and
	// is retried once per cooldown until it comes up (or a redeploy rolls it to a fresh
	// container); the status report carries restartLimited so the control plane can tell the
	// customer it is no longer restarting on every tick.
	for _, c := range a.restartLimiter.TakeNewlyLimited() {
		a.log.Warn("crash-restart limit reached, retrying Egg on the slow cadence",
			"workloadId", c.WorkloadID, "blobId", c.BlobID, "restarts", a.restartLimiter.Attempts(c.ID))
	}
	if cerr != nil {
		// Partial failure: do not advance appliedVersion, so the next tick retries.
		a.log.Error("converge encountered errors, will retry next tick", "err", cerr)
	} else {
		a.appliedVersion = desired.Version
	}

	// Database Egg migrations, if any. Run AFTER converge so a quiescing source's
	// serving container is already stopped before we snapshot its volume. Best effort
	// and idempotent: a failure is reported and retried next tick, and never blocks
	// the rest of the loop.
	a.handleMigrations(ctx, desired)

	// Data imports, if any. Run AFTER converge so the target database container is up
	// (an import loads into a running container). Async and idempotent: each import id
	// runs once per process and progress is reported on the status endpoint.
	a.runImports(ctx, desired.Workloads)

	// Backups, if any (capture or restore). Also AFTER converge, since both run
	// against the running database container. Async and idempotent per backup id.
	a.runBackups(ctx, desired.Workloads)

	// Reconcile ingress: for every Egg that is published (a web Egg, PublishPort > 0)
	// and has at least one hostname, register a Caddy route that load-balances across
	// the host ports of its live replicas, and refresh the ask allow-list. Replicas
	// bind ephemeral host ports the control plane does not know in advance, so we read
	// the live ports back from Docker rather than trusting the spec. A failure here
	// must not stop the workload loop; it is logged and retried.
	//
	// Only an ingress node does this: a workload or build host runs no Caddy, so it
	// must not try to configure one (that would log a connection-refused every tick).
	if a.cfg.ingressEnabled {
		actual, lerr := a.docker.List(ctx)
		if lerr != nil {
			a.log.Warn("could not list containers for ingress", "err", lerr)
		} else {
			portsByWorkload := make(map[string][]int)
			for _, c := range actual {
				// Only route to a replica that is up AND passing its health check (List
				// reports a running-but-unhealthy container as Starting, so Running means
				// healthy). This is what makes a roll zero-downtime: a still-booting new
				// replica is not an upstream until it is healthy, and the old healthy
				// replica keeps serving until then, so requests never hit a dead or
				// not-yet-ready backend.
				if c.PublishedPort > 0 && c.State == contract.StateRunning {
					portsByWorkload[c.WorkloadID] = append(portsByWorkload[c.WorkloadID], c.PublishedPort)
				}
			}
			routes := make([]ingress.Route, 0, len(desired.Workloads))
			for _, w := range desired.Workloads {
				if w.PublishPort > 0 && len(w.Hostnames) > 0 {
					// An Egg with no healthy replica keeps its route with no upstreams, so
					// ingress answers its hostnames with a holding page (503) rather than
					// refusing the TLS handshake (which a fronting Cloudflare shows as 525).
					routes = append(routes, ingress.Route{Hostnames: w.Hostnames, UpstreamPorts: portsByWorkload[w.ID], ProxiedHostnames: w.ProxiedHostnames})
				}
			}
			// Honour the customer ingress toggle: an explicit false tears the routes down
			// (Caddy stays up but serves nothing, so the host runs its Eggs privately with
			// no public front door). Absent (nil) or true serves them, so an older control
			// plane that sends no flag keeps working. cfg.ingressEnabled above means Caddy
			// exists on this host at all.
			if desired.IngressEnabled != nil && !*desired.IngressEnabled {
				routes = nil
			}
			// Operator ingress hardening (timeouts, body cap), out of the version hash.
			var ingressLimits *contract.IngressConfig
			if desired.HostConfig != nil {
				ingressLimits = desired.HostConfig.Ingress
			}
			if err := a.ingress.Reconcile(ctx, routes, ingressLimits); err != nil {
				a.log.Warn("could not reconcile ingress", "err", err)
			}
		}
	}

	// Apply the per-Egg network egress rate caps (network fair use). Out of the
	// version hash, so this never rolls a workload; it only shapes the running
	// containers' netns and self-heals across restarts. Runs on every host (not just
	// ingress nodes), and only touches tc when a container's cap actually changes.
	a.reconcileEgress(ctx, desired.HostConfig)

	// Bridge any pending interactive shell sessions for workloads on this host. Each runs
	// in its own goroutine and does not block convergence or the status report.
	a.handleShellSessions(ctx, desired.ShellSessions)

	a.reportStatus(ctx, a.appliedVersion)

	// An admin-requested reboot is the last thing we act on, so this tick's status
	// (carrying our current uptime) reaches the control plane first. maybeReboot only
	// reboots when the request post-dates our boot, so it never loops after the box
	// comes back up.
	a.maybeReboot(desired)
}

// maybeReboot reboots the host when the control plane has requested one that post-dates
// the current boot. Idempotent: once the box has rebooted, its boot time is after the
// request, so this is a no-op and the control plane clears the flag on the next report.
func (a *agent) maybeReboot(desired contract.DesiredState) {
	req := desired.RebootRequestedAt
	// A changed request (cleared, or a fresh timestamp) resets our per-request state so the
	// new one is retried from scratch and the old failure no longer clings to the report.
	if req != a.rebootHandledAt {
		a.rebootHandledAt = req
		a.rebootIssued = false
		a.rebootFailures = 0
		a.rebootError = ""
	}
	if req == "" || a.rebootIssued {
		return
	}
	reqAt, err := time.Parse(time.RFC3339, req)
	if err != nil {
		a.log.Warn("ignoring reboot request with unparseable timestamp", "value", req)
		return
	}
	// Boot time on our own clock. If the request predates it, the box has already
	// rebooted since it was asked for, so there is nothing to do.
	uptime := hostfacts.Detect().UptimeSeconds
	bootedAt := time.Now().Add(-time.Duration(uptime) * time.Second)
	if !reqAt.After(bootedAt) {
		return
	}
	a.log.Warn("reboot requested by control plane, rebooting host", "requestedAt", req)
	// systemctl on a systemd host. The process is terminated by a successful reboot, so we
	// do not wait on the result of a success; a failure returns and we handle it.
	out, cmdErr := exec.Command("systemctl", "reboot").CombinedOutput()
	if cmdErr == nil {
		a.rebootIssued = true // the box is going down; do not fire again.
		a.rebootError = ""
		return
	}
	// The reboot did not run. The usual cause on a box where the agent is not uid 0 is polkit
	// "interactive authentication required". Retrying that on every poll forever spams the
	// journal and never succeeds, so try a few times then give up: report the error, latch
	// rebootIssued so we stop, and leave it to the control plane to expire the stale request.
	a.rebootFailures++
	a.rebootError = strings.TrimSpace(string(out))
	if a.rebootError == "" {
		a.rebootError = cmdErr.Error()
	}
	a.log.Error("reboot command failed", "err", cmdErr, "out", a.rebootError, "attempt", a.rebootFailures)
	if a.rebootFailures >= maxRebootAttempts {
		a.rebootIssued = true // give up: stop retrying this request every poll.
		a.log.Error("giving up on reboot after repeated failures; control plane will clear the request",
			"attempts", a.rebootFailures)
	}
}

// maxRebootAttempts bounds how many times the agent fires systemctl reboot for one request
// before abandoning it. A box that cannot reboot (a privilege gap) never succeeds, so a small
// cap stops the every-poll retry; the control plane also expires the stale request.
const maxRebootAttempts = 3

// fetchDesiredState performs GET /api/v1/hosts/:id/desired-state. It returns the
// desired state, whether the version differs from the last applied version, and
// any error. The changed flag short-circuits the expensive converge path.
func (a *agent) fetchDesiredState(ctx context.Context) (contract.DesiredState, bool, error) {
	url := fmt.Sprintf("%s/api/%s/hosts/%s/desired-state", strings.TrimRight(a.cfg.controlPlaneURL, "/"), contract.APIVersion, a.cfg.hostID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return contract.DesiredState{}, false, err
	}
	a.authorise(req)

	resp, err := a.http.Do(req)
	if err != nil {
		return contract.DesiredState{}, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return contract.DesiredState{}, false, fmt.Errorf("desired-state returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var desired contract.DesiredState
	if err := json.NewDecoder(resp.Body).Decode(&desired); err != nil {
		return contract.DesiredState{}, false, fmt.Errorf("decoding desired state: %w", err)
	}
	if desired.Version == "" {
		return contract.DesiredState{}, false, fmt.Errorf("desired state has no version hash")
	}

	changed := desired.Version != a.appliedVersion
	return desired, changed, nil
}

// pendingBuild is the identity of a host-built workload that has no container yet
// (still building, or its build failed), so reportStatus can synthesise a health
// entry to carry the build report.
type pendingBuild struct {
	blobID string
	state  contract.ContainerState
}

// runHostBuilds ensures the local image for every host-built (BYO) workload before
// it can run. It returns the workloads that are ready to reconcile now: those with
// no build directive, plus those whose image is already built. Workloads still
// building or whose build failed are held back (nothing to run yet) and their
// progress is recorded for the next status report. Resets the per-tick build state.
func (a *agent) runHostBuilds(ctx context.Context, workloads []contract.WorkloadSpec) []contract.WorkloadSpec {
	a.buildReports = map[string]*contract.BuildReport{}
	a.pendingBuilds = map[string]pendingBuild{}

	// The image currently serving each workload, so a rebuild can keep the old
	// container up until the new image finishes building (no downtime). Best effort.
	serving := map[string]string{}
	if actual, err := a.docker.List(ctx); err == nil {
		for _, c := range actual {
			if c.State == contract.StateRunning || c.State == contract.StateStarting {
				serving[c.WorkloadID] = c.ImageRef
			}
		}
	}

	ready := make([]contract.WorkloadSpec, 0, len(workloads))
	for _, w := range workloads {
		if w.Build == nil {
			ready = append(ready, w)
			continue
		}
		built, report := a.builder.Ensure(ctx, w.Build, w.EnvValues, w.BuildToken)
		if report != nil {
			a.buildReports[w.ID] = report
		}
		// Build-only job (dedicated build host): build and push the image, but never
		// run a container here. Always record progress so the control plane can flip
		// the deployment; never add it to the run set.
		if w.Build.PushTo != "" {
			state := contract.StateBuilding
			if report != nil && report.Status == "failed" {
				state = contract.StateCrashed
			} else if built {
				state = contract.StateStopped // built and pushed; a build host runs nothing
			}
			a.pendingBuilds[w.ID] = pendingBuild{blobID: w.BlobID, state: state}
			continue
		}
		if built {
			ready = append(ready, w) // image present locally: run it on the normal path
			continue
		}
		// New image not ready yet. If an old container is already serving this
		// workload (a rebuild), keep it running on its current image until the build
		// finishes, so there is no downtime. Otherwise (an initial deploy) hold the
		// workload back until the image exists.
		if img, ok := serving[w.ID]; ok && img != w.Build.ImageTag {
			kept := w
			kept.ImageRef = img
			kept.Build = nil
			ready = append(ready, kept)
			continue
		}
		state := contract.StateBuilding
		if report != nil && report.Status == "failed" {
			state = contract.StateCrashed
		}
		a.pendingBuilds[w.ID] = pendingBuild{blobID: w.BlobID, state: state}
	}
	return ready
}

// runImports processes any pending data imports for database Eggs on this host. For
// each workload carrying an import directive and a source URL, once its container is
// running, it starts (or continues) the async import and records the progress report
// for reportStatus to ship. The target database must be up (an import loads into a
// running container), so a workload still starting is skipped this tick and retried.
func (a *agent) runImports(ctx context.Context, workloads []contract.WorkloadSpec) {
	a.importReports = map[string]*contract.ImportReport{}

	// The running container for each workload, so we exec into the right one.
	running := map[string]string{} // workloadID -> containerID
	if actual, err := a.docker.List(ctx); err == nil {
		for _, c := range actual {
			if c.State == contract.StateRunning {
				running[c.WorkloadID] = c.ID
			}
		}
	}

	for _, w := range workloads {
		if w.Import == nil || w.ImportSourceURL == "" {
			continue
		}
		cID, ok := running[w.ID]
		if !ok {
			continue // container not up yet; retry next tick once it is running
		}
		_, report := a.importer.Ensure(ctx, cID, w.Import, w.ImportSourceURL)
		if report != nil {
			a.importReports[w.ID] = report
		}
	}
}

// runBackups processes any pending backup capture/restore for database Eggs on this
// host. For each workload carrying a backup directive, once its container is running,
// it starts (or continues) the async job and records the progress report for
// reportStatus to ship. The database must be up (both dump and restore run against
// the running container), so a workload still starting is skipped this tick.
func (a *agent) runBackups(ctx context.Context, workloads []contract.WorkloadSpec) {
	a.backupReports = map[string]*contract.BackupReport{}

	running := map[string]string{} // workloadID -> containerID
	if actual, err := a.docker.List(ctx); err == nil {
		for _, c := range actual {
			if c.State == contract.StateRunning {
				running[c.WorkloadID] = c.ID
			}
		}
	}

	for _, w := range workloads {
		if w.Backup == nil {
			continue
		}
		cID, ok := running[w.ID]
		if !ok {
			continue // container not up yet; retry next tick once it is running
		}
		_, report := a.backuper.Ensure(ctx, cID, w.BlobID, w.Backup)
		if report != nil {
			a.backupReports[w.ID] = report
		}
	}
}

// fetchSecrets performs GET /api/v1/hosts/:id/secrets and returns the decrypted
// env per workload as "KEY=VALUE" lines, any short-lived git clone token for a
// private host-built repo, and any external source connection string for an
// in-progress data import. This is the out-of-band half of secret delivery; the
// values, token and source URL are used and never logged.
func (a *agent) fetchSecrets(ctx context.Context) (map[string][]string, map[string]string, map[string]string, error) {
	url := fmt.Sprintf("%s/api/%s/hosts/%s/secrets", strings.TrimRight(a.cfg.controlPlaneURL, "/"), contract.APIVersion, a.cfg.hostID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	a.authorise(req)

	resp, err := a.http.Do(req)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, nil, nil, fmt.Errorf("secrets returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var sr contract.SecretsResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return nil, nil, nil, fmt.Errorf("decoding secrets: %w", err)
	}

	out := make(map[string][]string, len(sr.Workloads))
	tokens := make(map[string]string)
	importURLs := make(map[string]string)
	for _, w := range sr.Workloads {
		lines := make([]string, 0, len(w.Env))
		for k, v := range w.Env {
			lines = append(lines, k+"="+v)
		}
		sort.Strings(lines) // deterministic order so Create is stable
		out[w.WorkloadID] = lines
		if w.BuildToken != "" {
			tokens[w.WorkloadID] = w.BuildToken
		}
		if w.ImportSourceURL != "" {
			importURLs[w.WorkloadID] = w.ImportSourceURL
		}
	}
	return out, tokens, importURLs, nil
}

// reconcileEgress applies the per-Egg network egress rate caps from hostConfig using
// Linux tc inside each container's netns (network fair use). It runs on every tick
// but only invokes tc when a container's cap or identity has actually changed, so a
// steady state is free. A nil hostConfig/egress (an older control plane) leaves any
// existing shaping untouched; enforce=false tears it down. This never rolls a
// workload: it only shapes the running containers.
func (a *agent) reconcileEgress(ctx context.Context, hc *contract.HostConfig) {
	if hc == nil || hc.Egress == nil {
		return // Older control plane, or nothing to say: leave shaping as-is.
	}
	if !shaping.Available() {
		return // Non-Linux dev build, or a host missing tc/nsenter: no-op.
	}
	containers, err := a.docker.List(ctx)
	if err != nil {
		a.log.Warn("could not list containers for egress shaping", "err", err)
		return
	}
	if a.shapedEgress == nil {
		a.shapedEgress = make(map[string]int64)
	}

	// Desired ceiling per workload (bytes/s, 0 = uncapped). With enforce off, every
	// workload is treated as uncapped so any existing shaping is removed.
	want := map[string]int64{}
	if hc.Egress.Enforce {
		for _, ec := range hc.Egress.Caps {
			want[ec.WorkloadID] = ec.BytesPerSecond
		}
	}

	seen := map[string]bool{}
	for _, c := range containers {
		if c.State != contract.StateRunning || c.PID <= 0 {
			continue
		}
		seen[c.ID] = true
		bps := want[c.WorkloadID] // 0 when uncapped or enforce is off
		if a.shapedEgress[c.ID] == bps {
			continue // Already at the desired rate for this exact container.
		}
		if a.egressUnshapeable[c.ID] {
			continue // Known-unshapeable on this host: do not retry or re-log every poll.
		}
		var serr error
		if bps > 0 {
			serr = shaping.Apply(ctx, c.PID, bps)
		} else {
			serr = shaping.Clear(ctx, c.PID)
		}
		if serr != nil {
			if isNetnsPermissionError(serr) {
				// The agent cannot enter this container's netns to run tc (a host where it is
				// not privileged enough, for example not uid 0 / no CAP_SYS_PTRACE). Retrying
				// never fixes it, so mark the container and log ONCE rather than on every poll.
				// The per-Egg rate cap is simply not enforced here until the host is
				// reprovisioned; abuse accounting and the firewall caps still apply.
				a.egressUnshapeable[c.ID] = true
				a.log.Warn("egress shaping unavailable on this host (cannot enter container netns); per-Egg rate cap not enforced",
					"workloadId", c.WorkloadID, "err", serr)
				continue
			}
			a.log.Warn("egress shaping failed", "workloadId", c.WorkloadID, "bytesPerSecond", bps, "err", serr)
			continue
		}
		a.shapedEgress[c.ID] = bps
	}
	// Forget containers that are gone (their netns, and any qdisc, went with them).
	for id := range a.shapedEgress {
		if !seen[id] {
			delete(a.shapedEgress, id)
		}
	}
	for id := range a.egressUnshapeable {
		if !seen[id] {
			delete(a.egressUnshapeable, id)
		}
	}
}

// isNetnsPermissionError reports whether an egress-shaping error is the host-privilege kind
// (the agent cannot enter the container netns), which will not resolve on retry, as opposed
// to a transient tc failure worth retrying next poll.
func isNetnsPermissionError(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "permission denied") || strings.Contains(s, "operation not permitted")
}

// statusReadConcurrency bounds how many containers' stats and logs are read at once
// for a status report, and statusReadTimeout caps each container's reads, so the report
// (which is the host's heartbeat) stays well inside the control plane's down window.
const (
	statusReadConcurrency = 8
	statusReadTimeout     = 8 * time.Second
)

// reportStatus performs POST /api/v1/hosts/:id/status with per-container health,
// restart counts and cgroup usage. A failure here is logged and swallowed: the
// control plane's dead-host timer will notice, and the next tick tries again.
func (a *agent) reportStatus(ctx context.Context, appliedVersion string) {
	containers, err := a.docker.List(ctx)
	if err != nil {
		a.log.Warn("could not list containers for status report", "err", err)
		return
	}

	if a.logSince == nil {
		a.logSince = make(map[string]string)
	}

	// Stats and new log lines for every container, read concurrently and each under its
	// own timeout. Read one after another, a stats sample costs 2 to 3 seconds and a log
	// read on an oversized log file over 20, so a host with a few busy Eggs took over a
	// minute to report and its heartbeat tripped the control plane's down alert. A slow
	// container now costs at most statusReadTimeout and never holds up the others: its
	// usage is zero and its log cursor stays put, so the lines are picked up next tick.
	type sample struct {
		usage contract.CgroupUsage
		logs  []contract.LogLine
	}
	samples := make([]sample, len(containers))
	sem := make(chan struct{}, statusReadConcurrency)
	var wg sync.WaitGroup
	for i, c := range containers {
		since := a.logSince[c.ID]
		wg.Add(1)
		go func(i int, c docker.Container, since string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			rctx, cancel := context.WithTimeout(ctx, statusReadTimeout)
			defer cancel()
			// A stats or log hiccup for one container must not sink the whole report.
			usage, uerr := a.docker.Stats(rctx, c.ID)
			if uerr != nil {
				a.log.Warn("could not read container stats", "workloadId", c.WorkloadID, "err", uerr)
				usage = contract.CgroupUsage{}
			}
			// Ship only log lines newer than the last report.
			logs, lerr := a.docker.Logs(rctx, c.ID, since)
			if lerr != nil {
				a.log.Warn("could not read container logs", "workloadId", c.WorkloadID, "err", lerr)
				logs = nil
			}
			samples[i] = sample{usage: usage, logs: logs}
		}(i, c, since)
	}
	wg.Wait()

	health := make([]contract.ContainerHealth, 0, len(containers))
	for i, c := range containers {
		usage, logs := samples[i].usage, samples[i].logs
		if n := len(logs); n > 0 {
			a.logSince[c.ID] = logs[n-1].Ts // advance the cursor to the newest line
		}

		// Volume usage for a stateful Egg, on a slower cadence than the poll (du is
		// heavier than a stats read). Zero for a web Egg (no volume) or a cycle where
		// it was not re-measured; omitted from the JSON so it never clobbers the last
		// known figure on the control plane.
		health = append(health, contract.ContainerHealth{
			WorkloadID:     c.WorkloadID,
			BlobID:         c.BlobID,
			State:          c.State,
			Healthy:        c.Healthy,
			RestartCount:   a.restartLimiter.Attempts(c.ID),
			RestartLimited: a.restartLimiter.Limited(c.ID),
			Usage:          usage,
			DiskBytes:      a.measureDisk(ctx, c.ID),
			Logs:           logs,
		})
	}

	// Host-side build reports. When the built container is already running, the
	// report rides on its existing health entry; when it is still building or its
	// build failed there is no container, so synthesise a health entry to carry the
	// report and the mapped lifecycle. Cleared after use so a report without a fresh
	// tick does not resend.
	if len(a.buildReports) > 0 {
		for i := range health {
			if r, ok := a.buildReports[health[i].WorkloadID]; ok {
				health[i].Build = r
				delete(a.buildReports, health[i].WorkloadID)
			}
		}
		for wid, r := range a.buildReports {
			pb := a.pendingBuilds[wid]
			health = append(health, contract.ContainerHealth{
				WorkloadID: wid,
				BlobID:     pb.blobID,
				State:      pb.state,
				Usage:      contract.CgroupUsage{},
				Build:      r,
			})
		}
		a.buildReports = nil
		a.pendingBuilds = nil
	}

	// Release-command reports (e.g. migrations). The release runs synchronously during
	// Create, so a successful one rides on the now-running container's health entry; a
	// failed release leaves no new container, so its report attaches to an old container
	// still serving (a redeploy) or, failing that, a synthesised crashed entry. The report
	// carries its deploymentId, so the control plane attaches the outcome to the exact
	// deployment that ran it. Drained once, so a report is sent a single time.
	if rel := a.docker.TakeReleaseReports(); len(rel) > 0 {
		for i := range health {
			if r, ok := rel[health[i].WorkloadID]; ok {
				health[i].Release = r
				delete(rel, health[i].WorkloadID)
			}
		}
		for wid, r := range rel {
			health = append(health, contract.ContainerHealth{
				WorkloadID: wid,
				State:      contract.StateCrashed,
				Usage:      contract.CgroupUsage{},
				Release:    r,
			})
		}
	}

	// Data-import reports. The import loads into a RUNNING container, so its report
	// always rides on that container's existing health entry (no synthetic entry
	// needed). Cleared after use so a report without a fresh tick does not resend.
	if len(a.importReports) > 0 {
		for i := range health {
			if r, ok := a.importReports[health[i].WorkloadID]; ok {
				health[i].Import = r
				delete(a.importReports, health[i].WorkloadID)
			}
		}
		a.importReports = nil
	}

	// Backup reports (capture/restore), same as imports: they run against a RUNNING
	// container, so the report rides on its existing health entry.
	if len(a.backupReports) > 0 {
		for i := range health {
			if r, ok := a.backupReports[health[i].WorkloadID]; ok {
				health[i].Backup = r
				delete(a.backupReports, health[i].WorkloadID)
			}
		}
		a.backupReports = nil
	}

	// Detect the host's real capacity every heartbeat, so a resized VPS is picked
	// up on the next tick. A detection miss returns 0 and is omitted from the JSON,
	// so it never overwrites a known-good value on the control plane.
	cpuCores, totalRamMb := hostcap.Detect()
	diskTotalGb, diskFreeGb := hostcap.DetectDisk()

	// OS and patch facts for the operator fleet view. Cheap facts are read each
	// tick; the security-update check is cached inside hostfacts and refreshed only
	// every few hours.
	facts := hostfacts.Detect()

	status := contract.HostStatus{
		HostID:          a.cfg.hostID,
		AgentVersion:    agentVersion,
		AppliedVersion:  appliedVersion,
		CpuCores:        cpuCores,
		TotalRamMb:      totalRamMb,
		DiskTotalGb:     diskTotalGb,
		DiskFreeGb:      diskFreeGb,
		OSName:          facts.OSName,
		OSVersion:       facts.OSVersion,
		Kernel:          facts.Kernel,
		SecurityUpdates: facts.SecurityUpdates,
		RebootRequired:  facts.RebootRequired,
		UptimeSeconds:   facts.UptimeSeconds,
		RolledBack:      quarantinedList(),
		RebootError:     a.rebootError,
		Containers:      health,
		AgentLogs:       a.logs.snapshot(),
		// Whether this host can hard-enforce per-volume disk quotas (xfs + prjquota).
		// nil on a dev box (not probed); a real true/false on a Linux host.
		QuotaEnforced: hostcap.QuotaEnforced(),
	}

	// Ingress health, only on a host that actually runs Caddy (an ingress node). The
	// probe is best-effort and never blocks the heartbeat; a workload-only host reports
	// no ingress at all, which the console shows as "not set up".
	if a.cfg.ingressEnabled && a.ingress != nil {
		ih := a.ingress.Health(ctx)
		status.Ingress = &ih
	}

	// Effective SSH state for the console badge. The main loop is unprivileged, so it
	// cannot run `sshd -T` itself; it reports what the root provision reconciler last wrote.
	// A fresh probe reports the effective password-auth + key count; no fresh probe (no
	// reconciler installed, or it stopped) reports reconcilerActive=false so the console can
	// flag the host rather than show a stale all-clear.
	if pwAuth, keyCount, ok := provision.ReportedSSHState(); ok {
		status.SSH = &contract.SSHReport{
			PasswordAuthEnabled: &pwAuth,
			OperatorKeyCount:    &keyCount,
			ReconcilerActive:    true,
		}
	} else {
		status.SSH = &contract.SSHReport{ReconcilerActive: false}
	}

	body, err := json.Marshal(status)
	if err != nil {
		a.log.Error("could not marshal status report", "err", err)
		return
	}

	url := fmt.Sprintf("%s/api/%s/hosts/%s/status", strings.TrimRight(a.cfg.controlPlaneURL, "/"), contract.APIVersion, a.cfg.hostID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		a.log.Error("could not build status request", "err", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	a.authorise(req)

	resp, err := a.http.Do(req)
	if err != nil {
		a.log.Warn("could not post status, control plane may be down", "err", err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		a.log.Warn("status report rejected", "status", resp.StatusCode)
	}
}

// authorise attaches the host bearer token. The token is never logged.
// measureDisk returns the on-disk usage (bytes) of a container's persistent volumes,
// cached per container for diskMeasureTTL so du stays off the hot path. Returns 0 when
// the container has no volume (a web Egg), the engine cannot measure it, or it was
// measured recently and the cache is warm but empty. A 0 is omitted from the report
// (omitempty), so it never clobbers the last known figure on the control plane.
func (a *agent) measureDisk(ctx context.Context, containerID string) int64 {
	du, ok := a.docker.(docker.DiskUsager)
	if !ok {
		return 0
	}
	if a.diskUsage == nil {
		a.diskUsage = make(map[string]diskSample)
	}
	if s, ok := a.diskUsage[containerID]; ok && time.Since(s.at) < diskMeasureTTL {
		return s.bytes
	}
	n, err := du.VolumeUsageBytes(ctx, containerID)
	if err != nil {
		a.log.Warn("could not measure volume usage", "err", err)
		return 0
	}
	a.diskUsage[containerID] = diskSample{at: time.Now(), bytes: n}
	return n
}

func (a *agent) authorise(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+a.cfg.hostToken)
	req.Header.Set("User-Agent", "ruust-agent/"+agentVersion)
}

// requireSecureURL rejects a control-plane URL that is not https, unless it points
// at localhost or an explicit opt-out (RUUST_ALLOW_INSECURE_CP=1) is set. The
// control plane is the agent's root of trust, so a remote http URL is refused.
func requireSecureURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("RUUST_CONTROL_PLANE_URL is not a valid URL: %w", err)
	}
	if u.Scheme == "https" {
		return nil
	}
	host := u.Hostname()
	if host == "localhost" || host == "127.0.0.1" || host == "::1" || os.Getenv("RUUST_ALLOW_INSECURE_CP") == "1" {
		return nil
	}
	return fmt.Errorf("RUUST_CONTROL_PLANE_URL must be https (got scheme %q)", u.Scheme)
}

// loadConfig resolves configuration from the environment and reads the host
// token from disk when a file path is given.
func loadConfig() (config, error) {
	cfg := config{
		controlPlaneURL: os.Getenv("RUUST_CONTROL_PLANE_URL"),
		hostID:          os.Getenv("RUUST_HOST_ID"),
		region:          os.Getenv("RUUST_REGION"),
		pollInterval:    durationEnv("RUUST_POLL_INTERVAL", 10*time.Second),
		pollJitter:      durationEnv("RUUST_POLL_JITTER", 3*time.Second),
		// An ingress node has RUUST_CADDY_ADMIN set; anything else runs no Caddy.
		ingressEnabled: os.Getenv("RUUST_CADDY_ADMIN") != "",
		caddyAdminURL:  envOr("RUUST_CADDY_ADMIN", "http://localhost:2019"),
		ingressAskAddr: envOr("RUUST_INGRESS_ASK_ADDR", ":9700"),
		upstreamHost:   envOr("RUUST_UPSTREAM_HOST", "host.docker.internal"),
		askEndpoint:    envOr("RUUST_ASK_ENDPOINT", "http://host.docker.internal:9700/ask"),
		// Production uses Let's Encrypt; set RUUST_INGRESS_LOCAL_TLS=1 for a local
		// single-box setup that must fall back to Caddy's internal self-signed CA.
		localTLS: os.Getenv("RUUST_INGRESS_LOCAL_TLS") == "1",
	}

	if cfg.controlPlaneURL == "" {
		return config{}, fmt.Errorf("RUUST_CONTROL_PLANE_URL is required")
	}
	// The control plane is the root of trust for self-update and everything else
	// the agent fetches, so require https. Allow http only for a localhost dev
	// control plane, or an explicit opt-out, never for a remote host.
	if err := requireSecureURL(cfg.controlPlaneURL); err != nil {
		return config{}, err
	}
	if cfg.hostID == "" {
		return config{}, fmt.Errorf("RUUST_HOST_ID is required")
	}

	token, err := loadToken()
	if err != nil {
		return config{}, err
	}
	cfg.hostToken = token
	return cfg, nil
}

// loadToken reads the host token from RUUST_HOST_TOKEN (inline) or from the file
// at RUUST_HOST_TOKEN_FILE (default /etc/ruust/host.token).
func loadToken() (string, error) {
	if inline := os.Getenv("RUUST_HOST_TOKEN"); inline != "" {
		return strings.TrimSpace(inline), nil
	}
	path := os.Getenv("RUUST_HOST_TOKEN_FILE")
	if path == "" {
		path = "/etc/ruust/host.token"
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading host token from %s: %w", path, err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("host token file %s is empty", path)
	}
	return token, nil
}

// envOr returns the environment value for key, or fallback when it is unset.
func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// durationEnv parses a duration from the environment, falling back to a default.
func durationEnv(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return fallback
	}
	return d
}

// jitter returns a uniformly random duration in [0, max), using crypto/rand so
// a whole fleet does not share a seeded PRNG and re-synchronise. A zero or
// negative max yields zero.
func jitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(max)))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64())
}

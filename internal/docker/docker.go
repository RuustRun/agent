// Package docker wraps the Docker Engine SDK behind a small interface, per the
// architecture plan (Docker Engine via the official SDK behind an interface).
// The reconcile loop depends only on the Client interface here, so it can be
// unit tested with a fake, whilst the concrete engineClient talks to a real
// Docker daemon.
//
// Every container the agent starts carries our label prefix (LabelPrefix) so we
// can enumerate exactly the containers we own and never touch anything else on
// the host. Every container is created with hard limits on every axis: memory,
// CPUs, PIDs, a read-only root filesystem, dropped capabilities,
// no-new-privileges, and a shared bridge with inter-container communication
// disabled so co-located Eggs cannot reach one another. Published ports bind to
// loopback by default, so an Egg is reachable only through the local ingress.
// There is deliberately no egress or bandwidth cap: egress is unmetered on every
// tier.
package docker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	"github.com/docker/go-connections/nat"
	"github.com/docker/go-units"

	"github.com/RuustRun/agent/internal/contract"
)

// LabelPrefix is the namespace for every label the agent sets on containers it
// owns. We only ever enumerate, start, stop or restart containers carrying this
// prefix.
const LabelPrefix = "ruust.blob"

// Label keys the agent stamps onto every container it owns.
const (
	// LabelManaged marks a container as owned by the Ruust agent.
	LabelManaged = LabelPrefix + ".managed"
	// LabelWorkloadID carries the WorkloadSpec.ID.
	LabelWorkloadID = LabelPrefix + ".workload"
	// LabelBlobID carries the internal Blob identifier (never shown to
	// customers).
	LabelBlobID = LabelPrefix + ".blobid"
	// LabelEggID carries the customer-facing Egg identifier.
	LabelEggID = LabelPrefix + ".eggid"
	// LabelVersion carries the desired-state version this container was created
	// for, so a changed spec forces a roll.
	LabelVersion = LabelPrefix + ".version"
	// LabelImageRef carries the image reference this container was created for.
	LabelImageRef = LabelPrefix + ".imageref"
	// LabelPort carries the port the app is expected to listen on, so the health
	// probe knows where to connect.
	LabelPort = LabelPrefix + ".port"
	// LabelHealthPath carries the HTTP path the health probe requests.
	LabelHealthPath = LabelPrefix + ".healthpath"
	// LabelHealthProbe carries how the container is health-checked: "http", "tcp" or
	// "running". Empty keeps the volume/port heuristic.
	LabelHealthProbe = LabelPrefix + ".healthprobe"
	// LabelReplica carries the 0-based replica index of this container within its
	// workload, so a single Egg can run several load-balanced replicas, each in its
	// own container with its own identity and (for web Eggs) its own host port.
	LabelReplica = LabelPrefix + ".replica"
)

// coopInternalSuffix is appended to an Egg's alias to give the documented
// <name>.coop.internal private hostname, alongside the bare name.
const coopInternalSuffix = ".coop.internal"

// networkAliases returns the DNS names a peered sibling can reach this Egg at on
// a shared private network: the bare Egg alias and the <name>.coop.internal form
// the docs describe. Both resolve to the same container. Returns nil for an empty
// alias.
func networkAliases(alias string) []string {
	if alias == "" {
		return nil
	}
	return []string{alias, alias + coopInternalSuffix}
}

// EggNetwork is the shared bridge every Egg container joins. Inter-container
// communication is disabled on it (enable_icc=false), so two Eggs co-located on
// the same host cannot reach each other over the internal network, whilst each
// Egg keeps unmetered outbound egress and its ingress through the published port.
// One shared network, rather than one per Egg, avoids exhausting Docker's default
// address pool at scale (a per-Egg network would run out at a few dozen Eggs).
const EggNetwork = "ruust-eggs"

// EggBridgeName is the fixed host bridge interface for EggNetwork. Pinning it
// (rather than letting Docker generate a br-<id> name) gives the host egress
// firewall a stable interface to match on, so it can block Egg traffic to the
// cloud metadata endpoint and the private network. See
// infra/provisioning/firewall/egg-egress.sh.
const EggBridgeName = "ruust-eggs0"

// Container is the agent's view of one running (or exited) container it owns.
// It is intentionally a small, SDK-independent shape so the reconcile package
// never imports the Docker SDK directly.
type Container struct {
	// ID is the Docker container ID.
	ID string
	// WorkloadID is the WorkloadSpec.ID this container serves.
	WorkloadID string
	// BlobID is the internal Blob identity of the Egg.
	BlobID string
	// EggID is the customer-facing Egg identity.
	EggID string
	// ImageRef is the image this container was created from.
	ImageRef string
	// SpecVersion is the desired-state version this container was created for.
	SpecVersion string
	// State is the low-level runtime state.
	State contract.ContainerState
	// Healthy reports the last observed health-check result.
	Healthy bool
	// RestartCount is the Docker-reported restart count.
	RestartCount int
	// CgroupPath is the absolute cgroup v2 path for this container, used to read
	// resource stats directly.
	CgroupPath string
	// ReplicaIndex is the 0-based replica index within the workload. A workload
	// running N replicas has containers with indices 0..N-1.
	ReplicaIndex int
	// PublishedPort is the host port this container's app port is published on (0
	// when it is not published, e.g. a database Egg). Ingress load-balances across
	// the published ports of a workload's live replicas.
	PublishedPort int
	// PID is the host PID of the container's init process (0 when not running or not
	// inspected). Used to enter the container's network namespace for egress shaping.
	PID int
	// Legacy is true for a container created by an older agent that predates replica
	// indexing (no replica label). It is always rolled so the fleet converges onto
	// the indexed naming.
	Legacy bool
}

// Client is the surface the reconcile loop depends on. It is deliberately
// narrow and idempotent: List reflects reality, and Ensure/Stop/Restart can be
// called repeatedly with the same arguments safely.
type Client interface {
	// List returns every container carrying our label prefix, running or not.
	List(ctx context.Context) ([]Container, error)
	// EnsureImage makes the image available locally. Idempotent. A digest-pinned ref
	// is pulled once and never again; a mutable TAG is re-checked, so a tag that has
	// moved upstream is picked up rather than served from a stale local copy.
	EnsureImage(ctx context.Context, imageRef string) error
	// Create creates and starts the given replica of a workload with hard limits on
	// every axis. It is idempotent by (workload, replica) identity: if a matching
	// container already exists for this spec version it is a no-op.
	Create(ctx context.Context, spec contract.WorkloadSpec, version string, replica int) (Container, error)
	// Stop stops and removes the container with the given ID immediately. Idempotent:
	// a missing container is treated as success.
	Stop(ctx context.Context, id string) error
	// Drain gracefully stops (SIGTERM, grace period) and removes a container that has
	// been superseded by a healthy replacement, so in-flight requests can finish. Used
	// for the old container in a zero-downtime rolling deploy. Idempotent.
	Drain(ctx context.Context, id string) error
	// Restart restarts the container with the given ID. Idempotent.
	Restart(ctx context.Context, id string) error
	// Stats returns current memory and CPU usage for a container, read via the
	// Docker Engine API so it works uniformly on Linux and on Docker Desktop
	// (macOS, Windows), where container cgroups are not on the host filesystem.
	Stats(ctx context.Context, id string) (contract.CgroupUsage, error)
	// Logs returns container output newer than `since` (an RFC3339 timestamp). If
	// `since` is empty a short tail is returned, so a first report is not a flood.
	// Read via the Docker Engine API so it works on Linux and Docker Desktop alike.
	Logs(ctx context.Context, id string, since string) ([]contract.LogLine, error)
	// TakeReleaseReports returns and clears the release-command outcomes captured since
	// the last call, keyed by workload ID, for the agent to attach to its status report.
	TakeReleaseReports() map[string]*contract.ReleaseReport
	// Shell runs an interactive PTY shell inside the given container, bridging stdin from
	// `in`, terminal output to `out`, and window resizes from `resize`. Blocks until the
	// shell exits or the context is cancelled. The CALLER must have authorised the
	// container; Shell does not itself authorise.
	Shell(ctx context.Context, containerID string, in io.Reader, out io.Writer, resize <-chan ShellResize) error
	// Close releases any underlying SDK resources.
	Close() error
}

// engineClient is the concrete implementation over the Docker Engine SDK.
type engineClient struct {
	cli *client.Client
	// publishHost is the host interface that published Egg ports bind to. It
	// defaults to loopback so an Egg is only reachable through a local ingress
	// (native Caddy on the host), never on the host's public IP where it would
	// bypass TLS. The secure production shape is native Caddy plus this loopback
	// default.
	//
	// RUUST_PUBLISH_HOST overrides it, but note the security cost: binding to
	// 0.0.0.0 or the bridge gateway republishes every Egg's port on an address
	// the containers themselves can reach, which lets one Egg reach another via
	// the host and DEFEATS the enable_icc isolation. Only widen this for local
	// development, and never to 0.0.0.0 on a host serving untrusted tenants.
	publishHost string

	// Release outcomes captured during Create (the release command runs synchronously
	// there), keyed by workload ID, awaiting the next status report. Guarded because
	// reconcile writes them and the status loop drains them on different goroutines.
	releaseMu      sync.Mutex
	releaseReports map[string]*contract.ReleaseReport
}

// NewEngineClient connects to the local Docker daemon using the environment
// (DOCKER_HOST and friends) and negotiates the API version so the agent
// tolerates daemon version skew.
func NewEngineClient() (Client, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("connecting to docker daemon: %w", err)
	}
	publishHost := os.Getenv("RUUST_PUBLISH_HOST")
	if publishHost == "" {
		publishHost = "127.0.0.1"
	}
	return &engineClient{
		cli:            cli,
		publishHost:    publishHost,
		releaseReports: map[string]*contract.ReleaseReport{},
	}, nil
}

// containerName builds a stable, idempotent container name from the workload
// identity so repeated Create calls collide by name rather than duplicating.
// containerName includes the desired-state version so a rolling deploy can run the
// new container BESIDE the old one for the same replica slot (they differ only by
// version), rather than having to stop the old before the new can take its name.
// This is what makes a zero-downtime, start-new-before-stop-old roll possible. It
// is still deterministic, so Create stays idempotent: the same (workload, replica,
// version) always maps to the same container.
func containerName(workloadID string, replica int, version string) string {
	if version == "" {
		return fmt.Sprintf("ruust-%s-%d", workloadID, replica)
	}
	return fmt.Sprintf("ruust-%s-%d-%s", workloadID, replica, version)
}

func (e *engineClient) List(ctx context.Context) ([]Container, error) {
	args := filters.NewArgs()
	args.Add("label", LabelManaged+"=true")

	summaries, err := e.cli.ContainerList(ctx, container.ListOptions{All: true, Filters: args})
	if err != nil {
		return nil, fmt.Errorf("listing containers: %w", err)
	}

	out := make([]Container, 0, len(summaries))
	for _, s := range summaries {
		replica, hasReplica := replicaFromLabels(s.Labels)
		c := Container{
			ID:           s.ID,
			WorkloadID:   s.Labels[LabelWorkloadID],
			BlobID:       s.Labels[LabelBlobID],
			EggID:        s.Labels[LabelEggID],
			ImageRef:     s.Labels[LabelImageRef],
			SpecVersion:  s.Labels[LabelVersion],
			State:        mapState(s.State),
			ReplicaIndex: replica,
			Legacy:       !hasReplica,
		}

		// Inspect for restart count, health, cgroup path and the published host port.
		// Inspection failing on a single container must not fail the whole reconcile,
		// so we degrade to the summary-derived fields.
		if info, ierr := e.cli.ContainerInspect(ctx, s.ID); ierr == nil {
			c.RestartCount = info.RestartCount
			c.State = mapInspectState(info)
			c.Healthy = e.probeHealth(ctx, info)
			// Up in Docker but not yet answering its health probe (still booting,
			// or bound to the wrong interface): report it as still hatching, not
			// hatched, so the Egg only goes live once it actually serves.
			if c.State == contract.StateRunning && !c.Healthy {
				c.State = contract.StateStarting
			}
			c.CgroupPath = cgroupPathFor(info)
			c.PublishedPort = publishedPortFrom(info)
			if info.State != nil {
				c.PID = info.State.Pid
			}
		}
		out = append(out, c)
	}
	return out, nil
}

// pinnedByDigest reports whether a ref names an exact image rather than a tag.
// repo@sha256:... can never change, so it is safe to serve from the local copy
// forever; repo:tag can, and routinely does.
func pinnedByDigest(imageRef string) bool {
	at := strings.LastIndex(imageRef, "@")
	return at > 0 && strings.Contains(imageRef[at+1:], ":")
}

func (e *engineClient) EnsureImage(ctx context.Context, imageRef string) error {
	_, _, inspectErr := e.cli.ImageInspectWithRaw(ctx, imageRef)
	havePresent := inspectErr == nil

	// A digest-pinned ref is immutable, so presence is proof of currency and a pull
	// would be pure waste on every converge.
	if havePresent && pinnedByDigest(imageRef) {
		return nil
	}

	// A TAG is mutable. Presence used to end the matter here, which meant a host that
	// pulled ghcr.io/ruustrun/postgres:16 months ago kept running those bytes however
	// many times the tag had been rebuilt since: upstream security patches reached the
	// registry and stopped there. Docker only transfers layers it does not already
	// have, so re-checking a tag that has not moved costs one manifest request.
	rc, err := e.cli.ImagePull(ctx, imageRef, types.ImagePullOptions{})
	if err != nil {
		// A registry that is unreachable, rate limiting or refusing auth must never
		// take out a host that already has a usable copy. Carry on with what we have
		// and let the next converge try again.
		if havePresent {
			return nil
		}
		return fmt.Errorf("pulling image %q: %w", imageRef, err)
	}
	defer func() { _ = rc.Close() }()
	// Drain the pull stream so the pull actually completes before we return.
	buf := make([]byte, 32*1024)
	for {
		_, rerr := rc.Read(buf)
		if rerr != nil {
			break
		}
	}
	return nil
}

// iccOption is the bridge option that turns off inter-container communication.
const iccOption = "com.docker.network.bridge.enable_icc"

// ensureEggNetwork makes sure the shared Egg bridge exists AND actually has
// inter-container communication disabled before a container joins it. It is
// idempotent and race-tolerant, and it fails loudly rather than silently
// attaching an Egg to a network that does not isolate it:
//
//   - A correct existing network (enable_icc=false) is a fast no-op.
//   - A pre-existing network WITHOUT isolation (an older agent, a manual create,
//     a leftover) is removed and recreated. Docker never reconfigures an existing
//     network's options, so trusting it would silently defeat isolation. If it
//     cannot be removed (containers still attached), we return an error.
//   - After creating, we read the network back and confirm the option applied,
//     so isolation is verified, never assumed.
func (e *engineClient) ensureEggNetwork(ctx context.Context) error {
	if existing, err := e.cli.NetworkInspect(ctx, EggNetwork, types.NetworkInspectOptions{}); err == nil {
		if existing.Options[iccOption] == "false" {
			return nil
		}
		// Exists but not isolated. Remove and recreate. Fail loud if we cannot.
		if rmErr := e.cli.NetworkRemove(ctx, EggNetwork); rmErr != nil {
			return fmt.Errorf(
				"egg network %q exists without inter-container isolation (enable_icc=%q) and could not be recreated: %w",
				EggNetwork, existing.Options[iccOption], rmErr,
			)
		}
	}

	if _, err := e.cli.NetworkCreate(ctx, EggNetwork, types.NetworkCreate{
		Driver:     "bridge",
		Attachable: true,
		// Not Internal: Eggs still need outbound egress, which is unmetered.
		Labels: map[string]string{LabelManaged: "true"},
		Options: map[string]string{
			// Inter-container communication off. Two Eggs on this bridge cannot
			// reach one another; each can still reach the internet.
			iccOption: "false",
			// Pin the host bridge interface name so the egress firewall has a
			// stable interface to match on (block metadata and RFC1918).
			"com.docker.network.bridge.name": EggBridgeName,
		},
	}); err != nil && !strings.Contains(strings.ToLower(err.Error()), "exists") {
		return fmt.Errorf("ensuring egg network %q: %w", EggNetwork, err)
	}

	// Verify isolation actually applied before any Egg joins (covers a losing
	// create race and any daemon that silently ignored the option).
	res, err := e.cli.NetworkInspect(ctx, EggNetwork, types.NetworkInspectOptions{})
	if err != nil {
		return fmt.Errorf("verifying egg network %q: %w", EggNetwork, err)
	}
	if res.Options[iccOption] != "false" {
		return fmt.Errorf(
			"egg network %q did not apply inter-container isolation (enable_icc=%q); refusing to place Eggs on it",
			EggNetwork, res.Options[iccOption],
		)
	}
	return nil
}

// privateBridgeName derives a stable host bridge interface name for a private
// network. It starts with "ruust" so the egress firewall's ruust+ match still
// covers it, and fits inside the 15-character interface name limit.
func privateBridgeName(networkName string) string {
	sum := sha256.Sum256([]byte(networkName))
	return "ruust-" + hex.EncodeToString(sum[:])[:9]
}

// ensurePrivateNetwork makes sure a per-customer private network exists. Unlike
// the shared Egg network, inter-container communication is LEFT ON, so a
// customer's own Eggs on this network can reach one another. Cross-tenant
// isolation is preserved because each customer's network is a separate bridge,
// and its egress is still filtered by the host firewall (the bridge is named with
// a ruust prefix so the firewall's ruust+ match covers it). Idempotent and
// race-tolerant.
func (e *engineClient) ensurePrivateNetwork(ctx context.Context, name string) error {
	if _, err := e.cli.NetworkInspect(ctx, name, types.NetworkInspectOptions{}); err == nil {
		return nil
	}
	if _, err := e.cli.NetworkCreate(ctx, name, types.NetworkCreate{
		Driver:     "bridge",
		Attachable: true,
		Labels:     map[string]string{LabelManaged: "true"},
		Options: map[string]string{
			// Ruust-prefixed interface so the egress firewall covers it. Inter-
			// container communication stays on (the default), so siblings talk.
			"com.docker.network.bridge.name": privateBridgeName(name),
		},
	}); err != nil && !strings.Contains(strings.ToLower(err.Error()), "exists") {
		return fmt.Errorf("ensuring private network %q: %w", name, err)
	}
	return nil
}

func (e *engineClient) Create(ctx context.Context, spec contract.WorkloadSpec, version string, replica int) (Container, error) {
	name := containerName(spec.ID, replica, version)

	// Idempotency: a container with this name is a no-op ONLY when it already runs
	// the desired version AND the desired image. The image check matters: a BYO
	// rebuild keeps the OLD image serving under the NEW version's name whilst it
	// builds (so there is no downtime), so once the new image is built this same
	// name is still present but running the wrong image. Without the image check
	// Create would see the matching version, return the old-image container, and the
	// new image would never deploy: converge would re-issue ActionStart every tick
	// forever (the deploy hangs on "building"). So if the version matches but the
	// image does not, fall through and replace it. A different version is likewise
	// replaced (a leftover from a partial previous run the caller did not stop).
	if existing, err := e.cli.ContainerInspect(ctx, name); err == nil {
		if existing.Config != nil &&
			existing.Config.Labels[LabelVersion] == version &&
			existing.Config.Labels[LabelImageRef] == spec.ImageRef {
			return e.toContainer(ctx, existing.ID), nil
		}
		_ = e.Stop(ctx, existing.ID)
	}

	if err := e.EnsureImage(ctx, spec.ImageRef); err != nil {
		return Container{}, err
	}

	// Release phase: run the Procfile release command once (e.g. migrations) with
	// this image, env and private networks, BEFORE the workload rolls, and abort the
	// roll if it fails, so new code never serves against an unmigrated database.
	if spec.ReleaseCommand != "" {
		if err := e.runRelease(ctx, spec); err != nil {
			return Container{}, fmt.Errorf("release command failed for workload %q: %w", spec.ID, err)
		}
	}

	// Base network: the shared, inter-container-isolated Egg bridge. Private
	// reachability comes only from the explicit peer networks joined after create,
	// so an Egg on the base bridge alone can reach no sibling. The deprecated
	// single-network form (NetworkName with no Networks) is still honoured for one
	// version of skew.
	netName := EggNetwork
	useLegacyNet := len(spec.Networks) == 0 && spec.NetworkName != ""
	if useLegacyNet {
		netName = spec.NetworkName
		if err := e.ensurePrivateNetwork(ctx, netName); err != nil {
			return Container{}, err
		}
	} else if err := e.ensureEggNetwork(ctx); err != nil {
		return Container{}, err
	}

	limits := spec.Limits
	// Capabilities to drop. Only default to dropping EVERYTHING when the field is
	// absent (a nil slice, i.e. an older control plane that does not send it). An
	// explicit empty list means "drop nothing", which is exactly what a database Egg
	// needs: the official Postgres/Redis images start as root, chown their data dir
	// and drop to their own user, so they require CHOWN/SETUID/SETGID. Turning an
	// empty list into ["ALL"] here was crashing every database Egg with
	// "chmod: Operation not permitted" / "failed switching to 'postgres'".
	dropped := limits.DroppedCaps
	if dropped == nil {
		dropped = []string{"ALL"}
	}

	labels := map[string]string{
		LabelManaged:    "true",
		LabelWorkloadID: spec.ID,
		LabelBlobID:     spec.BlobID,
		LabelEggID:      spec.EggID,
		LabelImageRef:   spec.ImageRef,
		LabelVersion:    version,
		LabelReplica:    strconv.Itoa(replica),
		// Recorded so the periodic health probe knows where and what to request.
		LabelPort:        strconv.Itoa(spec.Port),
		LabelHealthPath:  spec.HealthCheckPath,
		LabelHealthProbe: spec.HealthProbe,
	}

	// Env values are injected out of band: the agent fetched them from the secrets
	// endpoint and placed them on spec.EnvValues ("KEY=VALUE" lines). They are set
	// on the container here and never logged.
	//
	// The port contract: Ruust sets PORT so the app binds to the port we route to.
	// It is appended last, so it is authoritative even if a customer also set PORT
	// (the app must listen where the ingress and health check expect it). We do not
	// mutate spec.EnvValues.
	env := spec.EnvValues
	if spec.Port > 0 {
		env = append(append([]string{}, spec.EnvValues...), fmt.Sprintf("PORT=%d", spec.Port))
	}
	config := &container.Config{
		Image:  spec.ImageRef,
		Env:    env,
		Labels: labels,
	}
	// A database Egg (it has a persistent volume) gets a longer window to shut down
	// cleanly when stopped, by us or by the daemon at host shutdown (which waits for the
	// longest container stop timeout). Ten seconds, the default, can cut Postgres off
	// mid-checkpoint and leave it to crash recovery on the next start.
	if len(spec.Volumes) > 0 {
		config.StopTimeout = intptr(statefulStopTimeout)
	}

	hostConfig := &container.HostConfig{
		// The Egg joins its chosen network: the shared isolated bridge by default,
		// or its customer's private network when internal networking is on.
		NetworkMode: container.NetworkMode(netName),
		// Limits on every axis, enforced through cgroups v2.
		Resources: container.Resources{
			// memory.max: a hard ceiling. The container is killed if it exceeds it.
			Memory: int64(limits.MemoryMb) * int64(units.MiB),
			// cpu.weight: the guaranteed share under contention, proportional to the
			// tier's CPU floor. 1 vCPU == 1024 shares by convention; the daemon
			// converts shares to a cgroup v2 cpu.weight.
			CPUShares: int64(math.Round(limits.CpuFloor * 1024)),
			// cpu.max: the absolute burst ceiling the container may reach when the
			// host is idle. Bursting above the floor is never chargeable.
			NanoCPUs: int64(limits.CpuBurst * 1e9),
			// pids.max: a hard cap on process IDs, per tier.
			PidsLimit: int64ptr(int64(limits.PidsLimit)),
		},
		ReadonlyRootfs: limits.ReadOnlyRootfs,
		CapDrop:        dropped,
		SecurityOpt:    []string{"no-new-privileges"},
		// Restart policy is intentionally "no": the agent owns restart decisions
		// so it can count restarts and surface cracked Eggs, rather than letting
		// the daemon silently loop a crash.
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
		// There is deliberately no egress or bandwidth cap here. Egress is
		// unmetered on every tier. Rate-based fair use lives elsewhere (phase 6),
		// not as a hard cap on the container.
		//
		// Rotated logs. Without a cap the json-file log grows forever: a crash-looping
		// Egg wrote 1.5 GB, and because the daemon scans the whole file to honour the
		// status report's "since" cursor, every report for it took over 20 seconds and
		// the host's heartbeat slipped past the down threshold. The agent ships new lines
		// to the control plane every tick, so a small local window is all it needs.
		LogConfig: container.LogConfig{
			Type:   "json-file",
			Config: map[string]string{"max-size": logMaxSize, "max-file": logMaxFiles},
		},
	}

	// Persistent volumes for stateful Eggs (databases). Each is a named Docker
	// volume, created on demand and reused across recreations, so the data outlives
	// a redeploy or restart. A volume is writable even under a read-only rootfs, so
	// the engine's data dir works whilst the rest of the filesystem stays locked
	// down where the image allows it.
	for _, v := range spec.Volumes {
		if v.Name == "" || v.Path == "" {
			continue
		}
		hostConfig.Mounts = append(hostConfig.Mounts, mount.Mount{
			Type:   mount.TypeVolume,
			Source: v.Name,
			Target: v.Path,
		})
	}

	// Writable scratch (tmpfs) for a runtime that must write inside its own tree
	// whilst the root filesystem stays read-only: a Next.js prerender cache is the
	// usual case, and without it every revalidate fails with EROFS and caching is
	// silently lost.
	//
	// RAM backed and wiped on restart, which is what a cache should be. Mode 1777 so
	// an app running as a non-root user can write there. The size counts against the
	// container's memory limit; the control plane bounds the total against the Egg's
	// size before sending it, so an oversized cache is refused rather than arriving
	// as an OOM.
	//
	// The daemon adds nosuid, nodev and noexec to a tmpfs mount itself, so a writable
	// path cannot become a way to execute something new inside the container. Verified
	// on this API (type=tmpfs via Mounts): the mount lands as
	// `rw,nosuid,nodev,noexec,relatime,size=...` and the root filesystem stays
	// read-only. There is no field on TmpfsOptions to set those flags ourselves.
	for _, t := range spec.Tmpfs {
		if t.Path == "" || t.SizeMb <= 0 {
			continue
		}
		hostConfig.Mounts = append(hostConfig.Mounts, mount.Mount{
			Type:   mount.TypeTmpfs,
			Target: t.Path,
			TmpfsOptions: &mount.TmpfsOptions{
				SizeBytes: int64(t.SizeMb) * int64(units.MiB),
				Mode:      01777,
			},
		})
	}

	// Publish the container port to a host port when the desired state asks for it
	// (PublishPort > 0 marks a web Egg; a database Egg has none), so the local
	// ingress (Caddy) can reach the Egg. The host port is left for Docker to assign
	// (an ephemeral port), NOT pinned to spec.PublishPort: several replicas of one
	// Egg cannot share a single host port, and an ephemeral port also lets a new
	// replica start alongside the old one during a zero-downtime roll. The agent
	// reads the assigned port back from Docker and hands the live set to ingress.
	// The bind defaults to loopback (publishHost) so the Egg is never directly
	// reachable on the host's public IP where it would bypass TLS and the ingress
	// tier.
	if spec.PublishPort > 0 && spec.Port > 0 {
		exposed := nat.PortSet{}
		bindings := nat.PortMap{}
		if spec.PublishProtocol != "" {
			// Game-server Egg: publish the game port on a KNOWN, PUBLIC host port that
			// players dial directly (bind all interfaces, pin the port so the endpoint
			// is stable). UDP for a native FishNet (Tugboat) server, TCP otherwise.
			proto := "tcp"
			if spec.PublishProtocol == "udp" {
				proto = "udp"
			}
			if cp, perr := nat.NewPort(proto, strconv.Itoa(spec.Port)); perr == nil {
				exposed[cp] = struct{}{}
				bindings[cp] = []nat.PortBinding{{HostIP: "", HostPort: strconv.Itoa(spec.PublishPort)}}
			}
			// A game Egg that also serves a WebGL (WSS) route exposes the TCP port on
			// loopback too, so the ingress (Caddy) can front it in addition to the
			// public UDP port.
			if proto == "udp" && len(spec.Hostnames) > 0 {
				if tp, perr := nat.NewPort("tcp", strconv.Itoa(spec.Port)); perr == nil {
					exposed[tp] = struct{}{}
					bindings[tp] = []nat.PortBinding{{HostIP: e.publishHost, HostPort: ""}}
				}
			}
		} else if cp, perr := nat.NewPort("tcp", strconv.Itoa(spec.Port)); perr == nil {
			// Web/demo: loopback, ephemeral, fronted by the ingress tier (never bound
			// to the host's public IP where it would bypass TLS and ingress).
			exposed[cp] = struct{}{}
			bindings[cp] = []nat.PortBinding{{HostIP: e.publishHost, HostPort: ""}}
		}
		if len(bindings) > 0 {
			config.ExposedPorts = exposed
			hostConfig.PortBindings = bindings
		}
	}

	// On the deprecated single network, give the container its alias at create
	// time. Peer networks (the current model) are attached after create, below.
	var netConfig *network.NetworkingConfig
	if useLegacyNet && spec.InternalAlias != "" {
		netConfig = &network.NetworkingConfig{
			EndpointsConfig: map[string]*network.EndpointSettings{
				netName: {Aliases: networkAliases(spec.InternalAlias)},
			},
		}
	}

	created, err := e.cli.ContainerCreate(ctx, config, hostConfig, netConfig, nil, name)
	if err != nil {
		return Container{}, fmt.Errorf("creating container for workload %q: %w", spec.ID, err)
	}

	// Attach each peer network before start: a dedicated two-party bridge shared
	// with one explicitly peered sibling, joined with this Egg's alias so the peer
	// can reach it by name. Only peered pairs share a network, so this is the whole
	// of the deny-by-default enforcement. A peering change bumps the desired-state
	// version, so the container is recreated with the correct set here.
	for _, att := range spec.Networks {
		if att.Name == "" {
			continue
		}
		if err := e.ensurePrivateNetwork(ctx, att.Name); err != nil {
			_ = e.Stop(ctx, created.ID)
			return Container{}, err
		}
		endpoint := &network.EndpointSettings{}
		if att.Alias != "" {
			// Reachable at the bare Egg name and the documented
			// <name>.coop.internal form; both resolve to this container.
			endpoint.Aliases = networkAliases(att.Alias)
		}
		if err := e.cli.NetworkConnect(ctx, att.Name, created.ID, endpoint); err != nil &&
			!strings.Contains(strings.ToLower(err.Error()), "already exists") {
			_ = e.Stop(ctx, created.ID)
			return Container{}, fmt.Errorf("connecting workload %q to peer network %q: %w", spec.ID, att.Name, err)
		}
	}

	if err := e.cli.ContainerStart(ctx, created.ID, container.StartOptions{}); err != nil {
		return Container{}, fmt.Errorf("starting container for workload %q: %w", spec.ID, err)
	}
	return e.toContainer(ctx, created.ID), nil
}

// runRelease runs the workload's release command once as a short-lived container,
// with the same image, env and private networks as the workload, and returns an
// error if it exits non-zero. The container is always removed and is deliberately
// NOT labelled as a managed workload, so reconcile never adopts it.
func (e *engineClient) runRelease(ctx context.Context, spec contract.WorkloadSpec) error {
	env := spec.EnvValues
	if spec.Port > 0 {
		env = append(append([]string{}, spec.EnvValues...), fmt.Sprintf("PORT=%d", spec.Port))
	}
	name := fmt.Sprintf("ruust-release-%s-%d", strings.ToLower(spec.ID), time.Now().UnixNano())
	config := &container.Config{
		Image: spec.ImageRef,
		Env:   env,
		// Override the image's ENTRYPOINT, not just its CMD. A build image (Nixpacks)
		// sets its own ENTRYPOINT (a launcher/start wrapper); if we set only Cmd, Docker
		// passes our "sh -c <releaseCommand>" as ARGUMENTS to that entrypoint, which
		// ignores them and exits 0. The release command then never runs (the migration
		// silently does nothing and there is no output). Setting Entrypoint to sh -c runs
		// the command directly, exactly like `docker run --entrypoint sh ... -c '<cmd>'`.
		Entrypoint: []string{"sh", "-c"},
		Cmd:        []string{spec.ReleaseCommand},
		// AttachStdout/AttachStderr must be set for ContainerAttach to receive the
		// container's output; `docker run` sets them and we did not.
		AttachStdout: true,
		AttachStderr: true,
		Labels:       map[string]string{LabelPrefix + ".release": spec.ID},
	}

	// Join the base Egg bridge (so it resolves) plus the peer networks below, so the
	// release can reach the Egg's database over private networking.
	netName := EggNetwork
	if len(spec.Networks) == 0 && spec.NetworkName != "" {
		netName = spec.NetworkName
		if err := e.ensurePrivateNetwork(ctx, netName); err != nil {
			return err
		}
	} else if err := e.ensureEggNetwork(ctx); err != nil {
		return err
	}
	hostConfig := &container.HostConfig{
		NetworkMode:   container.NetworkMode(netName),
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
	}

	created, err := e.cli.ContainerCreate(ctx, config, hostConfig, nil, nil, name)
	if err != nil {
		return fmt.Errorf("creating release container: %w", err)
	}
	defer func() { _ = e.cli.ContainerRemove(ctx, created.ID, container.RemoveOptions{Force: true}) }()

	for _, att := range spec.Networks {
		if att.Name == "" {
			continue
		}
		if err := e.ensurePrivateNetwork(ctx, att.Name); err != nil {
			return err
		}
		if err := e.cli.NetworkConnect(ctx, att.Name, created.ID, &network.EndpointSettings{}); err != nil &&
			!strings.Contains(strings.ToLower(err.Error()), "already exists") {
			return fmt.Errorf("connecting release container to %q: %w", att.Name, err)
		}
	}

	// Attach to the container's stdout+stderr BEFORE starting it, so we capture the whole
	// output stream from the first byte (the config sets AttachStdout/AttachStderr so the
	// daemon wires the streams). The container has no TTY, so the stream is multiplexed;
	// StdCopy demuxes it into stdout and stderr.
	var out, errb bytes.Buffer
	attach, attachErr := e.cli.ContainerAttach(ctx, created.ID, container.AttachOptions{
		Stream: true, Stdout: true, Stderr: true,
	})

	if err := e.cli.ContainerStart(ctx, created.ID, container.StartOptions{}); err != nil {
		if attachErr == nil {
			attach.Close()
		}
		return fmt.Errorf("starting release container: %w", err)
	}

	// Drain the attached stream to EOF; it ends when the container's stdio closes on exit.
	if attachErr == nil {
		_, _ = stdcopy.StdCopy(&out, &errb, attach.Reader)
		attach.Close()
	}

	statusCh, errCh := e.cli.ContainerWait(ctx, created.ID, container.WaitConditionNotRunning)
	var runErr error
	select {
	case werr := <-errCh:
		if werr != nil {
			runErr = fmt.Errorf("waiting for release container: %w", werr)
		}
	case st := <-statusCh:
		if st.StatusCode != 0 {
			runErr = fmt.Errorf("release command exited with code %d", st.StatusCode)
		}
	case <-ctx.Done():
		runErr = ctx.Err()
	}

	// Fallback: if the attached stream captured nothing (some daemons do not deliver a
	// one-shot container's stdio to attach), read the container's logs the same way the
	// runtime log path does, which is proven to work on this host. The container still
	// exists here (removal is deferred), so this reads its full output.
	attachBytes := out.Len() + errb.Len()
	if attachBytes == 0 {
		if rc, logErr := e.cli.ContainerLogs(ctx, created.ID, container.LogsOptions{
			ShowStdout: true, ShowStderr: true,
		}); logErr == nil {
			_, _ = stdcopy.StdCopy(&out, &errb, rc)
			_ = rc.Close()
		}
	}

	// Diagnostic breadcrumb (no secrets: the release command is not an env value, and env
	// values are redacted from the captured output separately). Tells us, from journald,
	// exactly what ran and which capture path produced bytes, so a "no output" report is
	// never a mystery again.
	slog.Info("release complete",
		"workloadId", spec.ID,
		"deploymentId", spec.DeploymentID,
		"cmd", spec.ReleaseCommand,
		"exitErr", errString(runErr),
		"attachErr", errString(attachErr),
		"attachBytes", attachBytes,
		"totalBytes", out.Len()+errb.Len(),
	)

	// Record the outcome and captured output for the deploy's Release log, on success and
	// failure alike. A log-read failure never changes the outcome, which the exit code decides.
	e.stashReleaseReport(spec, combineStreams(out.String(), errb.String()), runErr)
	return runErr
}

// errString renders an error for a structured log field, "" for nil.
func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// combineStreams joins captured stdout and stderr into one log, stdout first, with a
// newline between them so the two streams do not run together on one line.
func combineStreams(out, errb string) string {
	if errb == "" {
		return out
	}
	if out != "" && !strings.HasSuffix(out, "\n") {
		out += "\n"
	}
	return out + errb
}

// stashReleaseReport records a workload's release outcome and captured output for the next
// status report. rawLog is the release container's combined output (already read); runErr
// nil means success. The report carries the deployment id so the control plane attaches it
// to the exact deployment that ran, not the workload's current (possibly rolled) pointer.
func (e *engineClient) stashReleaseReport(spec contract.WorkloadSpec, rawLog string, runErr error) {
	log := redactReleaseSecrets(rawLog, spec.EnvValues)
	status := "succeeded"
	if runErr != nil {
		status = "failed"
		// Append the failure so the tail of the log explains the non-zero exit.
		if log != "" && !strings.HasSuffix(log, "\n") {
			log += "\n"
		}
		log += "[error] " + runErr.Error() + "\n"
	}
	e.releaseMu.Lock()
	if e.releaseReports == nil {
		e.releaseReports = map[string]*contract.ReleaseReport{}
	}
	e.releaseReports[spec.ID] = &contract.ReleaseReport{Status: status, Log: log, DeploymentID: spec.DeploymentID}
	e.releaseMu.Unlock()
}

// redactReleaseSecrets strips env values (of a meaningful length) from release output, so
// nothing secret reaches the control plane or the Release log. Mirrors the build redactor.
func redactReleaseSecrets(s string, envValues []string) string {
	for _, kv := range envValues {
		if i := strings.IndexByte(kv, '='); i >= 0 {
			if v := kv[i+1:]; len(v) >= 5 {
				s = strings.ReplaceAll(s, v, "[redacted]")
			}
		}
	}
	return s
}

// TakeReleaseReports returns and clears the release outcomes captured since the last call,
// keyed by workload ID, for the agent to attach to its status report.
func (e *engineClient) TakeReleaseReports() map[string]*contract.ReleaseReport {
	e.releaseMu.Lock()
	defer e.releaseMu.Unlock()
	if len(e.releaseReports) == 0 {
		return nil
	}
	out := e.releaseReports
	e.releaseReports = map[string]*contract.ReleaseReport{}
	return out
}

// statefulStopTimeout is how long (seconds) a database container is given to shut down
// cleanly before it is killed.
const statefulStopTimeout = 60

// Per-container log rotation: at most logMaxFiles files of logMaxSize each.
const (
	logMaxSize  = "10m"
	logMaxFiles = "3"
)

// Stop shuts a container down cleanly, then removes it. The engine's stop signal and the
// container's own stop timeout apply (statefulStopTimeout for a database, the daemon
// default otherwise), so Postgres gets a proper shutdown rather than the SIGKILL a forced
// remove sends, which left every database resize, restart or redeploy to crash recovery.
// A stop failure falls through to the forced remove so a wedged container is never
// stranded. Idempotent: a missing container is success.
func (e *engineClient) Stop(ctx context.Context, id string) error {
	if err := e.cli.ContainerStop(ctx, id, container.StopOptions{}); err != nil && client.IsErrNotFound(err) {
		return nil
	}
	err := e.cli.ContainerRemove(ctx, id, container.RemoveOptions{Force: true})
	if err != nil && !client.IsErrNotFound(err) {
		return fmt.Errorf("removing container %q: %w", id, err)
	}
	return nil
}

// drainTimeout is how long a superseded container is given to finish in-flight
// requests (SIGTERM, then SIGKILL) before it is removed during a rolling deploy.
const drainTimeout = 10

// Drain gracefully retires a superseded container during a zero-downtime roll: it
// sends SIGTERM and waits up to drainTimeout for in-flight requests to finish, then
// removes it. Only called once a healthy replacement is already serving, so this
// never creates a gap in availability. Idempotent: a missing container is success.
func (e *engineClient) Drain(ctx context.Context, id string) error {
	timeout := drainTimeout
	if err := e.cli.ContainerStop(ctx, id, container.StopOptions{Timeout: &timeout}); err != nil &&
		!client.IsErrNotFound(err) {
		// A stop failure should not strand the container; fall through to removal.
		e.cli.ContainerRemove(ctx, id, container.RemoveOptions{Force: true}) //nolint:errcheck
		return nil
	}
	if err := e.cli.ContainerRemove(ctx, id, container.RemoveOptions{Force: true}); err != nil &&
		!client.IsErrNotFound(err) {
		return fmt.Errorf("removing drained container %q: %w", id, err)
	}
	return nil
}

func (e *engineClient) Restart(ctx context.Context, id string) error {
	if err := e.cli.ContainerRestart(ctx, id, container.StopOptions{}); err != nil {
		if client.IsErrNotFound(err) {
			return nil
		}
		return fmt.Errorf("restarting container %q: %w", id, err)
	}
	return nil
}

// Stats reads one usage sample for a container via the Docker Engine API. This
// works on Linux and on Docker Desktop (macOS, Windows) alike, unlike reading
// cgroup files off the host, because the daemon reports the numbers regardless
// of where the container's cgroups physically live.
func (e *engineClient) Stats(ctx context.Context, id string) (contract.CgroupUsage, error) {
	resp, err := e.cli.ContainerStats(ctx, id, true)
	if err != nil {
		return contract.CgroupUsage{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	// Read up to two samples. The stats stream populates PreCPUStats on the second
	// and later frames, which we need for a valid instantaneous CPU delta.
	dec := json.NewDecoder(resp.Body)
	var last types.StatsJSON
	got := false
	for i := 0; i < 2; i++ {
		var s types.StatsJSON
		if derr := dec.Decode(&s); derr != nil {
			break
		}
		last = s
		got = true
	}
	if !got {
		return contract.CgroupUsage{}, fmt.Errorf("no stats returned for container %q", id)
	}

	// Memory used, matching `docker stats`: usage minus reclaimable file cache.
	mem := int64(last.MemoryStats.Usage)
	if inactive, ok := last.MemoryStats.Stats["inactive_file"]; ok { // cgroup v2
		mem -= int64(inactive)
	} else if cache, ok := last.MemoryStats.Stats["cache"]; ok { // cgroup v1
		mem -= int64(cache)
	}
	if mem < 0 {
		mem = 0
	}

	// CPU as a fraction of one core, from the delta between the two samples.
	var cpuFrac float64
	cpuDelta := float64(last.CPUStats.CPUUsage.TotalUsage) - float64(last.PreCPUStats.CPUUsage.TotalUsage)
	sysDelta := float64(last.CPUStats.SystemUsage) - float64(last.PreCPUStats.SystemUsage)
	if cpuDelta > 0 && sysDelta > 0 {
		cpus := float64(last.CPUStats.OnlineCPUs)
		if cpus == 0 {
			cpus = float64(len(last.CPUStats.CPUUsage.PercpuUsage))
		}
		if cpus == 0 {
			cpus = 1
		}
		cpuFrac = (cpuDelta / sysDelta) * cpus
	}

	return contract.CgroupUsage{MemoryBytes: mem, CpuUsage: cpuFrac, EgressBytes: 0}, nil
}

// Logs returns the container's stdout and stderr as timestamped lines, newer
// than `since`. With no `since` it returns a short tail so a first report is not
// a flood. The Docker log stream multiplexes stdout and stderr with an 8-byte
// frame header; stdcopy.StdCopy demultiplexes it into the two buffers.
func (e *engineClient) Logs(ctx context.Context, id string, since string) ([]contract.LogLine, error) {
	opts := container.LogsOptions{ShowStdout: true, ShowStderr: true, Timestamps: true}
	if since != "" {
		opts.Since = since
	} else {
		opts.Tail = "50"
	}

	rc, err := e.cli.ContainerLogs(ctx, id, opts)
	if err != nil {
		return nil, fmt.Errorf("container logs: %w", err)
	}
	defer func() { _ = rc.Close() }()

	var out, errb bytes.Buffer
	if _, err := stdcopy.StdCopy(&out, &errb, rc); err != nil {
		return nil, fmt.Errorf("demultiplex logs: %w", err)
	}

	lines := append(parseLogLines(out.String(), "stdout"), parseLogLines(errb.String(), "stderr")...)
	if lines == nil {
		lines = []contract.LogLine{} // marshal as [] not null, so the report validates
	}
	// Oldest first. RFC3339Nano sorts lexically in chronological order.
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Ts < lines[j].Ts })
	return lines, nil
}

// parseLogLines splits a timestamped log blob into structured lines. Each line
// from the runtime is "<rfc3339> <message>"; we split off the leading timestamp.
func parseLogLines(blob, stream string) []contract.LogLine {
	if blob == "" {
		return nil
	}
	raw := strings.Split(blob, "\n")
	out := make([]contract.LogLine, 0, len(raw))
	for _, ln := range raw {
		ln = strings.TrimRight(ln, "\r")
		if ln == "" {
			continue
		}
		ts, text := ln, ""
		if sp := strings.IndexByte(ln, ' '); sp >= 0 {
			ts, text = ln[:sp], ln[sp+1:]
		}
		out = append(out, contract.LogLine{Ts: ts, Stream: stream, Text: text})
	}
	return out
}

func (e *engineClient) Close() error {
	return e.cli.Close()
}

func (e *engineClient) toContainer(ctx context.Context, id string) Container {
	c := Container{ID: id}
	if info, err := e.cli.ContainerInspect(ctx, id); err == nil {
		if info.Config != nil {
			c.WorkloadID = info.Config.Labels[LabelWorkloadID]
			c.BlobID = info.Config.Labels[LabelBlobID]
			c.EggID = info.Config.Labels[LabelEggID]
			c.ImageRef = info.Config.Labels[LabelImageRef]
			c.SpecVersion = info.Config.Labels[LabelVersion]
			replica, hasReplica := replicaFromLabels(info.Config.Labels)
			c.ReplicaIndex = replica
			c.Legacy = !hasReplica
		}
		c.RestartCount = info.RestartCount
		c.State = mapInspectState(info)
		c.Healthy = e.probeHealth(ctx, info)
		if c.State == contract.StateRunning && !c.Healthy {
			c.State = contract.StateStarting
		}
		c.CgroupPath = cgroupPathFor(info)
		c.PublishedPort = publishedPortFrom(info)
	}
	return c
}

// replicaFromLabels reads the 0-based replica index from a container's labels.
// The second return is false for a container with no replica label, i.e. one made
// by an older agent that predates replica indexing; the caller treats it as legacy.
func replicaFromLabels(labels map[string]string) (int, bool) {
	raw, ok := labels[LabelReplica]
	if !ok || raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// publishedPortFrom returns the host port the container's app port is published
// on, or 0 when nothing is published. We publish exactly one port per container,
// so the first bound host port is the one ingress dials.
func publishedPortFrom(info types.ContainerJSON) int {
	if info.NetworkSettings == nil {
		return 0
	}
	for _, bindings := range info.NetworkSettings.Ports {
		for _, b := range bindings {
			if b.HostPort == "" {
				continue
			}
			if p, err := strconv.Atoi(b.HostPort); err == nil && p > 0 {
				return p
			}
		}
	}
	return 0
}

// mapState maps a Docker container-summary state string to our contract state.
func mapState(s string) contract.ContainerState {
	switch strings.ToLower(s) {
	case "created":
		return contract.StatePending
	case "restarting":
		return contract.StateStarting
	case "running":
		return contract.StateRunning
	case "paused", "exited", "removing", "dead":
		return contract.StateStopped
	default:
		return contract.StateUnknown
	}
}

// mapInspectState refines state using the richer inspect result, in particular
// distinguishing a clean stop from a crash so we can report cracked Eggs.
func mapInspectState(info types.ContainerJSON) contract.ContainerState {
	if info.State == nil {
		return contract.StateUnknown
	}
	st := info.State
	switch {
	case st.Running && st.Health != nil && st.Health.Status == "starting":
		return contract.StateStarting
	case st.Running:
		return contract.StateRunning
	case st.Restarting:
		return contract.StateStarting
	case st.Status == "created":
		return contract.StatePending
	case st.ExitCode != 0 || st.OOMKilled:
		// A non-zero exit or an OOM kill is a crash (a cracked Egg).
		return contract.StateCrashed
	default:
		return contract.StateStopped
	}
}

// probeHealth reports whether a running container is actually serving. A web Egg
// (one with a published host port) gets a real HTTP GET against its health-check
// path: only a 2xx or 3xx response is healthy, so an app that accepts the port but
// is still warming up, erroring (5xx) or serving the wrong path (4xx) is correctly
// held out of "hatched" and out of ingress. A database Egg (no published port,
// reached only over its private network on a raw wire protocol) gets a plain TCP
// connect instead, since it speaks no HTTP. The published port is probed on
// loopback, which is reachable whether or not the host can route to container
// bridge IPs (it cannot on Docker Desktop) and is exactly the path traffic takes;
// it still fails for an app bound only to the container's loopback, because Docker
// forwards a published port to the container's bridge interface, not its 127.0.0.1.
func (e *engineClient) probeHealth(ctx context.Context, info types.ContainerJSON) bool {
	if info.State == nil || !info.State.Running {
		return false
	}
	var labels map[string]string
	if info.Config != nil {
		labels = info.Config.Labels
	}
	// An explicit probe mode from the control plane wins. A game-server or database
	// Egg speaks a wire protocol, not HTTP, so it is "running": healthy whenever the
	// container runs (a crash exits it and this turns false, so a restart still fires).
	switch labels[LabelHealthProbe] {
	case "running":
		return isHealthy(info)
	case "tcp":
		if ip, port := containerIP(info), labels[LabelPort]; ip != "" && port != "" && port != "0" {
			return probeTCP(ctx, net.JoinHostPort(ip, port))
		}
		return isHealthy(info)
	}
	// A stateful database Egg speaks a database wire protocol, not HTTP. It is healthy
	// whenever its container is running (if the engine dies the container exits and
	// this turns false, so a genuine crash still triggers a restart). This is checked
	// FIRST, before the published-port branch, because a DEMO database Egg publishes
	// its port for the "Open demo" link: an HTTP probe against that port makes Postgres
	// log "invalid length of startup packet", fail the probe, and stick in hatching
	// forever. A database Egg must never be HTTP or TCP probed, published port or not.
	if hasPersistentVolume(info) {
		return isHealthy(info)
	}
	if hp := publishedPortFrom(info); hp > 0 {
		host := e.publishHost
		if host == "" || host == "0.0.0.0" {
			host = "127.0.0.1"
		}
		path := labels[LabelHealthPath]
		if path == "" {
			path = "/"
		}
		return probeHTTP(ctx, host, hp, path)
	}
	// No published port and not stateful: probe the container on its bridge address,
	// which the agent can reach on a real production host. When neither is
	// determinable, fall back to Docker's own check.
	port := labels[LabelPort]
	ip := containerIP(info)
	if port == "" || port == "0" || ip == "" {
		return isHealthy(info) // nothing to probe against; keep prior behaviour
	}
	return probeTCP(ctx, net.JoinHostPort(ip, port))
}

// probeHTTP issues a GET to the health-check path and reports healthy for a 2xx or
// 3xx response. A connection refused, a timeout, or a 4xx/5xx status is unhealthy,
// so the Egg only goes live once the app actually serves that path successfully.
func probeHTTP(ctx context.Context, host string, port int, path string) bool {
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	url := fmt.Sprintf("http://%s:%d%s", host, port, path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	client := &http.Client{
		Timeout: 3 * time.Second,
		// A redirect is a healthy response in its own right (the server answered);
		// do not follow it, just read the status.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	return resp.StatusCode >= 200 && resp.StatusCode < 400
}

// probeTCP dials addr and reports whether something is listening. A refused
// connection (the localhost-bind case the docs describe) or a timeout is
// unhealthy.
func probeTCP(ctx context.Context, addr string) bool {
	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// containerIP returns the container's IP on the first network that has one, so
// the agent (on the host) can reach it over the bridge.
func containerIP(info types.ContainerJSON) string {
	if info.NetworkSettings == nil {
		return ""
	}
	for _, n := range info.NetworkSettings.Networks {
		if n != nil && n.IPAddress != "" {
			return n.IPAddress
		}
	}
	return info.NetworkSettings.IPAddress
}

// isHealthy reads the Docker health check result if one is configured. With no
// health check configured, a running container is treated as healthy. Used as the
// fallback when an agent-side HTTP probe cannot be performed.
func isHealthy(info types.ContainerJSON) bool {
	if info.State == nil {
		return false
	}
	if info.State.Health != nil {
		return info.State.Health.Status == "healthy"
	}
	return info.State.Running
}

// cgroupPathFor derives the cgroup v2 path for a container. On cgroup v2 the
// path is typically under /sys/fs/cgroup for the container's ID. The concrete
// derivation depends on the daemon's cgroup driver.
//
// TODO(phase-1): resolve the exact cgroup slice from the daemon's cgroup driver
// (systemd vs cgroupfs). For the common cgroupfs driver this is
// /sys/fs/cgroup/<id>. The cgroups package tolerates a missing path and reports
// zero usage rather than failing the status report.
func cgroupPathFor(info types.ContainerJSON) string {
	if info.ID == "" {
		return ""
	}
	return "/sys/fs/cgroup/" + info.ID
}

// int64ptr is a tiny helper for the SDK fields that take a *int64.
func int64ptr(v int64) *int64 { return &v }

func intptr(v int) *int { return &v }

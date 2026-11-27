// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/cubecow"
	"github.com/tencentcloud/CubeSandbox/Cubelet/storage/cow"
)

const (
	defaultHybridCubestorCLIPath = "cubestorcli"
	defaultHybridSocketPath      = "/run/cubestor.sock"
	defaultHybridTimeout         = 30 * time.Second
)

var (
	ErrHybridNotConfigured = errors.New("hybrid storage is not configured")
	ErrHybridNotReady      = errors.New("hybrid storage is not ready")
	// errHybridPublishBusy means the object cannot be merged into the shared
	// image right now because an export still holds its overlay lock. It is not
	// a failure: the publisher retries while remote_status stays in progress.
	errHybridPublishBusy = errors.New("hybrid object is busy")
)

type hybridCommandRunner func(context.Context, string, ...string) ([]byte, error)

type hybridDevicePin struct {
	device string
	closer io.Closer
}

// HybridStore adapts cubestor's persistent local overlay to Cube's CoW Store
// contract. cubestor owns the on-disk format and kernel block device lifecycle
// (NBD or NVMe/TCP, selected via cubestor.conf); Cube stores only stable export
// names and resolves transient /dev/nbdN or /dev/nvmeXnY paths.
//
// Locking: there is deliberately no store-wide lock around the cubestorcli
// invocations. create/clone are subprocess calls whose duration grows with the
// volume size (and on JuiceFS they used to grow with the page-map entry count),
// so a single mutex serialized every concurrent sandbox creation and made
// template start scale linearly worse with concurrency. Instead:
//
//   - devMu guards ownedDevice, bindings, and pins; every critical section is a
//     map read or write (never open or close a pin FD while holding devMu).
//   - nameLocks serializes the attach/detach lifecycle of ONE object, which is
//     what actually needs ordering: two attaches for the same export would
//     otherwise race on the same image. Unrelated objects run in parallel.
//
// Device allocation itself needs no lock here: cubestorcli takes an exclusive
// flock on /dev/nbdN and the NBD worker inherits it, so the kernel arbitrates
// which device a concurrent attach gets.
type HybridStore struct {
	cubestorCLIPath string
	configPath      string
	socketPath      string
	localDir        string
	sharedDir       string
	timeout         time.Duration
	run             hybridCommandRunner

	devMu        sync.Mutex
	ownedDevice  map[string]string
	unattached   map[string]bool // Objects created here and not yet attached; guarded by devMu.
	nameLocks    keyedMutex
	restoreLocks keyedMutex
	bindings     map[string]hybridDeviceIdentity
	pins         map[string]hybridDevicePin // Read-only FDs pinning shared memory bdev page cache; guarded by devMu.
	readDevice   func(string) (hybridDeviceIdentity, error)
	openPin      func(string) (io.Closer, error)
	discovery    singleflight.Group
}

// keyedMutex serializes mutations per key (one CoW object name), while
// permitting shared readers of immutable template memory. The entry is dropped when its last holder releases, so a
// long-lived Cubelet does not accumulate one mutex per volume ever seen.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedMutexEntry
}

type keyedMutexEntry struct {
	mu   sync.RWMutex
	refs int
}

// lock acquires the mutex for name and returns its release function.
func (k *keyedMutex) lock(name string) func()  { return k.acquire(name, false) }
func (k *keyedMutex) rlock(name string) func() { return k.acquire(name, true) }

func (k *keyedMutex) acquire(name string, shared bool) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*keyedMutexEntry)
	}
	entry := k.locks[name]
	if entry == nil {
		entry = &keyedMutexEntry{}
		k.locks[name] = entry
	}
	entry.refs++
	k.mu.Unlock()

	if shared {
		entry.mu.RLock()
	} else {
		entry.mu.Lock()
	}
	return func() {
		if shared {
			entry.mu.RUnlock()
		} else {
			entry.mu.Unlock()
		}
		k.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(k.locks, name)
		}
		k.mu.Unlock()
	}
}

var _ cow.Store = (*HybridStore)(nil)

func newHybridStore(cfg *Config) (*HybridStore, error) {
	if cfg == nil || !cfg.Cow.Hybrid.Enable {
		return nil, ErrHybridNotConfigured
	}
	h := cfg.Cow.Hybrid
	cubestorCLIPath := strings.TrimSpace(h.CubestorCLIPath)
	if cubestorCLIPath == "" {
		cubestorCLIPath = defaultHybridCubestorCLIPath
	}
	resolved, err := exec.LookPath(cubestorCLIPath)
	if err != nil {
		return nil, fmt.Errorf("find cubestorcli %q: %w", cubestorCLIPath, err)
	}
	configPath := strings.TrimSpace(h.ConfigPath)
	var parsedCfg cubestorConfig
	if configPath != "" {
		parsed, parseErr := parseCubestorConfig(os.ReadFile, configPath)
		if parseErr != nil {
			return nil, fmt.Errorf("hybrid cubestor config %q: %w", configPath, parseErr)
		}
		parsedCfg = parsed
	}
	// When cubestor.conf is configured, it is the single source of truth for
	// the frontend endpoint (NBD Unix socket, NBD TCP listen, or NVMe/TCP
	// listen), overriding any legacy socket_path in Cubelet's config.toml.
	socketPath := strings.TrimSpace(h.SocketPath)
	if configPath != "" {
		socketPath = parsedCfg.frontendEndpoint()
	}
	if socketPath == "" {
		socketPath = defaultHybridSocketPath
	}
	if strings.HasPrefix(socketPath, "/") {
		socketPath = filepath.Clean(socketPath)
	}
	localDir := strings.TrimSpace(h.LocalDir)
	if localDir == "" && parsedCfg.LocalDir != "" {
		localDir = parsedCfg.LocalDir
	}
	if localDir == "" {
		localDir = filepath.Join(stripStoragePluginDataDir(cfg.DataPath), cow.BackendHybrid, "local")
	}
	sharedDir := strings.TrimSpace(h.SharedDir)
	if sharedDir == "" && parsedCfg.SharedDir != "" {
		sharedDir = parsedCfg.SharedDir
	}
	if sharedDir == "" {
		sharedDir = filepath.Join(stripStoragePluginDataDir(cfg.DataPath), cow.BackendHybrid, "remote")
		if err := checkJFSMount(sharedDir); err != nil {
			return nil, fmt.Errorf("hybrid shared storage is not mounted: %w", err)
		}
	}
	for _, dir := range []string{localDir, sharedDir} {
		if err := os.MkdirAll(filepath.Clean(dir), 0o755); err != nil {
			return nil, fmt.Errorf("create hybrid directory %s: %w", dir, err)
		}
	}
	timeout := defaultHybridTimeout
	if h.CommandTimeoutMS > 0 {
		timeout = time.Duration(h.CommandTimeoutMS) * time.Millisecond
	}
	return &HybridStore{
		cubestorCLIPath: resolved,
		configPath:      configPath,
		socketPath:      socketPath,
		localDir:        filepath.Clean(localDir),
		sharedDir:       filepath.Clean(sharedDir),
		timeout:         timeout,
		run:             runHybridCommand,
		ownedDevice:     make(map[string]string),
	}, nil
}

func runHybridCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

func (s *HybridStore) Name() string {
	return cow.NameHybrid
}

func (s *HybridStore) command(ctx context.Context, args ...string) ([]byte, error) {
	if s == nil || s.run == nil {
		return nil, ErrHybridNotReady
	}
	runCtx := ctx
	cancel := func() {}
	if s.timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, s.timeout)
	}
	defer cancel()
	// cubestorcli and cubestord share one config file: it carries the socket
	// path, local-dir and shared-dir, so every subcommand below only passes
	// the operation and the object name.
	full := args
	if s.configPath != "" {
		full = append([]string{"-c", s.configPath}, args...)
	}
	out, err := s.run(runCtx, s.cubestorCLIPath, full...)
	if err != nil {
		message := strings.TrimSpace(string(out))
		if message == "" {
			message = err.Error()
		}
		return out, fmt.Errorf("cubestorcli %s: %s: %w", strings.Join(full, " "), message, err)
	}
	return out, nil
}

func validateHybridName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == ".." {
		return fmt.Errorf("invalid empty hybrid object name")
	}
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			continue
		}
		return fmt.Errorf("invalid hybrid object name %q", name)
	}
	return nil
}

func validateHybridKind(kind string) error {
	switch kind {
	case cowKindVolume, cowKindSnapshot:
		return nil
	default:
		return fmt.Errorf("unsupported hybrid object kind %q", kind)
	}
}

func (s *HybridStore) create(ctx context.Context, name string, sizeBytes uint64, kind string) (*cowVolume, error) {
	if err := validateHybridName(name); err != nil {
		return nil, err
	}
	if err := validateHybridKind(kind); err != nil {
		return nil, err
	}
	if sizeBytes == 0 {
		return nil, fmt.Errorf("hybrid object %s size must be positive", name)
	}
	if sizeBytes > ^uint64(0)-(4096-1) {
		return nil, fmt.Errorf("hybrid object %s size overflows block alignment", name)
	}
	sizeBytes = (sizeBytes + 4095) &^ uint64(4095)
	// Hold the per-name lock across create + attach so concurrent creators of
	// the same name serialize cleanly. Check local XFS first to fail fast on
	// local/orphan collisions without touching JuiceFS; shared-dir collisions
	// are rejected atomically by cubestorcli create (O_CREAT|O_EXCL).
	unlock := s.nameLocks.lock(name)
	defer unlock()
	if _, err := os.Stat(filepath.Join(s.localDir, name)); err == nil {
		return nil, fmt.Errorf("%w: name=%s kind=%s", ErrCowObjectAlreadyExists, name, kind)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("stat hybrid object %s: %w", name, err)
	}
	if _, err := s.command(ctx, "create", "--size", strconv.FormatUint(sizeBytes, 10),
		"--name", name); err != nil {
		if strings.Contains(err.Error(), "already exists") {
			return nil, fmt.Errorf("%w: name=%s kind=%s", ErrCowObjectAlreadyExists, name, kind)
		}
		return nil, err
	}
	dev, err := s.attachLocked(ctx, name)
	if err != nil {
		cleanupErr := s.deleteLocked(context.Background(), name)
		return nil, errors.Join(err, cleanupErr)
	}
	return newCowVolumeWithSize(name, kind, 0, dev, sizeBytes), nil
}

// clone copies source into destination with `--follow true` so unmodified
// reads reuse source's OS page cache. Use cloneWithFollow(..., false) only
// when source will continue being written after the clone (live-sandbox
// snapshot rootfs).
func (s *HybridStore) clone(ctx context.Context, source, destination, kind string) (*cowVolume, error) {
	return s.cloneWithFollow(ctx, source, destination, kind, true)
}

// hybridImmutableCloneSource reports whether name is a committed read-only
// template or snapshot image. Committed images have no active writer, so
// cloning from them does not need an NBD device lookup or pre-clone flush.
func hybridImmutableCloneSource(name string) bool {
	if !strings.HasPrefix(name, "tpl-") || strings.HasSuffix(name, "-build-rootfs") {
		return false
	}
	return strings.HasSuffix(name, "-rootfs") || strings.HasSuffix(name, "-memory")
}

func (s *HybridStore) cloneWithFollow(ctx context.Context, source, destination, kind string, follow bool) (*cowVolume, error) {
	if err := validateHybridName(source); err != nil {
		return nil, err
	}
	if err := validateHybridName(destination); err != nil {
		return nil, err
	}
	if err := validateHybridKind(kind); err != nil {
		return nil, err
	}
	// Completed template images and snapshot packages are immutable: they are
	// cloned through a shared lock because their writers have already finished.
	// A missing local side must be materialized exclusively before it can be
	// shared; do not attempt an RWMutex upgrade while holding destination locks.
	immutableSource := hybridImmutableCloneSource(source)
	localSource := filepath.Join(s.localDir, source)
	sharedSource := immutableSource && source != destination
	if sharedSource {
		if _, err := os.Stat(localSource); err != nil {
			sharedSource = false
		}
	}
	lockName := func(name string) func() {
		if sharedSource && name == source {
			return s.nameLocks.rlock(name)
		}
		return s.nameLocks.lock(name)
	}
	// Acquire both names in lexical order, regardless of reader/writer mode.
	first, second := source, destination
	if first > second {
		first, second = second, first
	}
	unlockFirst := lockName(first)
	defer unlockFirst()
	if second != first {
		unlockSecond := lockName(second)
		defer unlockSecond()
	}
	if _, err := os.Stat(localSource); err != nil {
		if sharedSource {
			// Delete may have won between the optimistic stat and acquiring
			// the read lock. Never materialize under a shared lock.
			return nil, err
		}
		if errors.Is(err, os.ErrNotExist) {
			// prepare materializes the local overlay from shared and is a no-op
			// when it is already consistent.
			if prepErr := s.prepareLocked(ctx, source); prepErr != nil {
				return nil, fmt.Errorf("materialize hybrid source %s: %w", source, prepErr)
			}
		} else {
			return nil, err
		}
	}
	if !immutableSource {
		device, err := s.findDevice(ctx, source)
		if err != nil {
			return nil, fmt.Errorf("find hybrid source device %s: %w", source, err)
		}
		if device != "" {
			if _, err := s.command(ctx, "flush", "--device", device); err != nil {
				return nil, err
			}
		}
	}
	cloneArgs := []string{"clone"}
	if follow {
		cloneArgs = append(cloneArgs, "--follow", "true")
	}
	cloneArgs = append(cloneArgs, source, destination)
	out, err := s.command(ctx, cloneArgs...)
	if err != nil {
		if strings.Contains(err.Error(), "already exists") {
			return nil, fmt.Errorf("%w: name=%s kind=%s", ErrCowObjectAlreadyExists, destination, kind)
		}
		return nil, err
	}
	// clone prints `size <bytes>` for the copy it produced, so the normal path
	// costs no extra process. Fall back to GetSizeBytes if absent.
	var size uint64
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "size" {
			size, err = strconv.ParseUint(fields[1], 10, 64)
			break
		}
	}
	if size == 0 && err == nil {
		size, err = s.GetSizeBytes(ctx, destination)
	}
	if err != nil {
		cleanupErr := s.deleteLocked(context.Background(), destination)
		return nil, errors.Join(err, cleanupErr)
	}
	s.devMu.Lock()
	if s.unattached == nil {
		s.unattached = make(map[string]bool)
	}
	s.unattached[destination] = true
	s.devMu.Unlock()
	return newCowVolumeWithSize(destination, kind, 0, "", size), nil
}

func (s *HybridStore) CreateDefaultMediumVolume(ctx context.Context, sandboxID, volumeName string, sizeBytes uint64) (*cowVolume, error) {
	name := fmt.Sprintf("sb-%s-%s", sandboxID, volumeName)
	volume, err := s.create(ctx, name, sizeBytes, cowKindVolume)
	if err != nil {
		return nil, err
	}
	if err := initDefaultMediumDevice(volume.FilePath); err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), name, cowKindVolume)
		return nil, fmt.Errorf("initialize hybrid default medium %s: %w", name, errors.Join(err, cleanupErr))
	}
	return volume, nil
}

func (s *HybridStore) CreateSandboxRootfsFromTemplate(ctx context.Context, sandboxID, templateID string, gen uint32, desiredSizeBytes uint64) (*cowVolume, error) {
	return s.RollbackDeriveNewGen(ctx, sandboxID, cowTemplateRootfsName(templateID), gen, desiredSizeBytes)
}

func (s *HybridStore) RollbackDeriveNewGen(ctx context.Context, sandboxID, sourceName string, gen uint32, desiredSizeBytes uint64) (*cowVolume, error) {
	name := fmt.Sprintf("sb-%s-rootfs-gen%d", sandboxID, gen)
	volume, err := s.clone(ctx, sourceName, name, cowKindSnapshot)
	if err != nil {
		return nil, err
	}
	if desiredSizeBytes > volume.SizeBytes {
		resizeErr := fmt.Errorf("hybrid resize is not supported: source=%d requested=%d", volume.SizeBytes, desiredSizeBytes)
		cleanupErr := s.DeleteByKind(context.Background(), name, cowKindSnapshot)
		return nil, errors.Join(resizeErr, cleanupErr)
	}
	dev, err := s.ResolveDevPath(ctx, name, cowKindSnapshot)
	if err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), name, cowKindSnapshot)
		return nil, errors.Join(err, cleanupErr)
	}
	volume.FilePath = dev
	volume.Gen = gen
	return volume, nil
}

func (s *HybridStore) CreateTemplateBuildRootfs(ctx context.Context, templateID string, sizeBytes uint64) (*cowVolume, error) {
	name := cowTemplateBuildRootfsName(templateID)
	// The build rootfs is scratch space that is never committed in place: the
	// template is published by cloning it into <template>-rootfs. A failed or
	// abandoned build therefore leaves this name behind in the shared remote
	// directory, and a retry with the same template ID would otherwise fail
	// with "already exists" forever. Drop the stale scratch pair first; the
	// shared-remote backend builds on a single node, so no concurrent writer
	// owns it. DeleteByKind is a no-op when the pair is already gone.
	if err := s.DeleteByKind(ctx, name, cowKindVolume); err != nil {
		return nil, fmt.Errorf("clear stale hybrid build rootfs %s: %w", name, err)
	}
	volume, err := s.create(ctx, name, sizeBytes, cowKindVolume)
	if err != nil {
		return nil, err
	}
	if err := initDefaultMediumDevice(volume.FilePath); err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), name, cowKindVolume)
		return nil, fmt.Errorf("initialize hybrid template rootfs %s: %w", name, errors.Join(err, cleanupErr))
	}
	return volume, nil
}

// publish flushes the attached device (if any), copies the local overlay's
// client-written pages into the shared image, then re-attaches. A build rootfs
// only exists in the local overlay until this runs, so a template committed
// without it would clone an empty baseline that every other node -- and this
// node after the local overlay is dropped -- restores as zeroed storage.
//
// isHybridAlreadyPublished reports whether a sync failed only because the volume
// was already synced/published. cubestorcli refuses to republish an already
// synced local image (`is already synced`, or `already full` on older builds),
// which is the desired state -- a background publish retry must treat it as
// success rather than as a broken package.
func isHybridAlreadyPublished(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "already synced") || strings.Contains(msg, "already full")
}

// syncToShared publishes a completed volume by merging its local overlay into
// the shared image. Callers must finish all writes; templates additionally
// detach the export first, which is why the common path does not have to.
func (s *HybridStore) syncToShared(ctx context.Context, name string) error {
	if _, err := s.command(ctx, "sync", "--name", name); err != nil {
		if isHybridAlreadyPublished(err) {
			return nil
		}
		return err
	}
	return nil
}

// CommitTemplateRootfs clones the build rootfs into the template's canonical
// rootfs name.
//
// This entry point is used both by template construction (AppSnapshot, via
// CommitRootfsFromBuildFor) and by runtime snapshots (CommitSandbox, via
// CommitRootfsFor). Template construction has no background publisher, so the
// clone here must reach the shared image before it returns or the template would
// only be readable on the node that built it. Runtime snapshots publish
// asynchronously, so the sync would be pure added latency on the critical path.
//
// The [publishingStore] interface lets the runtime path opt out of the inline
// sync without changing the shared Store contract.
func (s *HybridStore) CommitTemplateRootfs(ctx context.Context, sourceName, templateID string) (*cowVolume, error) {
	destination := cowTemplateRootfsName(templateID)
	volume, err := s.clone(ctx, sourceName, destination, cowKindSnapshot)
	if err != nil {
		return nil, err
	}
	if err := s.syncToShared(ctx, destination); err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), destination, cowKindSnapshot)
		return nil, errors.Join(fmt.Errorf("publish hybrid template rootfs %s: %w", destination, err), cleanupErr)
	}
	if err := s.markShared(ctx, destination); err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), destination, cowKindSnapshot)
		return nil, errors.Join(fmt.Errorf("mark hybrid template rootfs %s shared: %w", destination, err), cleanupErr)
	}
	return volume, nil
}

// CommitSnapshotRootfs clones a sandbox rootfs into a snapshot package without
// publishing it. The publisher merges it into the shared image in the
// background, so the snapshot RPC does not pay for the copy.
//
// follow must be false when the source sandbox continues running after commit
// (CommitSandbox), and true when the source is permanently paused (Pause).
func (s *HybridStore) CommitSnapshotRootfs(ctx context.Context, sourceName, snapshotID string, follow bool) (*cowVolume, error) {
	return s.cloneWithFollow(ctx, sourceName, cowTemplateRootfsName(snapshotID), cowKindSnapshot, follow)
}

func (s *HybridStore) CreateMemoryVolume(ctx context.Context, templateID string, sizeBytes uint64) (*cowVolume, error) {
	return s.create(ctx, cowTemplateMemoryName(templateID), sizeBytes, cowKindVolume)
}

// CommitTemplateMemory clones sourceName into the canonical template memory
// name.
//
// The source may be a RUNNING sandbox's memory disk, so it must not be touched
// here: detaching it makes the guest fail its next memory access.
// cubestorcli clone copies the local overlay and the shared image together, so
// the clone is already a complete image; the publisher persists and uploads it.
//
// This does NOT publish. Runtime snapshots rely on that: their publisher merges
// the clone in the background. Template construction must call
// [HybridStore.PublishTemplateMemory] instead, because nothing else will ever
// publish it -- see the note there.
func (s *HybridStore) CommitTemplateMemory(ctx context.Context, sourceName, templateID string, sizeBytes uint64) (*cowVolume, error) {
	volume, err := s.clone(ctx, sourceName, cowTemplateMemoryName(templateID), cowKindSnapshot)
	if err != nil {
		return nil, err
	}
	if sizeBytes > volume.SizeBytes {
		resizeErr := fmt.Errorf("hybrid memory resize is not supported: source=%d requested=%d", volume.SizeBytes, sizeBytes)
		cleanupErr := s.DeleteByKind(context.Background(), volume.VolumeName, volume.Kind)
		return nil, errors.Join(resizeErr, cleanupErr)
	}
	dev, err := s.ResolveDevPath(ctx, volume.VolumeName, volume.Kind)
	if err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), volume.VolumeName, volume.Kind)
		return nil, errors.Join(err, cleanupErr)
	}
	volume.FilePath = dev
	return volume, nil
}

// PublishTemplateMemory merges a template's memory image into the shared store.
//
// Template construction needs this and runtime snapshots do not. A template is
// the base every later sandbox clones from, possibly on another node: if its
// memory only ever existed in this node's local XFS overlay, then a peer has an
// empty shared image and cannot restore from it at all. Runtime snapshots have
// the hybridPublisher doing this in the background, so calling it there would
// only duplicate work.
//
// Writers are already quiesced by the capture flow, so the merge reads a stable
// local overlay while readers may still hold the same export; sync only touches
// the shared side.
func (s *HybridStore) PublishTemplateMemory(ctx context.Context, name string) error {
	if err := validateHybridName(name); err != nil {
		return err
	}
	if err := s.publishVolume(ctx, name); err != nil {
		return err
	}
	return s.markShared(ctx, name)
}

// markShared declares a published local overlay a cache of the shared image by
// marking its mapped blocks as clean shared copies, so a later sync skips the
// baseline instead of re-copying it. Reads are unaffected.
func (s *HybridStore) markShared(ctx context.Context, name string) error {
	_, err := s.command(ctx, "mark-shared", "--name", name)
	if isHybridObjectMissing(err) {
		return nil
	}
	return err
}

func (s *HybridStore) CloneSandboxMemory(ctx context.Context, sandboxID, sourceName string) (*cowVolume, error) {
	name := SandboxMemoryName(strings.TrimSpace(sandboxID))
	// The source is a RUNNING sandbox's memory disk: detaching it to publish
	// would make the guest fail its next memory access. cubestorcli clone opens
	// the source read-only without taking the exclusive lock, so cloning works
	// on a live export -- and the clone is what the pause package restores from,
	// so no publish of the source is needed here.
	volume, err := s.clone(ctx, strings.TrimSpace(sourceName), name, cowKindVolume)
	if err != nil {
		return nil, err
	}
	dev, err := s.ResolveDevPath(ctx, name, cowKindVolume)
	if err != nil {
		cleanupErr := s.DeleteByKind(context.Background(), name, cowKindVolume)
		return nil, errors.Join(err, cleanupErr)
	}
	volume.FilePath = dev
	return volume, nil
}

func (s *HybridStore) findDevice(ctx context.Context, name string) (string, error) {
	s.devMu.Lock()
	device := s.ownedDevice[name]
	unattached := s.unattached[name]
	expected, cached := s.bindings[name]
	s.devMu.Unlock()
	if unattached {
		return "", nil
	}
	if cached && device != "" {
		actual, err := s.deviceIdentity(device)
		if err == nil && actual == expected && actual.Name == name && actual.Socket == s.socketPath {
			return device, nil
		}
		s.forgetDevice(name)
	}
	// Share overlapping discovery calls only; do not retain negative results
	// across later attaches or an external worker restart.
	result := s.discovery.DoChan("devices", func() (any, error) { return s.listDevices(ctx) })
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return "", r.Err
		}
		device = r.Val.(map[string]string)[name]
		if device != "" {
			identity, identityErr := s.deviceIdentity(device)
			if identityErr == nil && (identity.Name != name || identity.Socket != s.socketPath) {
				return "", nil
			}
			s.rememberDeviceWithIdentity(name, device, identity, identityErr)
		}
		return device, nil
	}
}

// listDevices maps export name to device path from `cubestorcli devices`.
// Identity verification is deferred to findDevice for the single requested
// export so discovery does not stat every unrelated device on the host.
func (s *HybridStore) listDevices(ctx context.Context) (map[string]string, error) {
	out, err := s.command(ctx, "devices")
	if err != nil {
		return nil, err
	}
	devices := make(map[string]string)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		if _, _, ok := parseHybridDeviceBase(fields[0]); !ok {
			continue
		}
		reportedName := ""
		socket := ""
		for i := 1; i+1 < len(fields); i++ {
			switch fields[i] {
			case "name":
				reportedName = fields[i+1]
			case "socket":
				socket = fields[i+1]
			}
		}
		if reportedName == "" {
			continue
		}
		if socket != "" && socket != s.socketPath {
			continue
		}
		devices[reportedName] = filepath.Join("/dev", fields[0])
	}
	return devices, nil
}

// ResolveSnapshotMemory prepares and attaches a snapshot's memory image.
//
// A shared lifecycle lock permits background publication during attachment and
// reads; already-attached exports return on a lock-free fast path without
// touching the shared JuiceFS image (neither `prepare` nor `os.Stat` on
// sharedDir, both of which block in JuiceFS FUSE while background `sync` is
// fsyncing that file). For cold exports, a separate lock prevents duplicate
// attachments of one export.
func (s *HybridStore) ResolveSnapshotMemory(ctx context.Context, name, kind string) (string, error) {
	if err := validateHybridName(name); err != nil {
		return "", err
	}
	if err := validateHybridKind(kind); err != nil {
		return "", err
	}
	unlock := s.nameLocks.rlock(name)
	defer unlock()
	if s.ownsDevice(name) {
		device, err := s.findDevice(ctx, name)
		if err != nil {
			return "", err
		}
		if device != "" {
			if err := s.validateLocalObject(name); err != nil {
				return "", fmt.Errorf("validate owned hybrid device %s for %s: %w", device, name, err)
			}
			s.pinMemoryDevice(name, device)
			return device, nil
		}
	}
	restoreUnlock := s.restoreLocks.lock(name)
	defer restoreUnlock()
	return s.attachLocked(ctx, name)
}

func (s *HybridStore) ResolveDevPath(ctx context.Context, name, kind string) (string, error) {
	if err := validateHybridName(name); err != nil {
		return "", err
	}
	if err := validateHybridKind(kind); err != nil {
		return "", err
	}
	// A known attachment is read-only here. Keep other readers (notably
	// clones of an immutable source) running while looking it up, and validate
	// only the local overlay so lookups never block on JuiceFS FUSE_GETATTR
	// during background sync. An unknown attachment still needs the exclusive
	// lock for prepare and attach.
	if s.ownsDevice(name) {
		unlockRead := s.nameLocks.rlock(name)
		device, err := s.findDevice(ctx, name)
		if err != nil {
			unlockRead()
			return "", err
		}
		if device != "" {
			if err := s.validateLocalObject(name); err != nil {
				unlockRead()
				return "", fmt.Errorf("validate owned hybrid device %s for %s: %w", device, name, err)
			}
			s.pinMemoryDevice(name, device)
			unlockRead()
			return device, nil
		}
		unlockRead()
	}

	unlock := s.nameLocks.lock(name)
	defer unlock()
	return s.attachLocked(ctx, name)
}

// attachLocked attaches name and returns its device path, reusing an existing
// attachment. The caller must hold s.nameLocks for name; that lock is what
// makes "look for an existing device, else attach" atomic, so two concurrent
// resolves of the same export cannot both attach it.
func (s *HybridStore) attachLocked(ctx context.Context, name string) (string, error) {
	owned := s.ownsDevice(name)
	if device, err := s.findDevice(ctx, name); err != nil || device != "" {
		if err == nil {
			if owned {
				if objectErr := s.validateLocalObject(name); objectErr != nil {
					return "", fmt.Errorf("validate owned hybrid device %s for %s: %w", device, name, objectErr)
				}
			} else if objectErr := s.validateObjectPair(name); objectErr != nil {
				s.forgetDevice(name)
				return "", fmt.Errorf("refuse unowned hybrid device %s for %s: %w", device, name, objectErr)
			}
			s.pinMemoryDevice(name, device)
		}
		return device, err
	}
	// cubestorcli attach already materializes a missing or stale local overlay
	// from shared before connecting to cubestord (NBD or NVMe/TCP), so running
	// a separate `prepare` subprocess here would duplicate the shared-dir check.
	// Once attach is attempted, rediscover on failure: a device may exist.
	s.devMu.Lock()
	delete(s.unattached, name)
	s.devMu.Unlock()
	out, err := s.command(ctx, "attach", "--name", name)
	if err != nil {
		return "", err
	}
	device := ""
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "device" {
			device = fields[1]
			break
		}
	}
	if device == "" {
		_, _ = s.findDevice(ctx, name)
		return "", fmt.Errorf("cubestorcli attach %s returned no device: %s", name, strings.TrimSpace(string(out)))
	}
	if _, _, _, ok := parseHybridDevicePath(device); !ok {
		return "", fmt.Errorf("cubestorcli attach %s returned invalid device %q", name, device)
	}
	s.rememberDevice(name, device)
	s.pinMemoryDevice(name, device)
	return device, nil
}

func (s *HybridStore) validateLocalObject(name string) error {
	info, err := os.Stat(filepath.Join(s.localDir, name))
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s/%s is not a regular file", s.localDir, name)
	}
	return nil
}

func (s *HybridStore) validateObjectPair(name string) error {
	if err := s.validateLocalObject(name); err != nil {
		return err
	}
	info, err := os.Stat(filepath.Join(s.sharedDir, name))
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s/%s is not a regular file", s.sharedDir, name)
	}
	return nil
}

// validateDeactivateObjectPair ensures any still-present backing files for an
// unowned attachment are regular files, while tolerating os.ErrNotExist. After
// a Cubelet restart or remote deletion, either or both files may already be
// unlinked while cubestord still holds open (deleted) FDs; refusing detach
// there would permanently leak the attachment and its FDs. Foreign daemons are
// already excluded by findDevice matching s.socketPath.
func (s *HybridStore) validateDeactivateObjectPair(name string) error {
	for _, dir := range []string{s.localDir, s.sharedDir} {
		info, err := os.Stat(filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s/%s is not a regular file", dir, name)
		}
	}
	return nil
}

// rememberDevice records our ownership of an attachment. devMu only guards the
// map; it is never held across a subprocess call.
func (s *HybridStore) rememberDevice(name, device string) {
	identity, identityErr := s.deviceIdentity(device)
	s.rememberDeviceWithIdentity(name, device, identity, identityErr)
}

func (s *HybridStore) rememberDeviceWithIdentity(name, device string, identity hybridDeviceIdentity, identityErr error) {
	s.devMu.Lock()
	if s.ownedDevice == nil {
		s.ownedDevice = make(map[string]string)
	}
	delete(s.unattached, name)
	s.ownedDevice[name] = device
	if identityErr == nil && identity.Name == name && identity.Socket == s.socketPath {
		if s.bindings == nil {
			s.bindings = make(map[string]hybridDeviceIdentity)
		}
		s.bindings[name] = identity
	} else {
		delete(s.bindings, name)
	}
	s.devMu.Unlock()
}

// hybridMemoryPinTarget reports whether name is a shared immutable memory
// snapshot (template, runtime snapshot, or pause snapshot: tpl-<id>-memory).
// Netlink-attached NBD devices have no background waiter holding the device
// open, so when the last sandbox closes /dev/nbdN the kernel drops
// bdev->bd_openers to 0 and evicts the block-device page cache. Holding one
// read-only FD keeps the page cache hot across sequential restores until the
// export is detached.
func hybridMemoryPinTarget(name string) bool {
	return strings.HasPrefix(name, "tpl-") && strings.HasSuffix(name, "-memory")
}

// pinMemoryDevice keeps one read-only FD open on an attached template/snapshot
// memory block device. Callers must hold s.nameLocks (shared or exclusive) for
// name so pinning never races with deactivateLocked or Close. Best-effort: open
// failures are ignored because pinning is purely a page-cache optimization.
func (s *HybridStore) pinMemoryDevice(name, device string) {
	if device == "" || !hybridMemoryPinTarget(name) {
		return
	}
	s.devMu.Lock()
	if cur, ok := s.pins[name]; ok && cur.device == device {
		s.devMu.Unlock()
		return
	}
	s.devMu.Unlock()

	openFn := s.openPin
	if openFn == nil {
		openFn = func(path string) (io.Closer, error) { return os.Open(path) }
	}
	closer, err := openFn(device)
	if err != nil || closer == nil {
		return
	}

	var toClose io.Closer
	s.devMu.Lock()
	if s.ownedDevice[name] != device {
		toClose = closer
	} else if cur, ok := s.pins[name]; ok && cur.device == device {
		toClose = closer
	} else {
		if ok {
			toClose = cur.closer
		}
		if s.pins == nil {
			s.pins = make(map[string]hybridDevicePin)
		}
		s.pins[name] = hybridDevicePin{device: device, closer: closer}
	}
	s.devMu.Unlock()

	if toClose != nil {
		_ = toClose.Close()
	}
}

func (s *HybridStore) unpinDevice(name string) {
	s.devMu.Lock()
	pin, ok := s.pins[name]
	if ok {
		delete(s.pins, name)
	}
	s.devMu.Unlock()
	if ok && pin.closer != nil {
		_ = pin.closer.Close()
	}
}

func (s *HybridStore) unpinAllDevices() {
	s.devMu.Lock()
	pins := s.pins
	s.pins = nil
	s.devMu.Unlock()
	for _, pin := range pins {
		if pin.closer != nil {
			_ = pin.closer.Close()
		}
	}
}

func (s *HybridStore) forgetDevice(name string) {
	s.devMu.Lock()
	delete(s.unattached, name)
	delete(s.ownedDevice, name)
	delete(s.bindings, name)
	pin, pinned := s.pins[name]
	if pinned {
		delete(s.pins, name)
	}
	s.devMu.Unlock()
	if pinned && pin.closer != nil {
		_ = pin.closer.Close()
	}
}

func (s *HybridStore) ownsDevice(name string) bool {
	s.devMu.Lock()
	defer s.devMu.Unlock()
	_, owned := s.ownedDevice[name]
	return owned
}

func (s *HybridStore) DeactivateByKind(ctx context.Context, name, kind string) error {
	if err := validateHybridName(name); err != nil {
		return err
	}
	if err := validateHybridKind(kind); err != nil {
		return err
	}
	// The per-name lock keeps a detach from racing an attach/deactivate of the
	// same export. Publishing runs outside it: it is a full local->shared copy
	// and holding the name lock would block every other operation on this
	// object for its duration.
	unlock := s.nameLocks.lock(name)
	err := s.deactivateLocked(ctx, name)
	unlock()
	if err != nil {
		return err
	}
	// Publishing to the shared image is NOT done here. It copies the whole local
	// overlay, so doing it inline made it 64% of snapshot latency (measured:
	// 1960ms of 3042ms). The hybridPublisher merges in the background while
	// Master polls remote_status.
	return nil
}

// FlushDeviceLight writes back dirty pages from the kernel block device page
// cache into cubestord's local overlay cache via `cubestorcli flush --light`
// (sync_file_range), without issuing fsync/NBD_CMD_FLUSH and without detaching
// the device or dropping its page cache pin.
func (s *HybridStore) FlushDeviceLight(ctx context.Context, name, kind string) error {
	if err := validateHybridName(name); err != nil {
		return err
	}
	if err := validateHybridKind(kind); err != nil {
		return err
	}
	unlock := s.nameLocks.rlock(name)
	defer unlock()
	device, err := s.findDevice(ctx, name)
	if err != nil {
		return err
	}
	if device == "" {
		return nil
	}
	_, err = s.command(ctx, "flush", "--light", "--device", device)
	return err
}

// publishVolume merges a captured object's local overlay into the shared image.
//
// It never detaches: a restore maps the same export right after capture, so the
// session has to survive the merge. Callers guarantee no writer is active.
func (s *HybridStore) publishVolume(ctx context.Context, name string) error {
	if err := validateHybridName(name); err != nil {
		return err
	}
	unlock := s.nameLocks.rlock(name)
	defer unlock()
	_, err := s.command(ctx, "sync", "--name", name)
	if isHybridAlreadyPublished(err) {
		return nil
	}
	if err != nil && snapshotGoneFromLocal(s.localDir, name) {
		return nil
	}
	if isHybridObjectBusy(err) {
		return fmt.Errorf("%w: %s: %v", errHybridPublishBusy, name, err)
	}
	return err
}

// snapshotGoneFromLocal reports whether the local overlay no longer exists,
// which means the object was deleted underneath the publisher.
func snapshotGoneFromLocal(localDir, name string) bool {
	_, err := os.Stat(filepath.Join(localDir, name))
	return errors.Is(err, os.ErrNotExist)
}

// isHybridObjectBusy reports whether a cubestorcli error means "another export
// holds this object" rather than a real failure. cubestorcli reports it as
// "<path> is in use", which is the message lock_nb dies with.
func isHybridObjectBusy(err error) bool {
	return err != nil && strings.Contains(err.Error(), "is in use")
}

// isHybridObjectMissing reports whether the object is simply absent.
//
// cubestorcli reports missing images as "info: <name> not found",
// "open <path>: not found", "<path> do not exist", or
// "open <dir>/<name>: No such file or directory"; os.ErrNotExist is also
// matched for local stat checks.
func isHybridObjectMissing(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	msg := err.Error()
	if strings.Contains(msg, "executable file not found") {
		return false
	}
	return strings.Contains(msg, "No such file") ||
		strings.Contains(msg, "no such file") ||
		strings.Contains(msg, "not found") ||
		strings.Contains(msg, "do not exist") ||
		strings.Contains(msg, "does not exist")
}

// prepareLocked materializes the local overlay from the shared baseline.
//
// cubestord never creates a volume: it opens an existing local file, validates
// its UUID against shared, and fails otherwise. prepare is idempotent -- it
// returns immediately when local already matches shared.
func (s *HybridStore) prepareLocked(ctx context.Context, name string) error {
	_, err := s.command(ctx, "prepare", "--name", name)
	return err
}

func (s *HybridStore) deactivateLocked(ctx context.Context, name string) error {
	device, err := s.findDevice(ctx, name)
	if err != nil {
		return err
	}
	if device == "" {
		s.unpinDevice(name)
		return nil
	}
	if !s.ownsDevice(name) {
		if err := s.validateDeactivateObjectPair(name); err != nil {
			return fmt.Errorf("refuse to deactivate unowned hybrid device %s for %s: %w", device, name, err)
		}
	}
	// Release our read-only cache pin before NBD_DISCONNECT so the kernel sees
	// bd_openers drop to 0 once no live sandbox references the export.
	s.unpinDevice(name)
	// cubestorcli nbd detach flushes the block device before NBD_DISCONNECT and
	// waits on the detach fence until cubestord releases the local file lock, so
	// no separate pre-detach flush subprocess is needed.
	if _, err := s.detachDevice(ctx, name, device); err != nil {
		return err
	}
	s.forgetDevice(name)
	return nil
}

func (s *HybridStore) DeleteByKind(ctx context.Context, name, kind string) error {
	if err := validateHybridName(name); err != nil {
		return err
	}
	if err := validateHybridKind(kind); err != nil {
		return err
	}
	unlock := s.nameLocks.lock(name)
	defer unlock()
	return s.deleteLocked(ctx, name)
}

func (s *HybridStore) deleteLocked(ctx context.Context, name string) error {
	if err := s.deactivateLocked(ctx, name); err != nil {
		return err
	}
	// When cubestor.conf is configured, `delete --name <name>` reads both
	// local-dir and shared-dir from the config file; pass explicit dirs only
	// when running without a config file. Cleanup paths may call delete twice,
	// so treat missing objects reported by cubestorcli as success without
	// pre-statting sharedDir on JuiceFS.
	deleteArgs := []string{"delete", "--name", name}
	if s.configPath == "" {
		deleteArgs = []string{"delete", "--dir", s.sharedDir, "--local-dir", s.localDir, "--name", name}
	}
	_, err := s.command(ctx, deleteArgs...)
	if err != nil {
		if isHybridObjectMissing(err) {
			s.forgetDevice(name)
			return nil
		}
		return err
	}
	s.forgetDevice(name)
	return nil
}

type cubestorInfo struct {
	virtualSize uint64
	full        bool
}

// infoOverlay queries `cubestorcli info` without coupling Cubelet to
// Cubestor's on-disk header layout. When dir is empty, cubestorcli inspects
// the volume using the directories configured in cubestor.conf.
func (s *HybridStore) infoOverlay(ctx context.Context, dir, name string) (cubestorInfo, error) {
	var info cubestorInfo
	if err := ctx.Err(); err != nil {
		return info, err
	}
	args := []string{"info"}
	if dir != "" {
		args = append(args, "--dir", dir)
	}
	args = append(args, "--name", name)
	out, err := s.command(ctx, args...)
	if err != nil {
		if isHybridObjectMissing(err) {
			return info, &CowObjectMissingError{VolumeName: name, Cause: err}
		}
		return info, err
	}
	info, err = parseCubestorInfo(out)
	if err != nil {
		return info, fmt.Errorf("inspect hybrid object %s: %w", name, err)
	}
	return info, nil
}

// GetSizeBytes reports an object's virtual size. Attached block devices
// (/dev/nbdN or /dev/nvmeXnY) are read directly from /sys/block/<dev>/size
// with no subprocess; unattached volumes fall back to `cubestorcli info`.
func (s *HybridStore) GetSizeBytes(ctx context.Context, name string) (uint64, error) {
	if err := validateHybridName(name); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.devMu.Lock()
	device := s.ownedDevice[name]
	s.devMu.Unlock()
	if device != "" {
		if size, err := s.deviceSizeBytes(device); err == nil && size > 0 {
			return size, nil
		}
	}
	info, err := s.infoOverlay(ctx, "", name)
	if err != nil {
		return 0, err
	}
	return info.virtualSize, nil
}

func parseCubestorInfo(out []byte) (cubestorInfo, error) {
	var info cubestorInfo
	var hasSize bool
	var hasLayers bool
	currentLayer := ""
	layerPresent := true
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "layer":
			hasLayers = true
			currentLayer = fields[1]
			layerPresent = true
		case "state":
			layerPresent = fields[1] == "present"
		case "virtual_size":
			if hasLayers && !layerPresent {
				continue
			}
			size, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				return info, fmt.Errorf("invalid virtual_size %q: %w", fields[1], err)
			}
			if size == 0 {
				return info, fmt.Errorf("zero virtual_size")
			}
			info.virtualSize = size
			hasSize = true
		case "flags":
			if hasLayers && (!layerPresent || currentLayer != "shared") {
				continue
			}
			for _, f := range fields[1:] {
				if f == "full" {
					info.full = true
					break
				}
			}
		}
	}
	if !hasSize {
		return info, fmt.Errorf("virtual_size missing from cubestorcli info output")
	}
	return info, nil
}

func (s *HybridStore) GetVolumeInfo(ctx context.Context, name string) (*cubecow.Volume, error) {
	size, err := s.GetSizeBytes(ctx, name)
	if err != nil {
		return nil, err
	}
	device, err := s.findDevice(ctx, name)
	if err != nil {
		return nil, err
	}
	return &cubecow.Volume{Name: name, SizeBytes: size, DevicePath: device}, nil
}

func (s *HybridStore) GetMetrics(ctx context.Context) (map[string]uint64, error) {
	_ = ctx
	metrics := map[string]uint64{
		"total_bytes":    0,
		"used_bytes":     0,
		"volume_count":   0,
		"snapshot_count": 0,
		"local_objects":  0,
	}
	// Scan only the node-local XFS overlay directory; sharedDir holds objects
	// across the entire cluster on JuiceFS, where O(N) FUSE stats stall metrics.
	entries, err := os.ReadDir(s.localDir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if !entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") {
			metrics["local_objects"]++
			info, err := entry.Info()
			if err != nil {
				return nil, err
			}
			if info.Size() > 0 {
				metrics["used_bytes"] += uint64(info.Size())
			}
		}
	}
	metrics["volume_count"] = metrics["local_objects"]
	metrics["total_bytes"] = metrics["used_bytes"]
	return metrics, nil
}

func (s *HybridStore) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	// Snapshot our attachments, then release the map lock: Close must not hold
	// devMu across subprocess calls, or every concurrent attach would block on
	// shutdown. Names are re-checked per object under their own name lock.
	s.devMu.Lock()
	pending := make(map[string]string, len(s.ownedDevice))
	for name, device := range s.ownedDevice {
		pending[name] = device
	}
	s.devMu.Unlock()

	var closeErr error
	for name, device := range pending {
		unlock := s.nameLocks.lock(name)
		if !s.ownsDevice(name) {
			// Another goroutine already detached it while we waited.
			unlock()
			continue
		}
		// Validate this exact worker rather than enumerating other devices.
		actual, identityErr := s.deviceIdentity(device)
		if identityErr != nil || actual.Name != name || actual.Socket != s.socketPath {
			s.unpinDevice(name)
			closeErr = errors.Join(closeErr, fmt.Errorf("cannot verify owned device %s for %s: %v", device, name, identityErr))
			unlock()
			continue
		}
		s.unpinDevice(name)
		// cubestorcli nbd detach flushes the block device before NBD_DISCONNECT
		// and waits for cubestord to release the local file lock.
		if _, err := s.detachDevice(ctx, name, device); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("detach hybrid object %s: %w", name, err))
			unlock()
			continue
		}
		s.forgetDevice(name)
		unlock()
	}
	s.unpinAllDevices()
	return closeErr
}

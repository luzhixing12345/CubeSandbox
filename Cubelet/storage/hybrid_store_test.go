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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tencentcloud/CubeSandbox/Cubelet/storage/cow"
)

// hybridTestArgs strips the shared config prefix and the `overlay` namespace so
// a fake runner can switch on the bare subcommand, exactly like a caller reading
// the command Cubelet would have issued.
func hybridTestArgs(args []string) []string {
	for len(args) >= 2 && args[0] == "-c" {
		args = args[2:]
	}
	if len(args) > 1 && (args[0] == "overlay" || args[0] == "nbd") {
		args = args[1:]
	}
	return args
}
// hybridTestImageData returns fake on-disk content carrying info fields for the
// fake `cubestorcli overlay info` runner. Cubelet itself never decodes
// Cubestor's binary header format.
func hybridTestImageData(size uint64) []byte {
	return []byte(fmt.Sprintf("virtual_size %d\nflags full\n", size))
}

// hybridTestImages writes one fake image named name into each directory.
func hybridTestImages(t *testing.T, name string, size uint64, dirs ...string) {
	t.Helper()
	raw := hybridTestImageData(size)
	for _, dir := range dirs {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func newFakeHybridStore(t *testing.T) (*HybridStore, *[]string) {
	t.Helper()
	root := t.TempDir()
	localDir := filepath.Join(root, "local")
	sharedDir := filepath.Join(root, "shared")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sharedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	device := "/dev/nbd7"
	calls := []string{}
	attached := map[string]bool{}
	var runnerMu sync.Mutex
	store := &HybridStore{
		cubestorCLIPath: "cubestorcli",
		socketPath:      filepath.Join(root, "cubestor.sock"),
		localDir:        localDir,
		sharedDir:       sharedDir,
		timeout:         time.Second,
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		runnerMu.Lock()
		defer runnerMu.Unlock()
		calls = append(calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if len(args) == 0 {
			return []byte("ok\n"), nil
		}
		switch args[0] {
		case "devices":
			var lines []string
			for name := range attached {
				lines = append(lines, "nbd7 size 8388608 plugin cubestor name "+name)
			}
			return []byte(strings.Join(lines, "\n")), nil
		case "prepare":
			// Attaching needs a consistent local overlay; prepare creates it.
			name := args[len(args)-1]
			for _, dir := range []string{localDir, sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
			return []byte("prepared " + filepath.Join(localDir, name) + " blocks 1\n"), nil
		case "attach":
			name := args[len(args)-1]
			for _, dir := range []string{localDir, sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
			attached[name] = true
			return []byte("name " + name + "\ndevice " + device + "\nsize 8388608\n"), nil
		case "clone":
			return []byte("cloned a -> b\ncloned a -> b\nsize 8388608\n"), nil
		case "info":
			var dir, name string
			for i := 1; i < len(args); i++ {
				switch args[i] {
				case "--dir":
					if i+1 < len(args) {
						dir = args[i+1]
						i++
					}
				case "--name":
					if i+1 < len(args) {
						name = args[i+1]
						i++
					}
				}
			}
			dirs := []string{localDir, sharedDir}
			if dir != "" {
				dirs = []string{dir}
			}
			for _, d := range dirs {
				path := filepath.Join(d, name)
				raw, err := os.ReadFile(path)
				if err == nil {
					return append([]byte("file "+path+"\n"), raw...), nil
				}
			}
			return []byte("cubestorcli: open " + filepath.Join(dirs[len(dirs)-1], name) + ": No such file or directory"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}
	return store, &calls
}

func TestHybridResolveDevPathReusesAttachedDevice(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)

	first, err := store.ResolveDevPath(context.Background(), "demo", cowKindVolume)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.ResolveDevPath(context.Background(), "demo", cowKindSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("device changed: first=%q second=%q", first, second)
	}
	attaches := 0
	for _, call := range *calls {
		if strings.HasPrefix(call, "attach ") {
			attaches++
		}
	}
	if attaches != 1 {
		t.Fatalf("attach calls=%d, want 1; calls=%v", attaches, *calls)
	}
}

func TestHybridResolveDevPathConcurrentConnectsOnce(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			device, err := store.ResolveDevPath(context.Background(), "concurrent", cowKindVolume)
			if err == nil && device != "/dev/nbd7" {
				err = fmt.Errorf("device=%q, want /dev/nbd7", device)
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	attaches := 0
	for _, call := range *calls {
		if strings.HasPrefix(call, "attach ") {
			attaches++
		}
	}
	if attaches != 1 {
		t.Fatalf("attach calls=%d, want 1; calls=%v", attaches, *calls)
	}
}

func TestHybridCreateMemoryVolumeUsesCubestor(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)

	volume, err := store.CreateMemoryVolume(context.Background(), "template-a", 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	if volume.VolumeName != "tpl-template-a-memory" || volume.SizeBytes != 8<<20 {
		t.Fatalf("unexpected volume: %+v", volume)
	}
	joined := strings.Join(*calls, "\n")
	for _, want := range []string{"create --size 8388608", "attach --name tpl-template-a-memory"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %q: %v", want, *calls)
		}
	}
}

func TestHybridCreateAlignsSizeToOverlayBlock(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)

	volume, err := store.CreateMemoryVolume(context.Background(), "unaligned", 4097)
	if err != nil {
		t.Fatal(err)
	}
	if volume.SizeBytes != 8192 {
		t.Fatalf("size=%d, want 8192", volume.SizeBytes)
	}
	if !strings.Contains((*calls)[0], "create --size 8192") {
		t.Fatalf("create was not aligned: calls=%v", *calls)
	}
}

func TestHybridCreateRefusesOrphanLocalObject(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-orphan-memory"
	if err := os.WriteFile(filepath.Join(store.localDir, name), []byte("dirty"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := store.create(context.Background(), name, 4096, cowKindVolume)
	if !errors.Is(err, ErrCowObjectAlreadyExists) {
		t.Fatalf("create error=%v, want ErrCowObjectAlreadyExists", err)
	}
	if len(*calls) != 0 {
		t.Fatalf("cubestor called despite local collision: %v", *calls)
	}
}

func TestHybridCreateCleansObjectWhenConnectResultIsMalformed(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-bad-attach-memory"
	attached := false
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "create":
			if err := os.WriteFile(filepath.Join(store.sharedDir, name), []byte("shared"), 0o600); err != nil {
				return nil, err
			}
		case "attach":
			attached = true
			return []byte("name " + name + "\n"), nil
		case "devices":
			if attached {
				return []byte("nbd7 size 8192 plugin cubestor name " + name), nil
			}
		case "detach":
			attached = false
		}
		return []byte("ok\n"), nil
	}

	_, err := store.create(context.Background(), name, 4096, cowKindVolume)
	if err == nil || !strings.Contains(err.Error(), "returned no device") {
		t.Fatalf("create error=%v, want malformed attach error", err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "detach --device /dev/nbd7") ||
		!strings.Contains(joined, "delete --dir "+store.sharedDir+" --local-dir "+store.localDir+" --name "+name) {
		t.Fatalf("create did not clean malformed attachment:\n%s", joined)
	}
}

func TestHybridCloneFlushesSourceAndReturnsSize(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	source := "sb-source-rootfs-gen0"
	if err := os.WriteFile(filepath.Join(store.localDir, source), []byte("local"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.sharedDir, source), []byte("shared"), 0o600); err != nil {
		t.Fatal(err)
	}
	device := "/dev/nbd7"
	if _, err := store.ResolveDevPath(context.Background(), source, cowKindVolume); err != nil {
		t.Fatal(err)
	}

	volume, err := store.clone(context.Background(), source, "tpl-dest-rootfs", cowKindSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if volume.SizeBytes != 8<<20 {
		t.Fatalf("size=%d, want %d", volume.SizeBytes, 8<<20)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "flush --device "+device) ||
		!strings.Contains(joined, "clone --follow true "+source+" tpl-dest-rootfs") {
		t.Fatalf("unexpected calls:\n%s", joined)
	}
}

// GetSizeBytes reads an attached block device's size directly from sysfs with no
// subprocess, and falls back to `cubestorcli info` when unattached.
func TestHybridGetSizeBytesUsesDeviceThenOverlayInfo(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-size-memory"
	if err := os.WriteFile(filepath.Join(store.localDir, name), hybridTestImageData(8192), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.sharedDir, name), hybridTestImageData(16384), 0o600); err != nil {
		t.Fatal(err)
	}

	// Unattached: falls back to `cubestorcli info`.
	size, err := store.GetSizeBytes(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if size != 8192 {
		t.Fatalf("size=%d, want 8192 from cubestorcli info", size)
	}
	if got := strings.Join(*calls, "\n"); !strings.Contains(got, "info --name "+name) {
		t.Fatalf("expected info call, got: %v", *calls)
	}

	// Attached: reads the device size directly without spawning cubestorcli.
	*calls = nil
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		if device == "/dev/nbd7" {
			return hybridDeviceIdentity{PID: "42", Socket: store.socketPath, Name: name, SizeBytes: 12288}, nil
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	store.rememberDevice(name, "/dev/nbd7")
	size, err = store.GetSizeBytes(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if size != 12288 {
		t.Fatalf("attached size=%d, want 12288 from device size", size)
	}
	if len(*calls) != 0 {
		t.Fatalf("expected zero cubestorcli calls for attached device, got: %v", *calls)
	}
}

// An object published on another node has no local overlay here, so the shared
// image is the only place left to ask.
func TestHybridGetSizeBytesFallsBackToShared(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	name := "tpl-remote-only-memory"
	if err := os.WriteFile(filepath.Join(store.sharedDir, name), hybridTestImageData(4096), 0o600); err != nil {
		t.Fatal(err)
	}

	size, err := store.GetSizeBytes(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if size != 4096 {
		t.Fatalf("size=%d, want 4096", size)
	}
}

// Missing in both places is the only case that means "the object is gone".
func TestHybridGetSizeBytesReportsMissingWhenBothSidesLackIt(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)

	_, err := store.GetSizeBytes(context.Background(), "tpl-absent-memory")
	if !errors.Is(err, ErrCowObjectMissing) {
		t.Fatalf("error=%v, want ErrCowObjectMissing", err)
	}
}

func TestHybridCloneStopsWhenDeviceDiscoveryFails(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	source := "sb-source-rootfs-gen0"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, source), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return nil, errors.New("device enumeration failed")
		}
		return []byte("ok\n"), nil
	}

	_, err := store.clone(context.Background(), source, "tpl-dest-rootfs", cowKindSnapshot)
	if err == nil || !strings.Contains(err.Error(), "device enumeration failed") {
		t.Fatalf("clone error=%v, want device discovery failure", err)
	}
	for _, call := range *calls {
		if strings.HasPrefix(call, "clone ") {
			t.Fatalf("clone continued after discovery failure: %v", *calls)
		}
	}
}

func TestHybridCloneImmutableSourceSkipsDevices(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		source    string
		wantQuery bool
	}{
		{source: "tpl-base-rootfs", wantQuery: false},
		{source: "tpl-base-memory", wantQuery: false},
		{source: "tpl-base-build-rootfs", wantQuery: true},
		{source: "sb-live-rootfs-gen0", wantQuery: true},
	} {
		store, calls := newFakeHybridStore(t)
		for _, dir := range []string{store.localDir, store.sharedDir} {
			if err := os.WriteFile(filepath.Join(dir, tc.source), hybridTestImageData(8192), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := store.clone(context.Background(), tc.source, "sb-child-rootfs-gen0", cowKindVolume); err != nil {
			t.Fatalf("clone %s: %v", tc.source, err)
		}
		joined := strings.Join(*calls, "\n")
		gotQuery := strings.Contains(joined, "devices")
		if gotQuery != tc.wantQuery {
			t.Fatalf("source=%s devices queried=%v, want %v (calls: %v)", tc.source, gotQuery, tc.wantQuery, *calls)
		}
	}
}

func TestHybridCloneCleansDestinationWhenInfoFails(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	source, destination := "tpl-source-rootfs", "tpl-dest-rootfs"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, source), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return nil, nil
		case "clone":
			// Omit `size <bytes>` so clone falls back to `overlay info`, and
			// leave destination files behind so cleanup has to delete them.
			for _, dir := range []string{store.localDir, store.sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, destination), []byte("corrupt"), 0o600); err != nil {
					return nil, err
				}
			}
			return []byte("cloned a -> b\n"), nil
		case "info":
			return []byte("cubestorcli: not a cubestor image"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}

	_, err := store.clone(context.Background(), source, destination, cowKindSnapshot)
	if err == nil || !strings.Contains(err.Error(), "not a cubestor image") {
		t.Fatalf("clone error=%v, want info failure", err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "delete --dir "+store.sharedDir+" --local-dir "+store.localDir+" --name "+destination) {
		t.Fatalf("destination was not cleaned:\n%s", joined)
	}
}

func TestNewHybridStoreRequiresOptIn(t *testing.T) {
	if _, err := newHybridStore(&Config{}); !errorsIs(err, ErrHybridNotConfigured) {
		t.Fatalf("newHybridStore error=%v, want ErrHybridNotConfigured", err)
	}
}

func TestNewHybridStoreDefaultsToHybridLocalAndMountedRemote(t *testing.T) {
	root := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg := &Config{DataPath: root}
	cfg.Cow.Hybrid.Enable = true
	cfg.Cow.Hybrid.CubestorCLIPath = executable
	cfg.Cow.JFS.MountPath = filepath.Join(root, "jfs")

	previous := checkJFSMount
	t.Cleanup(func() { checkJFSMount = previous })
	var checked string
	checkJFSMount = func(path string) error {
		checked = path
		return nil
	}

	store, err := newHybridStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if store.localDir != filepath.Join(root, "hybrid", "local") {
		t.Fatalf("localDir=%q", store.localDir)
	}
	if store.sharedDir != filepath.Join(root, "hybrid", "remote") {
		t.Fatalf("sharedDir=%q", store.sharedDir)
	}
	if checked != store.sharedDir {
		t.Fatalf("checked mount=%q, want %q", checked, store.sharedDir)
	}
}

func TestStoreForBackendHybrid(t *testing.T) {
	store, _ := newFakeHybridStore(t)
	previous := localStorage
	localStorage = &local{
		config:        &Config{StorageBackend: StorageBackendCow, Cow: CowInlineConfig{Hybrid: CowHybridUserConfig{Enable: true}}},
		hybridManager: store,
	}
	t.Cleanup(func() { localStorage = previous })

	got, err := StoreFor("cubestor")
	if err != nil {
		t.Fatal(err)
	}
	if got != store {
		t.Fatalf("StoreFor(cubestor)=%T, want injected HybridStore", got)
	}
}

// A device served by a different cubestord must never be adopted: the export
// name collides but the bytes belong to another daemon's volume.
func TestHybridIgnoresDeviceFromAnotherPlugin(t *testing.T) {
	store, calls := newFakeHybridStore(t)
	device := "/dev/nbd7"
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd7 size 8388608 plugin cubestor name demo socket /run/other.sock\n"), nil
		}
		if args[0] == "attach" {
			for _, dir := range []string{store.localDir, store.sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, "demo"), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
			return []byte("name demo\ndevice " + device + "\nsize 8388608\n"), nil
		}
		return nil, nil
	}
	got, err := store.ResolveDevPath(context.Background(), "demo", cowKindVolume)
	if err != nil {
		t.Fatal(err)
	}
	if got != device {
		t.Fatalf("device=%q, want %q", got, device)
	}
	if !strings.Contains(strings.Join(*calls, "\n"), "attach --name demo") {
		t.Fatalf("foreign plugin device was reused: calls=%v", *calls)
	}
}

func TestHybridRefusesOverlayDeviceWithoutConfiguredObjectPair(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd9 size 8388608 plugin cubestor name foreign"), nil
		}
		return nil, nil
	}

	_, err := store.ResolveDevPath(context.Background(), "foreign", cowKindVolume)
	if err == nil || !strings.Contains(err.Error(), "refuse unowned hybrid device") {
		t.Fatalf("ResolveDevPath error=%v, want ownership rejection", err)
	}
	if len(*calls) != 1 || (*calls)[0] != "devices" {
		t.Fatalf("unexpected calls for foreign device: %v", *calls)
	}
}

func TestHybridPublishesCloneNotLiveSource(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	source := "tpl-tpl-x-build-rootfs"
	destination := "tpl-tpl-x-rootfs"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		for _, name := range []string{source, destination} {
			if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The source is a live export: publish must clone it and never detach it,
	// because the temporary build sandbox may still be running against it.
	// Only the freshly created clone is synced.
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return []byte("nbd0 size 8192 plugin cubestor name " + source), nil
		case "info":
			return hybridTestImageData(8192), nil
		}
		return []byte("ok\n"), nil
	}

	if _, err := store.CommitTemplateRootfs(context.Background(), source, "tpl-x"); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if strings.Contains(joined, "detach") {
		t.Fatalf("publish detached a live source export:\n%s", joined)
	}
	cloneAt := strings.Index(joined, "clone ")
	if cloneAt < 0 {
		t.Fatalf("commit did not clone the build rootfs:\n%s", joined)
	}
	syncAt := strings.Index(joined, "sync --name "+destination)
	if syncAt < 0 || syncAt < cloneAt {
		t.Fatalf("publish must sync the clone after cloning:\n%s", joined)
	}
}

// cube 流程保证发布时没有写入方，因此 publish 只做合并：不 detach、不解冻。
// detach 会打断正在映射同一 export 的恢复路径。
// A template's local overlay is marked as a cache only when sync succeeds.
func TestHybridPublishTemplateMemorySkipsMarkSharedWhenSyncFails(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-unpublished-memory"
	if err := os.WriteFile(filepath.Join(store.localDir, name), hybridTestImageData(8192), 0o600); err != nil {
		t.Fatal(err)
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		if hybridTestArgs(args)[0] == "sync" {
			return []byte("sync failed"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err == nil {
		t.Fatal("failed sync must return an error")
	}
	if joined := strings.Join(*calls, "\n"); strings.Contains(joined, "mark-shared") {
		t.Fatalf("must not mark-shared after failed sync:\n%s", joined)
	}
}

func TestHybridPublishTemplateMemoryMarksShared(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-published-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	syncAt := strings.Index(joined, "sync --name "+name)
	markAt := strings.Index(joined, "mark-shared --name "+name)
	if syncAt < 0 || markAt < 0 || markAt < syncAt {
		t.Fatalf("mark must follow the sync:\n%s", joined)
	}
	if strings.Contains(joined, "attach") || strings.Contains(joined, "detach") {
		t.Fatalf("publishing must not touch devices:\n%s", joined)
	}
}

// A vanished object is not a failure: the template was deleted under us and
// there is nothing left to mark.
func TestHybridPublishTemplateMemoryToleratesMissingObjectOnMark(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	name := "tpl-tpl-gone-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if hybridTestArgs(args)[0] == "mark-shared" {
			return nil, fmt.Errorf("open %s: No such file or directory", filepath.Join(store.localDir, name))
		}
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err != nil {
		t.Fatalf("a deleted object must not fail the publish: %v", err)
	}
}

func TestHybridPublishTemplateMemoryDoesNotTouchDevice(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-published-memory"
	hybridTestImages(t, name, 8192, store.localDir, store.sharedDir)
	store.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		trimmed := hybridTestArgs(args)
		switch trimmed[0] {
		case "devices":
			return []byte("nbd4 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "sync --name "+name) {
		t.Fatalf("template publish must merge the local overlay:\n%s", joined)
	}
	for _, forbidden := range []string{"detach", "attach", "devices"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("publish must not %q:\n%s", forbidden, joined)
		}
	}
}

func TestHybridCommitTemplateMemoryLeavesLiveSourceAttached(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	source := "sb-demo-memory"
	destination := "tpl-tpl-x-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		for _, name := range []string{source, destination} {
			if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return []byte("nbd2 size 8192 plugin cubestor name " + source), nil
		case "attach":
			return []byte("name " + destination + "\ndevice /dev/nbd3\nsize 8192\n"), nil
		case "info":
			return hybridTestImageData(8192), nil
		}
		return []byte("ok\n"), nil
	}

	if _, err := store.CommitTemplateMemory(context.Background(), source, "tpl-x", 8192); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	for _, forbidden := range []string{"detach", "sync "} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("memory commit must not %q the running source:\n%s", forbidden, joined)
		}
	}
}

// A template's memory image must reach the shared store before the template is
// announced READY. Without this the data lived only in this node's local XFS
// overlay (shared block_count was 0), so a peer cloning the template read an
// empty image and a restart on a node without that overlay booted zeroed memory.
func TestHybridPublishTemplateMemoryMergesIntoShared(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-x-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return nil, nil // the template path detaches before publishing
		case "info":
			return []byte("flags clean\ngeneration 1\n"), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "sync --name "+name) {
		t.Fatalf("template memory was not published to the shared store:\n%s", joined)
	}
	for _, forbidden := range []string{"detach", "attach"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("publishing template memory must not %q:\n%s", forbidden, joined)
		}
	}
}

// Publishing a completed memory image is valid while a reader still holds the
// export: the snapshot flow only guarantees no writes, not that the export is
// detached, and sync merges under the shared read lock.
func TestHybridPublishTemplateMemoryWhileAttached(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-busy-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd5 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.PublishTemplateMemory(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(*calls, "\n"), "sync --name "+name) {
		t.Fatalf("attached template memory was not published: %v", *calls)
	}
}

// Deactivation must NOT publish inline: the merge is a whole-overlay copy that
// made snapshot latency 64% worse (1960ms of 3042ms) and it has to take an
// exclusive lock, so it belongs to the background publisher. This test pins
// that deactivate only detaches: detach carries the flush itself.
func TestHybridDeactivateDoesNotPublishInline(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-tpl-x-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.ownedDevice = map[string]string{name: "/dev/nbd2"}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd2 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.DeactivateByKind(context.Background(), name, cowKindVolume); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if strings.Contains(joined, "sync ") {
		t.Fatalf("deactivate must not sync inline; the publisher owns that:\n%s", joined)
	}
	if !strings.Contains(joined, "detach --device /dev/nbd2") {
		t.Fatalf("deactivate must detach:\n%s", joined)
	}
	if strings.Contains(joined, "flush --device /dev/nbd2") {
		t.Fatalf("deactivate must not issue a redundant flush before detach:\n%s", joined)
	}
}

// Capture finalization detaches the snapshot memory device immediately so
// captured/paused snapshots do not leak kernel NBD/NVMe slots and cubestord
// FDs while keeping the local overlay warm for background `sync` and future
// restores.
func TestHybridDeactivateByKindDetachesSnapshotDevice(t *testing.T) {
	store, calls := newFakeHybridStore(t)
	name := "tpl-snap-x-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	attached := true
	store.readDevice = func(string) (hybridDeviceIdentity, error) {
		if !attached {
			return hybridDeviceIdentity{}, os.ErrNotExist
		}
		return hybridDeviceIdentity{PID: "123", Socket: store.socketPath, Name: name}, nil
	}
	store.rememberDevice(name, "/dev/nbd2")
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			if attached {
				return []byte("nbd2 size 8192 plugin cubestor name " + name), nil
			}
			return nil, nil
		case "detach":
			attached = false
			return []byte("ok\n"), nil
		case "attach":
			attached = true
			return []byte("device /dev/nbd2\n"), nil
		}
		return []byte("ok\n"), nil
	}
	if err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "detach --device /dev/nbd2") {
		t.Fatalf("capture finalization must detach device:\n%s", joined)
	}
	for _, forbidden := range []string{"seal", "sync", "flush"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("capture finalization must not run %q:\n%s", forbidden, joined)
		}
	}
	if store.ownsDevice(name) {
		t.Fatal("finalization must forget the detached device")
	}
	// Repeating DeactivateByKind on an already-detached export is a no-op.
	*calls = nil
	if err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(*calls, "\n"), "detach") {
		t.Fatalf("repeated capture finalization on detached export must not detach again:\n%s", strings.Join(*calls, "\n"))
	}
	// Background publish still syncs the detached local overlay cleanly.
	*calls = nil
	if err := store.publishVolume(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	joined = strings.Join(*calls, "\n")
	if !strings.Contains(joined, "sync --name "+name) {
		t.Fatalf("publish must sync the object: %s", joined)
	}
	if strings.Contains(joined, "seal") || strings.Contains(joined, "flush") {
		t.Fatalf("publish must not seal or flush: %s", joined)
	}
	// A subsequent restore re-attaches on demand.
	*calls = nil
	if dev, err := store.ResolveSnapshotMemory(context.Background(), name, cowKindSnapshot); err != nil || dev != "/dev/nbd2" {
		t.Fatalf("restore did not re-attach device: %s %v", dev, err)
	}
	if !strings.Contains(strings.Join(*calls, "\n"), "attach --name "+name) {
		t.Fatalf("restore after detach must re-attach:\n%s", strings.Join(*calls, "\n"))
	}
}

func TestHybridDeactivateByKindPropagatesDetachErrorAndSkipsDetached(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-snap-detach-err-memory"
	hybridTestImages(t, name, 8192, store.localDir, store.sharedDir)
	store.readDevice = func(string) (hybridDeviceIdentity, error) {
		return hybridDeviceIdentity{PID: "123", Socket: store.socketPath, Name: name}, nil
	}
	store.rememberDevice(name, "/dev/nbd5")
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		if hybridTestArgs(args)[0] == "detach" {
			return []byte("detach /dev/nbd5: I/O error"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}
	err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot)
	if err == nil || !strings.Contains(err.Error(), "detach --device /dev/nbd5") {
		t.Fatalf("expected detach error, got %v", err)
	}

	// Unattached volume is a no-op.
	store.forgetDevice(name)
	*calls = nil
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		return nil, nil
	}
	if err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatalf("detached volume should be a no-op: %v", err)
	}
	if strings.Contains(strings.Join(*calls, "\n"), "detach") {
		t.Fatalf("detached volume must not detach:\n%s", strings.Join(*calls, "\n"))
	}
}

func TestHybridDeactivateDetachesUnownedDeviceWithMissingBackingFiles(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-snap-deleted-remote-memory"
	// Neither localDir/<name> nor sharedDir/<name> exists (e.g. deleted by
	// another node while Cubelet restarted and lost ownedDevice state).
	store.readDevice = func(string) (hybridDeviceIdentity, error) {
		return hybridDeviceIdentity{
			PID:    "123",
			Socket: store.socketPath,
			Name:   name,
		}, nil
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		if hybridTestArgs(args)[0] == "devices" {
			return []byte("nbd7 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatalf("DeactivateByKind on unowned deleted backing failed: %v", err)
	}
	if !strings.Contains(strings.Join(*calls, "\n"), "detach --device /dev/nbd7") {
		t.Fatalf("expected detach for unowned orphaned device, calls=%v", *calls)
	}
}

// publishVolume is what the background publisher runs: merge local into shared.
// It must NOT detach: the same object name is what a restore attaches right
// before the shim mmaps it, so detaching whatever findDevice returns destroyed a
// live restore (GuestMemoryRegion(MappingPastEof) on the freshly opened device).
// It must NOT re-attach either: an attached export after the snapshot RPC
// returns races delete/GC and surfaces as "cubestorcli delete ... is in use".
func TestHybridPublishVolumeNeverDetachesOrReattaches(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-snap-x-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return nil, nil // nothing attached: the snapshot path already detached
		case "info":
			return []byte("flags clean\ngeneration 1\n"), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.publishVolume(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "sync --name "+name) {
		t.Fatalf("publish must sync:\n%s", joined)
	}
	for _, forbidden := range []string{"detach", "attach", "seal", "flush"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("publish must not %q:\n%s", forbidden, joined)
		}
	}
}

// Attached objects publish without inspecting or touching devices.
func TestHybridPublishVolumeAllowsAttachedSnapshot(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-snap-busy-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd5 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	err := store.publishVolume(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	for _, forbidden := range []string{"detach", "devices"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("publish must not %q:\n%s", forbidden, joined)
		}
	}
}

// cubestorcli sync dies with "<path> is in use" when another export holds the
// lock. That has to be recognised as busy rather than as a broken package.
func TestHybridPublishVolumeTreatsLockContentionAsBusy(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	name := "tpl-snap-contended-memory"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		args = hybridTestArgs(args)
		switch args[0] {
		case "sync":
			return []byte("cubestorcli: " + store.localDir + "/" + name + " is in use"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}

	err := store.publishVolume(context.Background(), name)
	if !errors.Is(err, errHybridPublishBusy) {
		t.Fatalf("publish error=%v, want busy", err)
	}
}

func TestHybridPublishVolumeFencesSameNameThroughSync(t *testing.T) {
	store, _ := newFakeHybridStore(t)
	name := "tpl-snap-fenced-memory"
	syncStarted := make(chan struct{})
	releaseSync := make(chan struct{})
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		args = hybridTestArgs(args)
		switch args[0] {
		case "sync":
			close(syncStarted)
			<-releaseSync
		}
		return []byte("ok\n"), nil
	}

	published := make(chan error, 1)
	go func() { published <- store.publishVolume(context.Background(), name) }()
	select {
	case <-syncStarted:
	case <-time.After(time.Second):
		t.Fatal("publisher did not reach sync")
	}

	lockAcquired := make(chan struct{})
	go func() {
		unlock := store.nameLocks.lock(name)
		close(lockAcquired)
		unlock()
	}()
	select {
	case <-lockAcquired:
		t.Fatal("same-name operation entered while publish sync was running")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseSync)
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	select {
	case <-lockAcquired:
	case <-time.After(time.Second):
		t.Fatal("same-name operation remained fenced after publish completed")
	}
}

func TestHybridDeactivateSkipsPublishForSandboxVolumes(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "sb-demo-rootfs-gen0"
	for _, dir := range []string{store.localDir, store.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store.ownedDevice = map[string]string{name: "/dev/nbd3"}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "devices" {
			return []byte("nbd3 size 8192 plugin cubestor name " + name), nil
		}
		return []byte("ok\n"), nil
	}

	if err := store.DeactivateByKind(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	for _, call := range *calls {
		if strings.HasPrefix(call, "sync ") {
			t.Fatalf("sandbox volume must not be synced on deactivate: %v", *calls)
		}
	}
}

func TestHybridConcurrentCreateIsNotSerialized(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	// Each cubestorcli create blocks until released, so the test can prove that
	// unrelated names make progress at the same time. With the previous
	// store-wide mutex the second create could not even start, which is what
	// made template start (create rootfs + memory per sandbox) scale linearly
	// worse with concurrency.
	const concurrent = 4
	started := make(chan string, concurrent)
	release := make(chan struct{})
	var once sync.Once

	store.run = func(ctx context.Context, _ string, args ...string) ([]byte, error) {
		args = hybridTestArgs(args)
		switch args[0] {
		case "create":
			name := args[len(args)-1]
			started <- name
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			for _, dir := range []string{store.localDir, store.sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
		case "prepare":
			for _, dir := range []string{store.localDir, store.sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, args[len(args)-1]), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
		case "attach":
			name := args[len(args)-1]
			return []byte("name " + name + "\ndevice /dev/nbd7\nsize 8192\n"), nil
		case "devices":
			return nil, nil
		}
		return []byte("ok\n"), nil
	}

	var wg sync.WaitGroup
	for i := 0; i < concurrent; i++ {
		name := fmt.Sprintf("tpl-concurrent-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := store.create(context.Background(), name, 8192, cowKindVolume); err != nil {
				t.Errorf("create %s: %v", name, err)
			}
		}()
	}

	for i := 0; i < concurrent; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			once.Do(func() { close(release) })
			wg.Wait()
			t.Fatalf("only %d/%d creates started concurrently; creates are serialized", i, concurrent)
		}
	}
	once.Do(func() { close(release) })
	wg.Wait()
}

func TestHybridConcurrentSameNameCreateOnlyOneWins(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	name := "tpl-same-name"
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		switch args[0] {
		case "create":
			for _, dir := range []string{store.localDir, store.sharedDir} {
				if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
					return nil, err
				}
			}
		case "prepare":
			// create already produced both sides, so nothing to materialize.
		case "attach":
			return []byte("name " + name + "\ndevice /dev/nbd7\nsize 8192\n"), nil
		case "devices":
			return nil, nil
		}
		return []byte("ok\n"), nil
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	created, existed := 0, 0
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.create(context.Background(), name, 8192, cowKindVolume)
			mu.Lock()
			switch {
			case err == nil:
				created++
			case errors.Is(err, ErrCowObjectAlreadyExists):
				existed++
			default:
				t.Errorf("unexpected create error: %v", err)
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if created != 1 || existed != 3 {
		t.Fatalf("created=%d existed=%d, want exactly one winner", created, existed)
	}
}

// Publishing must only ever touch the snapshot's own volumes. The volumes a
// running VM depends on -- its sb-<id>-rootfs-genN and the template's
// tpl-<id>-memory -- must never be detached by the publisher, or the VM loses
// its backing device while it is still running.
func TestHybridPublishTargetsOnlySnapshotOwnedVolumes(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	if err := WriteSnapshotCatalogFor(cow.BackendHybrid, &SnapshotCatalogEntry{
		SnapshotID:   "snap-owned",
		SnapshotPath: filepath.Join(store.sharedDir, "snap-owned"),
		RootfsVol:    "tpl-snap-owned-rootfs",
		RootfsKind:   cowKindSnapshot,
		MemoryVol:    "tpl-snap-owned-memory",
		MemoryKind:   cowKindSnapshot,
	}); err != nil {
		t.Fatal(err)
	}

	names, err := hybridPackageObjectNames(context.Background(), "snap-owned")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"tpl-snap-owned-rootfs", "tpl-snap-owned-memory"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("package volumes=%v, want %v", names, want)
	}
	for _, name := range names {
		if strings.HasPrefix(name, "sb-") {
			t.Fatalf("publisher must never receive a live sandbox volume: %s", name)
		}
	}
}

func TestHybridCloseDetachesOnlyOwnedDevices(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		for name, dev := range store.ownedDevice {
			if dev == device {
				return hybridDeviceIdentity{PID: "100", Name: name, Socket: store.socketPath}, nil
			}
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	store.ownedDevice = map[string]string{"owned": "/dev/nbd7"}

	if err := store.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if strings.Contains(joined, "devices") {
		t.Fatalf("Close enumerated foreign devices:\n%s", joined)
	}
	if !strings.Contains(joined, "detach --device /dev/nbd7") {
		t.Fatalf("owned device was not detached:\n%s", joined)
	}
	if strings.Contains(joined, "flush --device /dev/nbd7") {
		t.Fatalf("Close must not issue a redundant flush before detach:\n%s", joined)
	}
	if len(store.ownedDevice) != 0 {
		t.Fatalf("owned mappings remain after Close: %v", store.ownedDevice)
	}
}

func TestHybridCloseContinuesAfterOneDetachFailure(t *testing.T) {
	t.Parallel()
	store, calls := newFakeHybridStore(t)
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		for name, dev := range store.ownedDevice {
			if dev == device {
				return hybridDeviceIdentity{PID: "100", Name: name, Socket: store.socketPath}, nil
			}
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	store.ownedDevice = map[string]string{
		"bad":  "/dev/nbd7",
		"good": "/dev/nbd8",
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		*calls = append(*calls, strings.Join(args, " "))
		args = hybridTestArgs(args)
		if args[0] == "detach" && args[2] == "/dev/nbd7" {
			return nil, errors.New("detach failed")
		}
		return []byte("ok\n"), nil
	}

	err := store.Close(context.Background())
	if err == nil || !strings.Contains(err.Error(), "detach failed") {
		t.Fatalf("Close error=%v, want detach failure", err)
	}
	joined := strings.Join(*calls, "\n")
	if !strings.Contains(joined, "detach --device /dev/nbd8") {
		t.Fatalf("Close did not continue with healthy device:\n%s", joined)
	}
	if _, ok := store.ownedDevice["good"]; ok {
		t.Fatalf("successfully closed device remained owned: %v", store.ownedDevice)
	}
	if _, ok := store.ownedDevice["bad"]; !ok {
		t.Fatalf("failed device ownership was lost: %v", store.ownedDevice)
	}
}

func TestLocalCloseClearsHybridManagerOnError(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		for name, dev := range store.ownedDevice {
			if dev == device {
				return hybridDeviceIdentity{PID: "100", Name: name, Socket: store.socketPath}, nil
			}
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	store.ownedDevice = map[string]string{"bad": "/dev/nbd7"}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		args = hybridTestArgs(args)
		if args[0] == "detach" {
			return nil, errors.New("detach failed")
		}
		return []byte("ok\n"), nil
	}
	l := &local{hybridManager: store}

	err := l.Close()
	if err == nil || !strings.Contains(err.Error(), "detach failed") {
		t.Fatalf("Close error=%v, want detach failure", err)
	}
	if l.hybridManager != nil {
		t.Fatal("hybrid manager was not cleared")
	}
}

func TestHybridMetricsContainCommonKeys(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	if err := os.WriteFile(filepath.Join(store.localDir, "local"), []byte("1234"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.sharedDir, "shared"), []byte("12345678"), 0o600); err != nil {
		t.Fatal(err)
	}

	metrics, err := store.GetMetrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range cowMetricKeys {
		if _, ok := metrics[key]; !ok {
			t.Fatalf("missing metric %q: %v", key, metrics)
		}
	}
	if metrics["used_bytes"] != 4 || metrics["volume_count"] != 1 || metrics["local_objects"] != 1 {
		t.Fatalf("unexpected metrics: %v", metrics)
	}
}

func TestInspectHybridMissingObject(t *testing.T) {
	store, _ := newFakeHybridStore(t)
	// Nothing is written into local-dir or shared-dir, so the header read fails
	// with ENOENT -- the same signal the old `size` probe produced.
	previous := localStorage
	localStorage = &local{
		config:        &Config{StorageBackend: StorageBackendCow, Cow: CowInlineConfig{Hybrid: CowHybridUserConfig{Enable: true}}},
		hybridManager: store,
	}
	t.Cleanup(func() { localStorage = previous })

	statuses, err := InspectObjectsFor(context.Background(), cow.BackendHybrid, []CowObjectRef{{
		Name: "missing", Kind: cowKindVolume,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 1 || statuses[0].Exists {
		t.Fatalf("unexpected statuses: %+v", statuses)
	}
}

// Hybrid device paths are transient: /dev/nbdN gets reused, so a recorded path
// can later belong to a different object. refreshCowPaths must therefore drop
// them and let the live request resolve only what it needs, rather than
// re-attaching every recorded volume (which would exhaust the device pool).
func TestRefreshCowPathsClearsHybridDevicePaths(t *testing.T) {
	store, calls := newFakeHybridStore(t)
	l := &local{
		config: &Config{
			StorageBackend: StorageBackendCow,
			Cow:            CowInlineConfig{Hybrid: CowHybridUserConfig{Enable: true}},
		},
		hybridManager: store,
	}
	info := &StorageInfo{
		Backend: cow.BackendHybrid,
		Volumes: map[string]*BackendFileInfo{
			"root": {
				VolumeName: "sb-restart-rootfs-gen0",
				Kind:       cowKindSnapshot,
				FilePath:   "/dev/nbd7",
			},
		},
	}

	if err := l.refreshCowPaths(info); err != nil {
		t.Fatal(err)
	}
	if got := info.Volumes["root"].FilePath; got != "" {
		t.Fatalf("stale device path=%q, want it cleared", got)
	}
	if len(*calls) != 0 {
		t.Fatalf("refresh must not touch the device pool: %v", *calls)
	}
}

func errorsIs(err, target error) bool {
	return errors.Is(err, target)
}

func TestHybridCloneReturnsSizeAndSkipsFreshDeviceDiscovery(t *testing.T) {
	store, calls := newFakeHybridStore(t)
	ctx := context.Background()
	if _, err := store.ResolveDevPath(ctx, "source", cowKindVolume); err != nil {
		t.Fatal(err)
	}
	oldRun := store.run
	store.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		trimmed := hybridTestArgs(args)
		if trimmed[0] == "clone" {
			return []byte("cloned source -> destination\nsize 8388608\n"), nil
		}
		return oldRun(ctx, path, args...)
	}
	volume, err := store.clone(ctx, "source", "destination", cowKindSnapshot)
	if err != nil {
		t.Fatal(err)
	}
	if volume.SizeBytes != 8388608 {
		t.Fatalf("size=%d", volume.SizeBytes)
	}
	before := len(*calls)
	if err := store.DeactivateByKind(ctx, "destination", cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	if len(*calls) != before {
		t.Fatalf("fresh unattached object invoked CLI: %v", (*calls)[before:])
	}
	if _, err := store.ResolveDevPath(ctx, "destination", cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	for _, call := range (*calls)[before:] {
		if call == "devices" {
			t.Fatal("fresh attach enumerated devices")
		}
	}
	store.devMu.Lock()
	fresh := store.unattached["destination"]
	store.devMu.Unlock()
	if fresh {
		t.Fatal("attached object retained unattached state")
	}
}

// A failed merge must surface as a publish error so Master keeps the package in
// progress, and a retry has to run the sync again.
func TestHybridPublishFailureIsReportedAndRetried(t *testing.T) {
	s, calls := newFakeHybridStore(t)
	name := "tpl-snap-pending-memory"
	for _, dir := range []string{s.localDir, s.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	base := s.run
	fail := true
	s.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		for len(args) >= 2 && args[0] == "-c" {
			args = args[2:]
		}
		if len(args) >= 1 && args[0] == "sync" && fail {
			return nil, errors.New("injected publish failure")
		}
		return base(ctx, path, args...)
	}
	if err := s.publishVolume(context.Background(), name); err == nil {
		t.Fatal("expected publish failure")
	}
	fail = false
	if err := s.publishVolume(context.Background(), name); err != nil {
		t.Fatal(err)
	}
	if len(*calls) != 1 || !strings.HasPrefix((*calls)[0], "sync ") {
		t.Fatalf("publish must retry the merge: %v", *calls)
	}
}

// cubestorcli refuses to republish a volume that is already synced/full.
// That is the desired end state, so a background retry must not report failure.
func TestHybridPublishTreatsAlreadyFullAsSuccess(t *testing.T) {
	for _, msg := range []string{"is already synced", "is already full"} {
		t.Run(msg, func(t *testing.T) {
			s, calls := newFakeHybridStore(t)
			name := "tpl-snap-done-memory"
			hybridTestImages(t, name, 8192, s.localDir, s.sharedDir)
			s.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
				*calls = append(*calls, strings.Join(args, " "))
				trimmed := hybridTestArgs(args)
				if len(trimmed) >= 1 && trimmed[0] == "sync" {
					return []byte("cubestorcli: /x/" + name + " " + msg), errors.New("exit status 1")
				}
				return []byte("ok\n"), nil
			}
			if err := s.publishVolume(context.Background(), name); err != nil {
				t.Fatalf("already-published baseline must not fail: %v", err)
			}
			if err := s.syncToShared(context.Background(), name); err != nil {
				t.Fatalf("syncToShared must treat %q as success: %v", msg, err)
			}
		})
	}
}

func TestHybridCloneFollowFlags(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name         string
		source       string
		wantContains string
		wantNoFollow bool
		invoke       func(s *HybridStore) error
	}{
		{
			name:         "snapshot rootfs omits follow because live sandbox keeps writing",
			source:       "sb-live-rootfs-gen0",
			wantContains: "clone sb-live-rootfs-gen0 tpl-snap-live-rootfs",
			wantNoFollow: true,
			invoke: func(s *HybridStore) error {
				_, err := s.CommitSnapshotRootfs(ctx, "sb-live-rootfs-gen0", "snap-live", false)
				return err
			},
		},
		{
			name:         "pause rootfs passes follow true",
			source:       "sb-paused-rootfs-gen0",
			wantContains: "clone --follow true sb-paused-rootfs-gen0 tpl-snap-paused-rootfs",
			invoke: func(s *HybridStore) error {
				_, err := s.CommitSnapshotRootfs(ctx, "sb-paused-rootfs-gen0", "snap-paused", true)
				return err
			},
		},
		{
			name:         "snapshot and pause memory pass follow true",
			source:       "tpl-base-memory",
			wantContains: "clone --follow true tpl-base-memory tpl-snap-mem-memory",
			invoke: func(s *HybridStore) error {
				_, err := s.CommitTemplateMemory(ctx, "tpl-base-memory", "snap-mem", 8192)
				return err
			},
		},
		{
			name:         "restore and create rootfs pass follow true",
			source:       "tpl-snap-src-rootfs",
			wantContains: "clone --follow true tpl-snap-src-rootfs sb-sb1-rootfs-gen0",
			invoke: func(s *HybridStore) error {
				_, err := s.CreateSandboxRootfsFromTemplate(ctx, "sb1", "snap-src", 0, 8192)
				return err
			},
		},
		{
			name:         "clone sandbox memory passes follow true",
			source:       "tpl-snap-src-memory",
			wantContains: "clone --follow true tpl-snap-src-memory sb-sb2-memory",
			invoke: func(s *HybridStore) error {
				_, err := s.CloneSandboxMemory(ctx, "sb2", "tpl-snap-src-memory")
				return err
			},
		},
		{
			name:         "template build rootfs passes follow true by default",
			source:       "tpl-tpl1-build-rootfs",
			wantContains: "clone --follow true tpl-tpl1-build-rootfs tpl-tpl1-rootfs",
			invoke: func(s *HybridStore) error {
				hybridTestImages(t, "tpl-tpl1-rootfs", 8192, s.sharedDir)
				_, err := s.CommitTemplateRootfs(ctx, "tpl-tpl1-build-rootfs", "tpl1")
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, calls := newFakeHybridStore(t)
			hybridTestImages(t, tc.source, 8192, store.localDir, store.sharedDir)
			if err := tc.invoke(store); err != nil {
				t.Fatal(err)
			}
			joined := strings.Join(*calls, "\n")
			if !strings.Contains(joined, tc.wantContains) {
				t.Fatalf("missing expected clone command %q in:\n%s", tc.wantContains, joined)
			}
			if tc.wantNoFollow && strings.Contains(joined, "--follow") {
				t.Fatalf("unexpected --follow flag in:\n%s", joined)
			}
		})
	}
}

func TestHybridGetSizeBytesRejectsMalformedStatOutput(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name string
		out  string
	}{
		{name: "missing virtual_size", out: "file /tmp/x\nflags full\n"},
		{name: "zero virtual_size", out: "virtual_size 0\n"},
		{name: "non-numeric virtual_size", out: "virtual_size NaN\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, _ := newFakeHybridStore(t)
			store.run = func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return []byte(tc.out), nil
			}
			if _, err := store.GetSizeBytes(ctx, "tpl-bad-stat"); err == nil {
				t.Fatalf("GetSizeBytes(%q) succeeded, want error", tc.out)
			}
		})
	}
}

func TestHybridNVMeLifecycleUsesGenericCommandsAndConfig(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	localDir := filepath.Join(root, "local")
	sharedDir := filepath.Join(root, "shared")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sharedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	confPath := filepath.Join(root, "cubestor.conf")
	confBody := fmt.Sprintf("[frontend]\ntype = nvme\nlisten = 127.0.0.1:4420\nio-queues = 4\n\n[backend]\ntype = overlay\nlocal-dir = %s\nshared-dir = %s\n", localDir, sharedDir)
	if err := os.WriteFile(confPath, []byte(confBody), 0o644); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	store, err := newHybridStore(&Config{
		DataPath: root,
		Cow: CowInlineConfig{
			Hybrid: CowHybridUserConfig{
				Enable:          true,
				ConfigPath:      confPath,
				CubestorCLIPath: executable,
				// Legacy socket_path must be overridden by cubestor.conf's NVMe listen endpoint.
				SocketPath: "/run/stale-nbd.sock",
			},
		},
	})
	if err != nil {
		t.Fatalf("newHybridStore: %v", err)
	}
	if store.socketPath != "127.0.0.1:4420" {
		t.Fatalf("endpoint = %q, want 127.0.0.1:4420", store.socketPath)
	}
	if store.localDir != localDir || store.sharedDir != sharedDir {
		t.Fatalf("dirs = (%q, %q), want (%q, %q)", store.localDir, store.sharedDir, localDir, sharedDir)
	}

	var calls []string
	attached := false
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		if device == "/dev/nvme1n1" && attached {
			return hybridDeviceIdentity{
				Socket:    "127.0.0.1:4420",
				Name:      "sb-nvme-vol",
				SizeBytes: 8 << 20,
			}, nil
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		calls = append(calls, strings.Join(args, " "))
		cmd := hybridTestArgs(args)
		switch cmd[0] {
		case "create":
			hybridTestImages(t, "sb-nvme-vol", 8<<20, localDir, sharedDir)
			return []byte("created\n"), nil
		case "attach":
			attached = true
			return []byte("name sb-nvme-vol\ndevice /dev/nvme1n1\nsize 8388608\nblocksize 512\npid -\nreadonly no\n"), nil
		case "devices":
			if attached {
				return []byte("nvme1n1 size 8388608 plugin cubestor name sb-nvme-vol\n"), nil
			}
			return nil, nil
		case "detach":
			attached = false
			return []byte("detached /dev/nvme1n1\n"), nil
		case "delete":
			_ = os.Remove(filepath.Join(localDir, "sb-nvme-vol"))
			_ = os.Remove(filepath.Join(sharedDir, "sb-nvme-vol"))
			return []byte("deleted\n"), nil
		}
		return []byte("ok\n"), nil
	}

	ctx := context.Background()
	vol, err := store.create(ctx, "sb-nvme-vol", 8<<20, cowKindVolume)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if vol.FilePath != "/dev/nvme1n1" {
		t.Fatalf("device = %q, want /dev/nvme1n1", vol.FilePath)
	}
	// Attached NVMe size comes straight from deviceSizeBytes with no extra CLI call.
	callsBeforeSize := len(calls)
	size, err := store.GetSizeBytes(ctx, "sb-nvme-vol")
	if err != nil || size != 8<<20 {
		t.Fatalf("GetSizeBytes = (%d, %v), want (%d, nil)", size, err, 8<<20)
	}
	if len(calls) != callsBeforeSize {
		t.Fatalf("GetSizeBytes on attached NVMe ran unexpected CLI calls: %v", calls[callsBeforeSize:])
	}
	// Re-discover via `cubestorcli devices` reporting `nvme1n1`.
	store.forgetDevice("sb-nvme-vol")
	dev, err := store.ResolveDevPath(ctx, "sb-nvme-vol", cowKindVolume)
	if err != nil || dev != "/dev/nvme1n1" {
		t.Fatalf("ResolveDevPath(nvme) = (%q, %v), want (/dev/nvme1n1, nil)", dev, err)
	}
	if err := store.DeleteByKind(ctx, "sb-nvme-vol", cowKindVolume); err != nil {
		t.Fatalf("DeleteByKind: %v", err)
	}

	joined := strings.Join(calls, "\n")
	for _, forbidden := range []string{" nbd ", " overlay ", "--dir "} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("config-driven calls must use generic top-level commands, found %q in:\n%s", forbidden, joined)
		}
	}
	for _, want := range []string{
		"-c " + confPath + " create --size 8388608 --name sb-nvme-vol",
		"-c " + confPath + " attach --name sb-nvme-vol",
		"-c " + confPath + " devices",
		"-c " + confPath + " detach --device /dev/nvme1n1",
		"-c " + confPath + " delete --name sb-nvme-vol",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing expected command %q in:\n%s", want, joined)
		}
	}
}

func TestHybridInfoNotFoundMapsToErrCowObjectMissing(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	store.run = func(_ context.Context, _ string, _ ...string) ([]byte, error) {
		return []byte("cubestorcli: info: tpl-missing not found\n"), errors.New("exit status 1")
	}
	_, err := store.GetSizeBytes(context.Background(), "tpl-missing")
	if !errors.Is(err, ErrCowObjectMissing) {
		t.Fatalf("err = %v, want ErrCowObjectMissing", err)
	}
}

func TestHybridCreateMapsSharedAlreadyExists(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	store.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if hybridTestArgs(args)[0] == "create" {
			return []byte("/shared/tpl-remote already exists\n"), errors.New("exit status 1")
		}
		return []byte("ok\n"), nil
	}
	_, err := store.create(context.Background(), "tpl-remote", 8192, cowKindVolume)
	if !errors.Is(err, ErrCowObjectAlreadyExists) {
		t.Fatalf("create error = %v, want ErrCowObjectAlreadyExists", err)
	}
}

func TestHybridPublisherPrunesExpiredAndForgottenStates(t *testing.T) {
	t.Parallel()
	store, _ := newFakeHybridStore(t)
	pub := &hybridPublisher{
		store: store,
		states: map[string]*hybridPublishState{
			"expired": {
				done:     make(chan struct{}),
				finished: time.Now().Add(-hybridPublishStateTTL - time.Second),
			},
			"recent": {
				done:     make(chan struct{}),
				finished: time.Now(),
			},
			"active": {
				done: make(chan struct{}),
			},
		},
	}
	close(pub.states["expired"].done)
	close(pub.states["recent"].done)

	// Starting a new publish evicts expired finished entries while keeping
	// recent and active entries.
	pub.start("fresh")
	pub.mu.Lock()
	st := pub.states["fresh"]
	_, hasExpired := pub.states["expired"]
	_, hasRecent := pub.states["recent"]
	_, hasActive := pub.states["active"]
	pub.mu.Unlock()
	if st == nil {
		t.Fatal("fresh publish state was not registered")
	}
	<-st.done
	if hasExpired {
		t.Fatal("expired finished publish state was not evicted")
	}
	if !hasRecent || !hasActive {
		t.Fatalf("unexpected state retention: recent=%v active=%v", hasRecent, hasActive)
	}

	// forget removes finished entries immediately, while leaving active ones.
	pub.forget("recent")
	pub.forget("active")
	pub.mu.Lock()
	_, hasRecent = pub.states["recent"]
	_, hasActive = pub.states["active"]
	pub.mu.Unlock()
	if hasRecent {
		t.Fatal("forget did not remove finished publish state")
	}
	if !hasActive {
		t.Fatal("forget removed an in-flight publish state")
	}
}

type fakePinCloser struct {
	closed atomic.Int32
	onClose func()
}

func (f *fakePinCloser) Close() error {
	if f.closed.Add(1) == 1 && f.onClose != nil {
		f.onClose()
	}
	return nil
}

func TestHybridMemoryPinTargetNames(t *testing.T) {
	wantPin := []string{
		"tpl-tpl-123-memory",
		"tpl-snap-456-memory",
		"tpl-alias-memory",
	}
	for _, name := range wantPin {
		if !hybridMemoryPinTarget(name) {
			t.Errorf("hybridMemoryPinTarget(%q) = false, want true", name)
		}
	}
	wantSkip := []string{
		"tpl-tpl-123-rootfs",
		"tpl-tpl-123-build-rootfs",
		"tpl-snap-456-rootfs",
		"sb-abc-rootfs-gen0",
		"sb-abc-memory",
	}
	for _, name := range wantSkip {
		if hybridMemoryPinTarget(name) {
			t.Errorf("hybridMemoryPinTarget(%q) = true, want false", name)
		}
	}
}

func TestHybridMemoryPinTemplateAndSnapshotLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name     string
		volName  string
		resolve  func(*HybridStore, context.Context, string) (string, error)
	}{
		{
			name:    "template memory via ResolveDevPath",
			volName: "tpl-tpl-1-memory",
			resolve: func(s *HybridStore, ctx context.Context, name string) (string, error) {
				return s.ResolveDevPath(ctx, name, cowKindSnapshot)
			},
		},
		{
			name:    "snapshot memory via ResolveSnapshotMemory",
			volName: "tpl-snap-1-memory",
			resolve: func(s *HybridStore, ctx context.Context, name string) (string, error) {
				return s.ResolveSnapshotMemory(ctx, name, cowKindSnapshot)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, _ := newFakeHybridStore(t)
			hybridTestImages(t, tc.volName, 8192, store.localDir, store.sharedDir)

			var mu sync.Mutex
			var events []string
			var openCount int
			var openPins int

			origRun := store.run
			store.run = func(ctx context.Context, bin string, args ...string) ([]byte, error) {
				sub := hybridTestArgs(args)
				if len(sub) > 0 && sub[0] == "detach" {
					mu.Lock()
					events = append(events, fmt.Sprintf("detach:openPins=%d", openPins))
					mu.Unlock()
				}
				return origRun(ctx, bin, args...)
			}
			store.openPin = func(path string) (io.Closer, error) {
				mu.Lock()
				openCount++
				openPins++
				events = append(events, "open:"+path)
				mu.Unlock()
				return &fakePinCloser{
					onClose: func() {
						mu.Lock()
						openPins--
						events = append(events, "close:"+path)
						mu.Unlock()
					},
				}, nil
			}

			dev, err := tc.resolve(store, context.Background(), tc.volName)
			if err != nil {
				t.Fatalf("first resolve failed: %v", err)
			}
			// Second fast-path resolve must reuse the existing pin without opening another FD.
			dev2, err := tc.resolve(store, context.Background(), tc.volName)
			if err != nil || dev2 != dev {
				t.Fatalf("second resolve got (%q, %v), want (%q, nil)", dev2, err, dev)
			}
			mu.Lock()
			if openCount != 1 || openPins != 1 {
				t.Fatalf("after 2 resolves: openCount=%d openPins=%d, want 1/1", openCount, openPins)
			}
			mu.Unlock()

			// Deactivate must close the pin FD BEFORE invoking cubestorcli detach.
			if err := store.DeactivateByKind(context.Background(), tc.volName, cowKindSnapshot); err != nil {
				t.Fatalf("DeactivateByKind failed: %v", err)
			}
			mu.Lock()
			gotEvents := append([]string(nil), events...)
			gotOpenPins := openPins
			mu.Unlock()
			if gotOpenPins != 0 {
				t.Fatalf("leaked pins after deactivate: openPins=%d", gotOpenPins)
			}
			want := []string{"open:" + dev, "close:" + dev, "detach:openPins=0"}
			if strings.Join(gotEvents, ",") != strings.Join(want, ",") {
				t.Fatalf("pin/detach order = %v, want %v", gotEvents, want)
			}
		})
	}
}

func TestHybridMemoryPinSkipsNonMemoryVolumesAndRepinsAfterFailedDetach(t *testing.T) {
	store, _ := newFakeHybridStore(t)
	rootfs := "sb-1-rootfs-gen0"
	mem := "tpl-snap-2-memory"
	hybridTestImages(t, rootfs, 8192, store.localDir, store.sharedDir)
	hybridTestImages(t, mem, 8192, store.localDir, store.sharedDir)

	var mu sync.Mutex
	var opened []string
	var openPins int
	failDetach := true

	origRun := store.run
	store.run = func(ctx context.Context, bin string, args ...string) ([]byte, error) {
		sub := hybridTestArgs(args)
		if len(sub) > 0 && sub[0] == "detach" && failDetach {
			return nil, errors.New("device busy")
		}
		return origRun(ctx, bin, args...)
	}
	store.openPin = func(path string) (io.Closer, error) {
		mu.Lock()
		opened = append(opened, path)
		openPins++
		mu.Unlock()
		return &fakePinCloser{
			onClose: func() {
				mu.Lock()
				openPins--
				mu.Unlock()
			},
		}, nil
	}

	if _, err := store.ResolveDevPath(context.Background(), rootfs, cowKindSnapshot); err != nil {
		t.Fatalf("resolve rootfs: %v", err)
	}
	mu.Lock()
	if len(opened) != 0 {
		t.Fatalf("rootfs must not be pinned, opened=%v", opened)
	}
	mu.Unlock()

	if _, err := store.ResolveSnapshotMemory(context.Background(), mem, cowKindSnapshot); err != nil {
		t.Fatalf("resolve memory: %v", err)
	}
	// Failed detach unpins first; the next resolve must lazily re-pin it.
	if err := store.DeactivateByKind(context.Background(), mem, cowKindSnapshot); err == nil {
		t.Fatal("expected detach failure")
	}
	mu.Lock()
	if openPins != 0 {
		t.Fatalf("pin must be closed before failed detach, openPins=%d", openPins)
	}
	mu.Unlock()

	if _, err := store.ResolveSnapshotMemory(context.Background(), mem, cowKindSnapshot); err != nil {
		t.Fatalf("re-resolve memory: %v", err)
	}
	mu.Lock()
	if openPins != 1 || len(opened) != 2 {
		t.Fatalf("expected re-pin after failed detach: openPins=%d opened=%v", openPins, opened)
	}
	mu.Unlock()

	// Close must unpin before detaching and release all FDs.
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		return hybridDeviceIdentity{
			Name:   mem,
			Socket: store.socketPath,
		}, nil
	}
	failDetach = false
	_ = store.Close(context.Background())
	mu.Lock()
	if openPins != 0 {
		t.Fatalf("leaked pins after Close: openPins=%d", openPins)
	}
	mu.Unlock()
}

func TestHybridMemoryPinConcurrentResolvesDeduplicate(t *testing.T) {
	store, _ := newFakeHybridStore(t)
	mem := "tpl-snap-concurrent-memory"
	hybridTestImages(t, mem, 8192, store.localDir, store.sharedDir)

	var activePins atomic.Int32
	store.openPin = func(path string) (io.Closer, error) {
		activePins.Add(1)
		return &fakePinCloser{
			onClose: func() {
				activePins.Add(-1)
			},
		}, nil
	}

	// Pre-populate ownership without a pin so concurrent fast-path readers race to pin.
	dev, err := store.ResolveSnapshotMemory(context.Background(), mem, cowKindSnapshot)
	if err != nil {
		t.Fatalf("initial resolve: %v", err)
	}
	store.unpinDevice(mem)
	if activePins.Load() != 0 {
		t.Fatalf("activePins after unpin = %d, want 0", activePins.Load())
	}

	const workers = 16
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			got, err := store.ResolveSnapshotMemory(context.Background(), mem, cowKindSnapshot)
			if err != nil || got != dev {
				t.Errorf("concurrent resolve got (%q, %v), want (%q, nil)", got, err, dev)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := activePins.Load(); got != 1 {
		t.Fatalf("activePins after %d concurrent resolves = %d, want 1", workers, got)
	}

	store.forgetDevice(mem)
	if got := activePins.Load(); got != 0 {
		t.Fatalf("activePins after forgetDevice = %d, want 0", got)
	}
}

func TestHybridFlushDeviceLightFlushesWithoutDetachingOrUnpinning(t *testing.T) {
	store, calls := newFakeHybridStore(t)
	mem := "tpl-snap-flush-light-memory"
	hybridTestImages(t, mem, 8192, store.localDir, store.sharedDir)
	store.readDevice = func(device string) (hybridDeviceIdentity, error) {
		return hybridDeviceIdentity{
			Name:      mem,
			Socket:    store.socketPath,
			SizeBytes: 8192,
		}, nil
	}

	var activePins atomic.Int32
	store.openPin = func(path string) (io.Closer, error) {
		activePins.Add(1)
		return &fakePinCloser{
			onClose: func() {
				activePins.Add(-1)
			},
		}, nil
	}

	dev, err := store.ResolveDevPath(context.Background(), mem, cowKindSnapshot)
	if err != nil {
		t.Fatalf("ResolveDevPath: %v", err)
	}
	if activePins.Load() != 1 {
		t.Fatalf("activePins after attach = %d, want 1", activePins.Load())
	}

	*calls = nil
	if err := store.FlushDeviceLight(context.Background(), mem, cowKindSnapshot); err != nil {
		t.Fatalf("FlushDeviceLight: %v", err)
	}
	if len(*calls) != 1 || (*calls)[0] != "flush --light --device "+dev {
		t.Fatalf("calls = %v, want [flush --light --device %s]", *calls, dev)
	}
	if !store.ownsDevice(mem) {
		t.Fatalf("FlushDeviceLight must keep %s attached", mem)
	}
	if activePins.Load() != 1 {
		t.Fatalf("activePins after FlushDeviceLight = %d, want 1", activePins.Load())
	}

	// Unattached object is a no-op without calling cubestorcli flush.
	unattached := "tpl-snap-unattached-memory"
	store.devMu.Lock()
	if store.unattached == nil {
		store.unattached = make(map[string]bool)
	}
	store.unattached[unattached] = true
	store.devMu.Unlock()
	*calls = nil
	if err := store.FlushDeviceLight(context.Background(), unattached, cowKindSnapshot); err != nil {
		t.Fatalf("FlushDeviceLight(unattached): %v", err)
	}
	if len(*calls) != 0 {
		t.Fatalf("unexpected calls for unattached object: %v", *calls)
	}
}

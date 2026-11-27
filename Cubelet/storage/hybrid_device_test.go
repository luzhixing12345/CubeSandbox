// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHybridCachedDeviceValidatesWorkerLifetime(t *testing.T) {
	s, calls := newFakeHybridStore(t)
	id := hybridDeviceIdentity{PID: "20", Start: "100", Socket: s.socketPath, Name: "base"}
	s.readDevice = func(string) (hybridDeviceIdentity, error) { return id, nil }
	s.rememberDevice("base", "/dev/nbd7")
	if d, e := s.findDevice(context.Background(), "base"); e != nil || d != "/dev/nbd7" {
		t.Fatalf("%s %v", d, e)
	}
	if len(*calls) != 0 {
		t.Fatalf("cached binding enumerated devices: %v", *calls)
	}
	// Reuse the same PID and device for another process lifetime. Must discover
	// again even if it happens to use the same export name.
	id.Start = "200"
	if d, e := s.findDevice(context.Background(), "base"); e != nil || d != "" {
		t.Fatalf("stale binding returned: %s %v", d, e)
	}
	if len(*calls) != 1 || (*calls)[0] != "devices" {
		t.Fatalf("missing rediscovery: %v", *calls)
	}
}

// Cubelet starts NBD workers with `-c <config>` instead of `--unix`, so the
// attachment's socket has to be recovered from the config file. Without this the
// device identity is incomplete and every resolve re-attaches the same export.
func TestHybridDeviceIdentityResolvesSocketFromConfig(t *testing.T) {
	stat := "42 (worker) " + strings.Repeat("0 ", 19) + "1234 0"
	config := `# generated
[common]
threads = 16

[frontend]
type = nbd
socket = /run/cubestor.sock

[backend]
type = overlay
shared-dir = /data/shared
`
	files := map[string]string{
		"/sys/block/nbd7/size": "4096",
		"/sys/block/nbd7/pid":  "42",
		"/proc/42/stat":        stat,
		"/proc/42/cmdline":     "/usr/local/bin/cubestorcli\x00-c\x00/etc/cubestor.conf\x00attach\x00--name\x00base\x00",
		"/etc/cubestor.conf":   config,
	}
	read := func(p string) ([]byte, error) {
		if v, ok := files[p]; ok {
			return []byte(v), nil
		}
		return nil, os.ErrNotExist
	}
	id, err := readHybridDeviceIdentity(read, "/dev/nbd7")
	if err != nil {
		t.Fatalf("identity: %v", err)
	}
	if id.Name != "base" || id.Socket != "/run/cubestor.sock" {
		t.Fatalf("id=%+v, want base at /run/cubestor.sock", id)
	}
}

func TestHybridDeviceIdentityParsingAndReassignment(t *testing.T) {
	stat := "42 (worker (with spaces)) " + strings.Repeat("0 ", 19) + "1234 0"
	files := map[string]string{
		"/sys/block/nbd7/size": "4096", "/sys/block/nbd7/pid": "42",
		"/proc/42/stat":    stat,
		"/proc/42/cmdline": "/usr/bin/cubestorcli\x00attach\x00--unix\x00/run/test.sock\x00--name\x00base\x00",
	}
	read := func(p string) ([]byte, error) {
		if v, ok := files[p]; ok {
			return []byte(v), nil
		}
		return nil, os.ErrNotExist
	}
	id, err := readHybridDeviceIdentity(read, "/dev/nbd7")
	if err != nil || id.Start != "1234" || id.Name != "base" {
		t.Fatalf("%+v %v", id, err)
	}
	n := 0
	changing := func(p string) ([]byte, error) {
		if p == "/sys/block/nbd7/pid" {
			n++
			if n == 2 {
				return []byte("43"), nil
			}
		}
		return read(p)
	}
	if _, err := readHybridDeviceIdentity(changing, "/dev/nbd7"); err == nil {
		t.Fatal("accepted reassigned device")
	}
	files["/sys/block/nbd7/size"] = "0"
	if _, err := readHybridDeviceIdentity(read, "/dev/nbd7"); err == nil {
		t.Fatal("accepted disconnected device")
	}
}

func TestHybridTemplateClonesOverlapAndFencePublisher(t *testing.T) {
	for _, suffix := range []string{"memory", "rootfs"} {
		t.Run(suffix, func(t *testing.T) {
			testHybridTemplateClonesOverlapAndFencePublisher(t, "tpl-tpl-concurrent-"+suffix)
		})
	}
}

func testHybridTemplateClonesOverlapAndFencePublisher(t *testing.T, src string) {
	s, _ := newFakeHybridStore(t)
	if err := os.WriteFile(filepath.Join(s.localDir, src), []byte("local"), 0600); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	s.run = func(ctx context.Context, _ string, args ...string) ([]byte, error) {
		args = hybridTestArgs(args)
		switch args[0] {
		case "devices":
			return nil, nil
		case "clone":
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []byte("cloned a -> b\nsize 8192\n"), nil
		}
		return nil, fmt.Errorf("unexpected %v", args)
	}
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func(i int) {
			_, e := s.clone(context.Background(), src, fmt.Sprintf("clone-%d", i), cowKindSnapshot)
			errs <- e
		}(i)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("same-template clones serialized")
		}
	}
	locked := make(chan struct{})
	go func() { unlock := s.nameLocks.lock(src); close(locked); unlock() }()
	select {
	case <-locked:
		t.Fatal("publisher acquired source while clones read it")
	case <-time.After(20 * time.Millisecond):
	}
	once.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		if e := <-errs; e != nil {
			t.Fatal(e)
		}
	}
	select {
	case <-locked:
	case <-time.After(time.Second):
		t.Fatal("writer never resumed")
	}
}

func TestHybridResolveAttachedSourceDuringClone(t *testing.T) {
	s, _ := newFakeHybridStore(t)
	src := "tpl-tpl-concurrent-memory"
	if _, err := s.ResolveDevPath(context.Background(), src, cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	base := s.run
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	s.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		if stripped := hybridTestArgs(args); len(stripped) > 0 && stripped[0] == "clone" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []byte("cloned a -> b\nsize 8192\n"), nil
		}
		return base(ctx, path, args...)
	}
	cloned := make(chan error, 1)
	go func() {
		_, err := s.clone(context.Background(), src, "clone-destination", cowKindSnapshot)
		cloned <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("clone did not start")
	}
	resolved := make(chan error, 1)
	go func() {
		_, err := s.ResolveDevPath(context.Background(), src, cowKindSnapshot)
		resolved <- err
	}()
	select {
	case err := <-resolved:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("resolving an attached source waited for clone")
	}
	once.Do(func() { close(release) })
	if err := <-cloned; err != nil {
		t.Fatal(err)
	}
}

func TestHybridDiscoverySharesOverlappingCalls(t *testing.T) {
	s, _ := newFakeHybridStore(t)
	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	s.run = func(context.Context, string, ...string) ([]byte, error) {
		calls.Add(1)
		close(entered)
		<-release
		return nil, errors.New("discovery failed")
	}
	done := make(chan error, 2)
	go func() { _, e := s.findDevice(context.Background(), "a"); done <- e }()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, e := s.findDevice(ctx, "b"); done <- e }()
	// A canceled waiter must be able to leave without canceling the discovery
	// used by the first request.
	cancel()
	if e := <-done; !errors.Is(e, context.Canceled) {
		t.Fatalf("waiter: %v", e)
	}
	close(release)
	if e := <-done; e == nil {
		t.Fatal("lost discovery error")
	}
	if calls.Load() != 1 {
		t.Fatalf("discovery calls=%d", calls.Load())
	}
}

// A slow upload must not serialize restoration, while deletion remains fenced.
func TestHybridRestoreDuringPublication(t *testing.T) {
	s, calls := newFakeHybridStore(t)
	name := "tpl-snap-online-memory"
	for _, dir := range []string{s.localDir, s.sharedDir} {
		if err := os.WriteFile(filepath.Join(dir, name), hybridTestImageData(8192), 0600); err != nil {
			t.Fatal(err)
		}
	}
	base := s.run
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	s.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		for len(args) >= 2 && args[0] == "-c" {
			args = args[2:]
		}
		if len(args) >= 1 && args[0] == "sync" {
			close(started)
			<-release
			return nil, nil
		}
		return base(ctx, path, args...)
	}
	published := make(chan error, 1)
	go func() { published <- s.publishVolume(context.Background(), name) }()
	<-started
	restored := make(chan error, 1)
	go func() {
		_, err := s.ResolveSnapshotMemory(context.Background(), name, cowKindSnapshot)
		restored <- err
	}()
	select {
	case err := <-restored:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("restore waited for upload")
	}
	once.Do(func() { close(release) })
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	for _, call := range *calls {
		if strings.HasPrefix(call, "detach") || strings.HasPrefix(call, "clone") {
			t.Fatalf("restore changed shared snapshot: %s", call)
		}
	}
}

// Reusing an already-attached snapshot memory export must stay off the shared
// JuiceFS path (`overlay prepare` and `os.Stat` on sharedDir) and must not
// serialize behind restoreLocks.
func TestHybridRestoreAttachedMemorySkipsPrepareAndLock(t *testing.T) {
	s, calls := newFakeHybridStore(t)
	name := "tpl-snap-attached-memory"
	hybridTestImages(t, name, 8192, s.localDir, s.sharedDir)
	s.readDevice = func(device string) (hybridDeviceIdentity, error) {
		if device == "/dev/nbd2" {
			return hybridDeviceIdentity{PID: "123", Start: "456", Socket: s.socketPath, Name: name}, nil
		}
		return hybridDeviceIdentity{}, os.ErrNotExist
	}
	s.rememberDevice(name, "/dev/nbd2")

	// Remove the shared file after ownership is established to prove neither
	// ResolveSnapshotMemory nor ResolveDevPath stats sharedDir on the fast path
	// (which would block in JuiceFS FUSE_GETATTR during background overlay sync).
	if err := os.Remove(filepath.Join(s.sharedDir, name)); err != nil {
		t.Fatal(err)
	}

	// Hold restoreLocks to prove the owned-attachment fast path does not block
	// on it (and never runs overlay prepare against the shared JuiceFS file).
	releaseRestoreLock := s.restoreLocks.lock(name)
	defer releaseRestoreLock()

	done := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		dev, err := s.ResolveSnapshotMemory(context.Background(), name, cowKindSnapshot)
		if err != nil {
			errCh <- err
			return
		}
		done <- dev
	}()

	select {
	case err := <-errCh:
		t.Fatalf("ResolveSnapshotMemory error: %v", err)
	case dev := <-done:
		if dev != "/dev/nbd2" {
			t.Fatalf("device = %q, want /dev/nbd2", dev)
		}
	case <-time.After(time.Second):
		t.Fatal("ResolveSnapshotMemory blocked on restoreLocks for already-attached memory")
	}

	if dev, err := s.ResolveDevPath(context.Background(), name, cowKindSnapshot); err != nil || dev != "/dev/nbd2" {
		t.Fatalf("ResolveDevPath on owned device = (%q, %v), want (/dev/nbd2, nil)", dev, err)
	}

	if len(*calls) != 0 {
		t.Fatalf("expected zero cubestorcli calls when reusing attached memory, got: %v", *calls)
	}
}

// A package published on another node has no local overlay here. `cubestorcli
// attach` materializes the local overlay itself before connecting, so restore
// attaches directly without a redundant `prepare` or `seal`.
func TestHybridRestoreAttachesWithoutRedundantPrepare(t *testing.T) {
	s, calls := newFakeHybridStore(t)
	name := "tpl-snap-peer-memory"
	base := s.run
	attached := false
	s.run = func(ctx context.Context, path string, args ...string) ([]byte, error) {
		for len(args) >= 2 && args[0] == "-c" {
			args = args[2:]
		}
		if len(args) >= 1 && args[0] == "attach" {
			attached = true
		}
		if len(args) >= 1 && args[0] == "devices" && !attached {
			return nil, nil
		}
		return base(ctx, path, args...)
	}
	if _, err := s.ResolveSnapshotMemory(context.Background(), name, cowKindSnapshot); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(*calls, "\n")
	if strings.Contains(joined, "seal") {
		t.Fatalf("seal must not be part of the flow: %s", joined)
	}
	if strings.Contains(joined, "prepare") {
		t.Fatalf("restore must not spawn redundant prepare before attach: %s", joined)
	}
	if strings.Count(joined, "attach --name "+name) != 1 {
		t.Fatalf("restore must attach exactly once: %s", joined)
	}
}

func TestHybridNVMeDeviceIdentityAndSize(t *testing.T) {
	files := map[string]string{
		"/sys/block/nvme2n1/size":        "16384\n",
		"/sys/class/nvme/nvme2/subsysnqn": "nqn.2026-11.io.cubestor:tpl-demo-rootfs\n",
		"/sys/class/nvme/nvme2/address":  "traddr=127.0.0.1,trsvcid=4420,src_addr=127.0.0.1\n",
	}
	read := func(p string) ([]byte, error) {
		if v, ok := files[p]; ok {
			return []byte(v), nil
		}
		return nil, os.ErrNotExist
	}
	id, err := readHybridDeviceIdentity(read, "/dev/nvme2n1")
	if err != nil {
		t.Fatalf("nvme identity: %v", err)
	}
	if id.Name != "tpl-demo-rootfs" || id.Socket != "127.0.0.1:4420" || id.SizeBytes != 16384*512 {
		t.Fatalf("id=%+v, want name=tpl-demo-rootfs socket=127.0.0.1:4420 size=%d", id, 16384*512)
	}
	// Reject unmanaged NVMe subsystems (e.g. local host NVMe disks).
	files["/sys/class/nvme/nvme2/subsysnqn"] = "nqn.2014-08.org.nvmexpress:uuid:other\n"
	if _, err := readHybridDeviceIdentity(read, "/dev/nvme2n1"); err == nil {
		t.Fatal("accepted non-cubestor NVMe subsystem")
	}
	// Reject partitions like /dev/nvme2n1p1.
	if _, err := readHybridDeviceIdentity(read, "/dev/nvme2n1p1"); err == nil {
		t.Fatal("accepted NVMe partition path")
	}
}

func TestParseCubestorConfigFrontendsAndDirs(t *testing.T) {
	cases := []struct {
		name         string
		conf         string
		wantEndpoint string
		wantLocal    string
		wantShared   string
	}{
		{
			name: "nbd unix",
			conf: "[frontend]\ntype = nbd\nsocket = /run/cubestor.sock\n[backend]\nlocal-dir = /l\nshared-dir = /s\n",
			wantEndpoint: "/run/cubestor.sock", wantLocal: "/l", wantShared: "/s",
		},
		{
			name: "nbd default tcp",
			conf: "[frontend]\ntype = nbd\n",
			wantEndpoint: "127.0.0.1:10809",
		},
		{
			name: "nvme explicit listen",
			conf: "[frontend]\ntype = nvme\nlisten = 127.0.0.1:4420\nio-queues = 4\n[backend]\nlocal-dir = /lv\nshared-dir = /sv\n",
			wantEndpoint: "127.0.0.1:4420", wantLocal: "/lv", wantShared: "/sv",
		},
		{
			name: "nvme default listen",
			conf: "[frontend]\ntype = nvme\n",
			wantEndpoint: "127.0.0.1:4420",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := func(string) ([]byte, error) { return []byte(tc.conf), nil }
			cfg, err := parseCubestorConfig(read, "/etc/cubestor.conf")
			if err != nil {
				t.Fatalf("parseCubestorConfig: %v", err)
			}
			if got := cfg.frontendEndpoint(); got != tc.wantEndpoint {
				t.Fatalf("endpoint = %q, want %q", got, tc.wantEndpoint)
			}
			if cfg.LocalDir != tc.wantLocal || cfg.SharedDir != tc.wantShared {
				t.Fatalf("dirs = (%q, %q), want (%q, %q)", cfg.LocalDir, cfg.SharedDir, tc.wantLocal, tc.wantShared)
			}
		})
	}
}

func TestParseCubestorInfoLayeredOutput(t *testing.T) {
	// local has no full flag, shared is present and full -> full must be true.
	layeredFull := `layer local
state present
file /local/vol
virtual_size 16777216
flags follow
layer shared
state present
file /shared/vol
virtual_size 16777216
flags full
`
	info, err := parseCubestorInfo([]byte(layeredFull))
	if err != nil {
		t.Fatalf("parseCubestorInfo(layeredFull): %v", err)
	}
	if info.virtualSize != 16777216 || !info.full {
		t.Fatalf("got %+v, want size=16777216 full=true", info)
	}

	// local has full flag (hypothetical) but shared is absent -> full must be false.
	layeredSharedAbsent := `layer local
state present
file /local/vol
virtual_size 16777216
flags full
layer shared
state absent
`
	info, err = parseCubestorInfo([]byte(layeredSharedAbsent))
	if err != nil {
		t.Fatalf("parseCubestorInfo(layeredSharedAbsent): %v", err)
	}
	if info.virtualSize != 16777216 || info.full {
		t.Fatalf("got %+v, want size=16777216 full=false", info)
	}
}

func TestHybridNBDGenericNetlinkBindingRecord(t *testing.T) {
	stat := "99 (cubestord) " + strings.Repeat("0 ", 19) + "5678 0"
	files := map[string]string{
		"/sys/block/nbd3/size":  "8192\n",
		"/run/cubestor/nbd/nbd3": "2|127.0.0.1:10809|tpl-demo-rootfs|cubestor|/data/local|99\n",
		"/proc/99/stat":         stat,
	}
	read := func(p string) ([]byte, error) {
		if v, ok := files[p]; ok {
			return []byte(v), nil
		}
		return nil, os.ErrNotExist
	}
	id, err := readHybridDeviceIdentity(read, "/dev/nbd3")
	if err != nil {
		t.Fatalf("nbd generic-netlink identity: %v", err)
	}
	if id.Name != "tpl-demo-rootfs" || id.Socket != "127.0.0.1:10809" || id.PID != "99" || id.Start != "5678" || id.SizeBytes != 8192*512 {
		t.Fatalf("id=%+v, want name=tpl-demo-rootfs socket=127.0.0.1:10809 pid=99 start=5678", id)
	}
	// Version 1 with escaped delimiter in path.
	files["/run/cubestor/nbd/nbd3"] = "1|/run/a\\|b.sock|vol1|cubestor|/data/local\n"
	id, err = readHybridDeviceIdentity(read, "/dev/nbd3")
	if err != nil {
		t.Fatalf("v1 binding identity: %v", err)
	}
	if id.Name != "vol1" || id.Socket != "/run/a|b.sock" {
		t.Fatalf("id=%+v, want vol1 at /run/a|b.sock", id)
	}
}

// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tencentcloud/CubeSandbox/Cubelet/storage/cow"
)

func setupHybridMetadataTest(t *testing.T) {
	t.Helper()
	old := localStorage
	localStorage = &local{config: &Config{DataPath: t.TempDir()}}
	oldRoots := snapshotCatalogRootsSnapshot(cow.BackendHybrid)
	SetSnapshotCatalogRootsFor(cow.BackendHybrid, catalogKindRoots(cow.BackendHybrid)...)
	t.Cleanup(func() { localStorage = old; SetSnapshotCatalogRootsFor(cow.BackendHybrid, oldRoots...) })
}

func TestHybridMetadataPublicationAndFallback(t *testing.T) {
	setupHybridMetadataTest(t)
	ctx := context.Background()
	id := "snap-metadata-test"
	home := SnapshotHome(cow.BackendHybrid, SnapshotKindNormal, id)
	require.True(t, pathWithin(HybridLocalStorageRoot(), home))
	require.NoError(t, EnsureSnapshotPackage(cow.BackendHybrid, home))
	meta := filepath.Join(home, SnapshotMetadataDir)
	require.NoError(t, os.WriteFile(filepath.Join(meta, "metadata.json"), []byte("state"), 0644))
	require.NoError(t, EnsureShimSpecDirLink(home, "2C2000M"))
	entry := &SnapshotCatalogEntry{SnapshotID: id, SnapshotPath: home, RootfsVol: "rootfs", Kind: CatalogKindRuntimeSnapshot}
	require.NoError(t, WriteSnapshotCatalogFor(cow.BackendHybrid, entry))
	require.Equal(t, 1, entry.HybridMetadataVersion)
	ready, err := hybridMetadataPublished(ctx, id)
	require.NoError(t, err)
	require.False(t, ready)
	// Cancellation cannot make a partial shared package discoverable.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, publishHybridMetadata(canceled, id), context.Canceled)
	require.NoFileExists(t, filepath.Join(hybridRemoteHome(entry), SnapshotMetadataDir, snapshotCatalogFileName))
	require.NoError(t, publishHybridMetadata(ctx, id))
	require.NoError(t, publishHybridMetadata(ctx, id)) // retry is idempotent
	ready, err = hybridMetadataPublished(ctx, id)
	require.NoError(t, err)
	require.True(t, ready)
	found, err := GetLocalSnapshotFor(ctx, cow.BackendHybrid, id)
	require.NoError(t, err)
	require.Equal(t, home, found.SnapshotPath)
	// Shared catalog is usable by older nodes which do not rebase paths.
	body, err := os.ReadFile(filepath.Join(hybridRemoteHome(entry), SnapshotMetadataDir, snapshotCatalogFileName))
	require.NoError(t, err)
	var remote SnapshotCatalogEntry
	require.NoError(t, json.Unmarshal(body, &remote))
	require.Equal(t, hybridRemoteHome(entry), remote.SnapshotPath)
	// Evict only the local metadata cache: a cached catalog must not mask fallback.
	require.NoError(t, os.RemoveAll(home))
	found, err = GetLocalSnapshotFor(ctx, cow.BackendHybrid, id)
	require.NoError(t, err)
	require.Equal(t, remote.SnapshotPath, found.SnapshotPath)
	got, err := os.ReadFile(filepath.Join(found.SnapshotPath, "2C2000M", "metadata.json"))
	require.NoError(t, err)
	require.Equal(t, "state", string(got))
	// A restart cannot report remote ready if the metadata marker is missing.
	require.NoError(t, os.Remove(filepath.Join(remote.SnapshotPath, hybridMetadataMarker)))
	DeleteSnapshotCatalogFor(cow.BackendHybrid, id)
	_, err = GetLocalSnapshotFor(ctx, cow.BackendHybrid, id)
	require.ErrorIs(t, err, ErrSnapshotCatalogNotFound)
	require.NoError(t, RemoveHybridSnapshotMetadata(id))
	require.NoDirExists(t, remote.SnapshotPath)
}

func TestHybridLegacyMetadataAndStaging(t *testing.T) {
	setupHybridMetadataTest(t)
	ctx := context.Background()
	id := "snap-legacy"
	home := filepath.Join(HybridStorageRoot(), SnapshotKindNormal, id)
	require.NoError(t, WriteSnapshotCatalogFor(cow.BackendHybrid, &SnapshotCatalogEntry{SnapshotID: id, SnapshotPath: home, RootfsVol: "rootfs"}))
	DeleteSnapshotCatalogFor(cow.BackendHybrid, id)
	entry, err := GetLocalSnapshotFor(ctx, cow.BackendHybrid, id)
	require.NoError(t, err)
	require.Equal(t, home, entry.SnapshotPath)
	ready, err := hybridMetadataPublished(ctx, id)
	require.NoError(t, err)
	require.True(t, ready)
	require.NoError(t, publishHybridMetadata(ctx, id))
	// Discovery ignores unfinished local/staging catalogs, including legacy ones.
	require.NoError(t, os.Rename(home, home+".tmp"))
	DeleteSnapshotCatalogFor(cow.BackendHybrid, id)
	entries, err := ListLocalSnapshotsFor(ctx, cow.BackendHybrid)
	require.NoError(t, err)
	require.Empty(t, entries)
	_, err = GetLocalSnapshotFor(ctx, cow.BackendHybrid, id)
	require.True(t, errors.Is(err, ErrSnapshotCatalogNotFound))
}

func TestDescribeLeftovers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "snap")
	require.Equal(t, "gone (removal raced with a recreate)", describeLeftovers(dir))

	require.NoError(t, os.MkdirAll(dir, 0755))
	require.Equal(t, "empty now (rmdir raced with a recreate)", describeLeftovers(dir))

	// A staging directory, a recreated file and a shim spec link are the three
	// shapes worth telling apart in a repeated ENOTEMPTY.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, SnapshotMetadataDir, "2C2000M"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, SnapshotMetadataDir, "2C2000M", "metadata.json"), []byte("{}"), 0644))
	require.NoError(t, os.Symlink("metadata", filepath.Join(dir, "2C2000M")))
	got := describeLeftovers(dir)
	require.Contains(t, got, "4 entries up to depth 3")
	require.Contains(t, got, "2C2000M[symlink->metadata]")
	require.Contains(t, got, SnapshotMetadataDir+"[dir]")
	// Naming the survivors must not hide the files beneath them.
	require.Contains(t, describeLeftovers(filepath.Join(dir, SnapshotMetadataDir)), "2C2000M[dir]")

	// Plain files are labelled so a late writer is distinguishable from a dir.
	single := filepath.Join(t.TempDir(), "single")
	require.NoError(t, os.MkdirAll(single, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(single, "metadata.json"), []byte("{}"), 0644))
	require.Equal(t, "1 entry up to depth 1: metadata.json[file]", describeLeftovers(single))

	// A non-directory at the path means the removal raced with a replacement.
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, []byte("x"), 0644))
	require.Contains(t, describeLeftovers(file), "not a directory: mode=")
}

func TestDescribeLeftoversBoundsOutput(t *testing.T) {
	dir := t.TempDir()
	deep := dir
	for depth := 0; depth < 4; depth++ {
		deep = filepath.Join(deep, "level")
	}
	require.NoError(t, os.MkdirAll(deep, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(deep, "leaf"), []byte("x"), 0644))
	require.Equal(t,
		"5 entries up to depth 5: level[dir] level/level[dir] level/level/level[dir] level/level/level/level[dir] level/level/level/level/leaf[file]",
		describeLeftovers(dir))
}

func TestDescribeLeftoversTruncatesLargeTrees(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < leftoverVisitLimit+10; i++ {
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%03d", i)), []byte("x"), 0644))
	}
	got := describeLeftovers(dir)
	require.Contains(t, got, fmt.Sprintf("more than %d entries", leftoverVisitLimit))
	require.LessOrEqual(t, strings.Count(got, "[file]"), leftoverListLimit)
}

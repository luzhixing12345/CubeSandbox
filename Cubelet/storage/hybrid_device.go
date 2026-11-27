// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	cubestorNvmeNQNPrefix     = "nqn.2026-11.io.cubestor:"
	cubestorNbdBindDir        = "/run/cubestor/nbd"
	cubestorDefaultNbdListen  = "127.0.0.1:10809"
	cubestorDefaultNvmeListen = "127.0.0.1:4420"
)

// The worker/controller identity, frontend endpoint and export name identify a
// binding. A nonzero device size alone cannot distinguish a reused NBD or NVMe
// slot pointing at a different object.
type hybridDeviceIdentity struct {
	PID       string
	Start     string
	Socket    string
	Name      string
	SizeBytes uint64
}

type cubestorConfig struct {
	FrontendType string
	Socket       string
	Listen       string
	LocalDir     string
	SharedDir    string
}

// frontendEndpoint returns the canonical frontend endpoint configured in
// cubestor.conf: the Unix socket path for local NBD, or host:port for NBD TCP
// and NVMe/TCP. Matches cubestor::config defaults when omitted.
func (c cubestorConfig) frontendEndpoint() string {
	switch strings.ToLower(strings.TrimSpace(c.FrontendType)) {
	case "nvme":
		if c.Listen != "" {
			return c.Listen
		}
		return cubestorDefaultNvmeListen
	case "", "nbd":
		if c.Socket != "" {
			return filepath.Clean(c.Socket)
		}
		if c.Listen != "" {
			return c.Listen
		}
		return cubestorDefaultNbdListen
	default:
		if c.Socket != "" {
			return filepath.Clean(c.Socket)
		}
		return c.Listen
	}
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseHybridDeviceBase(base string) (kind, ctrl string, ok bool) {
	if rest, found := strings.CutPrefix(base, "nbd"); found {
		if _, err := strconv.ParseUint(rest, 10, 32); err == nil {
			return "nbd", "", true
		}
		return "", "", false
	}
	if rest, found := strings.CutPrefix(base, "nvme"); found {
		c, ns, split := strings.Cut(rest, "n")
		if split && isAllDigits(c) && isAllDigits(ns) {
			return "nvme", "nvme" + c, true
		}
	}
	return "", "", false
}

func parseHybridDevicePath(device string) (kind, base, ctrl string, ok bool) {
	if filepath.Dir(device) != "/dev" {
		return "", "", "", false
	}
	base = filepath.Base(device)
	kind, ctrl, ok = parseHybridDeviceBase(base)
	return kind, base, ctrl, ok
}

func (s *HybridStore) deviceIdentity(device string) (hybridDeviceIdentity, error) {
	if s.readDevice != nil {
		return s.readDevice(device)
	}
	return readHybridDeviceIdentity(os.ReadFile, device)
}

func (s *HybridStore) deviceSizeBytes(device string) (uint64, error) {
	if s.readDevice != nil {
		id, err := s.readDevice(device)
		if err != nil {
			return 0, err
		}
		if id.SizeBytes == 0 {
			return 0, fmt.Errorf("hybrid device %s has zero size", device)
		}
		return id.SizeBytes, nil
	}
	return readHybridDeviceSizeBytes(os.ReadFile, device)
}

func readHybridDeviceSizeBytes(read func(string) ([]byte, error), device string) (uint64, error) {
	_, base, _, ok := parseHybridDevicePath(device)
	if !ok {
		return 0, fmt.Errorf("invalid hybrid block device %q", device)
	}
	size, err := read(filepath.Join("/sys/block", base, "size"))
	if err != nil {
		return 0, err
	}
	sectors, err := strconv.ParseUint(strings.TrimSpace(string(size)), 10, 64)
	if err != nil || sectors == 0 {
		return 0, fmt.Errorf("hybrid block device %s is not attached", device)
	}
	return sectors * 512, nil
}

func readHybridDeviceIdentity(read func(string) ([]byte, error), device string) (hybridDeviceIdentity, error) {
	var id hybridDeviceIdentity
	kind, base, ctrl, ok := parseHybridDevicePath(device)
	if !ok {
		return id, fmt.Errorf("invalid hybrid block device %q", device)
	}
	sizeBytes, err := readHybridDeviceSizeBytes(read, device)
	if err != nil {
		return id, err
	}
	id.SizeBytes = sizeBytes
	if kind == "nvme" {
		return readNVMeDeviceIdentity(read, ctrl, id)
	}
	return readNBDDeviceIdentity(read, base, id)
}

func readNBDDeviceIdentity(read func(string) ([]byte, error), base string, id hybridDeviceIdentity) (hybridDeviceIdentity, error) {
	// Current cubestorcli attaches NBD via generic netlink (no user-space
	// worker process) and records the binding in /run/cubestor/nbd/<nbdN>.
	if bound, ok, err := readNBDBindingRecord(read, base, id); ok {
		return bound, err
	}
	sys := filepath.Join("/sys/block", base)
	pid, err := read(filepath.Join(sys, "pid"))
	if err != nil {
		return id, err
	}
	id.PID = strings.TrimSpace(string(pid))
	if n, err := strconv.ParseUint(id.PID, 10, 32); err != nil || n == 0 {
		return id, fmt.Errorf("invalid NBD worker PID")
	}
	proc := filepath.Join("/proc", id.PID)
	stat, err := read(filepath.Join(proc, "stat"))
	if err != nil {
		return id, err
	}
	// comm (field 2) can itself contain spaces and parentheses.
	end := strings.LastIndexByte(string(stat), ')')
	if end < 0 {
		return id, fmt.Errorf("invalid worker stat")
	}
	fields := strings.Fields(string(stat[end+1:]))
	if len(fields) < 20 {
		return id, fmt.Errorf("short worker stat")
	}
	id.Start = fields[19] // field 22, starttime
	cmd, err := read(filepath.Join(proc, "cmdline"))
	if err != nil {
		return id, err
	}
	args := strings.Split(strings.TrimRight(string(cmd), "\x00"), "\x00")
	if len(args) == 0 || filepath.Base(args[0]) != "cubestorcli" {
		return id, fmt.Errorf("unmanaged NBD worker")
	}
	// Cubelet drives cubestorcli through the shared config file, so the worker
	// carries `-c <config>` instead of --unix/--listen. The frontend endpoint
	// lives in that file.
	configPath := ""
	for i := 1; i < len(args); i++ {
		switch args[i] {
		case "-c", "--config":
			if i+1 < len(args) {
				i++
				configPath = args[i]
			}
		case "--unix":
			if i+1 < len(args) {
				i++
				id.Socket = filepath.Clean(args[i])
			}
		case "--listen":
			if i+1 < len(args) {
				i++
				id.Socket = strings.TrimSpace(args[i])
			}
		case "--name":
			if i+1 < len(args) {
				i++
				id.Name = args[i]
			}
		}
	}
	if id.Socket == "" && configPath != "" {
		id.Socket = socketFromCubestorConfig(read, configPath)
	}
	again, err := read(filepath.Join(sys, "pid"))
	if err != nil || strings.TrimSpace(string(again)) != id.PID || id.Socket == "" || id.Name == "" {
		return id, fmt.Errorf("NBD worker identity changed or incomplete")
	}
	return id, nil
}

// readNBDBindingRecord reads /run/cubestor/nbd/<nbdN> written by cubestorcli's
// generic-netlink NBD attach:
//
//	v1: 1|<endpoint>|<export>|<plugin>|<local_dir>
//	v2: 2|<endpoint>|<export>|<plugin>|<local_dir>|<daemon_pid>
//
// Returns (id, true, err) when the binding file exists, or (zero, false, nil)
// when absent so callers can fall back to legacy worker PID probing.
func readNBDBindingRecord(read func(string) ([]byte, error), base string, id hybridDeviceIdentity) (hybridDeviceIdentity, bool, error) {
	bindPath := filepath.Join(cubestorNbdBindDir, base)
	raw, err := read(bindPath)
	if err != nil {
		if os.IsNotExist(err) {
			return id, false, nil
		}
		return id, true, err
	}
	line := strings.TrimRight(string(raw), "\r\n")
	fields, ok := splitCubestorBindingFields(line)
	if !ok {
		return id, true, fmt.Errorf("malformed NBD binding record %s", bindPath)
	}
	var endpoint, exportName, daemonPID string
	switch {
	case len(fields) == 5 && fields[0] == "1":
		endpoint, exportName = fields[1], fields[2]
	case len(fields) == 6 && fields[0] == "2":
		endpoint, exportName, daemonPID = fields[1], fields[2], fields[5]
	default:
		return id, true, fmt.Errorf("unsupported NBD binding record %s", bindPath)
	}
	if strings.HasPrefix(endpoint, "/") {
		endpoint = filepath.Clean(endpoint)
	}
	if endpoint == "" || exportName == "" {
		return id, true, fmt.Errorf("incomplete NBD binding record %s", bindPath)
	}
	id.Socket = endpoint
	id.Name = exportName
	id.PID = daemonPID
	if daemonPID != "" && daemonPID != "0" {
		if stat, statErr := read(filepath.Join("/proc", daemonPID, "stat")); statErr == nil {
			if end := strings.LastIndexByte(string(stat), ')'); end >= 0 {
				if statFields := strings.Fields(string(stat[end+1:])); len(statFields) >= 20 {
					id.Start = statFields[19]
				}
			}
		}
	}
	again, err := read(bindPath)
	if err != nil || strings.TrimRight(string(again), "\r\n") != line {
		return id, true, fmt.Errorf("NBD binding record %s changed", bindPath)
	}
	return id, true, nil
}

func splitCubestorBindingFields(text string) ([]string, bool) {
	var fields []string
	var cur strings.Builder
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\\':
			i++
			if i >= len(text) {
				return nil, false
			}
			cur.WriteByte(text[i])
		case '|':
			fields = append(fields, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(text[i])
		}
	}
	fields = append(fields, cur.String())
	return fields, true
}

func readNVMeDeviceIdentity(read func(string) ([]byte, error), ctrl string, id hybridDeviceIdentity) (hybridDeviceIdentity, error) {
	sys := filepath.Join("/sys/class/nvme", ctrl)
	rawNQN, err := read(filepath.Join(sys, "subsysnqn"))
	if err != nil {
		return id, err
	}
	nqn := strings.TrimSpace(string(rawNQN))
	exportName, ok := strings.CutPrefix(nqn, cubestorNvmeNQNPrefix)
	if !ok || exportName == "" {
		return id, fmt.Errorf("unmanaged NVMe subsystem %q", nqn)
	}
	id.Name = exportName

	rawAddr, err := read(filepath.Join(sys, "address"))
	if err != nil {
		return id, err
	}
	endpoint := parseNVMeSysfsAddress(string(rawAddr))
	if endpoint == "" {
		return id, fmt.Errorf("incomplete NVMe controller address %q", strings.TrimSpace(string(rawAddr)))
	}
	id.Socket = endpoint

	againNQN, err := read(filepath.Join(sys, "subsysnqn"))
	if err != nil || strings.TrimSpace(string(againNQN)) != nqn {
		return id, fmt.Errorf("NVMe controller identity changed")
	}
	return id, nil
}

// parseNVMeSysfsAddress extracts "host:port" from Linux nvme-tcp sysfs
// /sys/class/nvme/nvmeX/address (e.g. "traddr=127.0.0.1,trsvcid=4420").
func parseNVMeSysfsAddress(raw string) string {
	var traddr, trsvcid string
	for _, part := range strings.Split(strings.TrimSpace(raw), ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "traddr":
			traddr = strings.TrimSpace(value)
		case "trsvcid":
			trsvcid = strings.TrimSpace(value)
		}
	}
	if traddr == "" || trsvcid == "" {
		return ""
	}
	return net.JoinHostPort(traddr, trsvcid)
}

// parseCubestorConfig parses the minimal subset of cubestor.conf needed by
// Cubelet: [frontend] (type, socket, listen) and [backend] (local-dir,
// shared-dir).
func parseCubestorConfig(read func(string) ([]byte, error), path string) (cubestorConfig, error) {
	var cfg cubestorConfig
	raw, err := read(path)
	if err != nil {
		return cfg, err
	}
	section := ""
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.ToLower(strings.TrimSpace(strings.Trim(line, "[]")))
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		switch section {
		case "frontend":
			switch key {
			case "type":
				cfg.FrontendType = strings.ToLower(value)
			case "socket":
				cfg.Socket = value
			case "listen":
				cfg.Listen = value
			}
		case "backend":
			switch key {
			case "local-dir":
				cfg.LocalDir = value
			case "shared-dir":
				cfg.SharedDir = value
			}
		}
	}
	return cfg, nil
}

// socketFromCubestorConfig reads the configured frontend endpoint out of a
// cubestor.conf (Unix socket path for local NBD, or host:port for NBD TCP /
// NVMe/TCP).
func socketFromCubestorConfig(read func(string) ([]byte, error), path string) string {
	cfg, err := parseCubestorConfig(read, path)
	if err != nil {
		return ""
	}
	return cfg.frontendEndpoint()
}

func (s *HybridStore) detachDevice(ctx context.Context, name, device string) ([]byte, error) {
	return s.command(ctx, "detach", "--device", device)
}

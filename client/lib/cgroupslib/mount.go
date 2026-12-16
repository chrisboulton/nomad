// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

//go:build linux

package cgroupslib

import (
	"bufio"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/hashicorp/go-set/v3"
)

// detect tries to detect which cgroups version we have by looking at the mount
// and whether Nomad owns the cgroup.
// - For cgroups v1 this requires root.
// - For cgroups v2 this requires root or a delegated slice with all required controllers.
// - All other cases, including any file permission errors, return OFF.
func detect() Mode {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return OFF
	}
	defer func() {
		_ = f.Close()
	}()

	mode := scan(f)

	if mode == CG1 && os.Geteuid() > 0 {
		return OFF
	}

	if mode == CG2 {
		if !functionalCgroups2(filepathCG("cgroup.controllers")) {
			return OFF
		}
		if uid := os.Geteuid(); uid > 0 && !delegatedCgroups2(root, uid) {
			return OFF
		}
	}

	return mode
}

func delegatedCgroups2(cgroupRoot string, uid int) bool {
	fi, err := os.Stat(filepath.Join(cgroupRoot, "nomad.slice"))
	if err != nil || uid != int(fi.Sys().(*syscall.Stat_t).Uid) {
		return false
	}

	// The client can configure its own slice, but the parent must already
	// have activated the required controllers for it.
	return functionalCgroups2(filepath.Join(cgroupRoot, subtreeControlFile))
}

func functionalCgroups2(controllersPath string) bool {
	requiredCgroup2Controllers := []string{"cpuset", "cpu", "io", "memory", "pids"}

	content, err := os.ReadFile(controllersPath)
	if err != nil {
		return false
	}

	controllers := set.From[string](strings.Fields(string(content)))
	return controllers.ContainsSlice(requiredCgroup2Controllers)
}

func scan(in io.Reader) Mode {
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		tokens := set.From(strings.Fields(scanner.Text()))
		if tokens.Contains("/sys/fs/cgroup") {
			if tokens.Contains("tmpfs") {
				return CG1
			}
			if tokens.Contains("cgroup2") {
				return CG2
			}
		}
	}
	return OFF
}

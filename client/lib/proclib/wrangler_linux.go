// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

//go:build linux

package proclib

import (
	"github.com/hashicorp/nomad/client/lib/cgroupslib"
)

// New creates a Wranglers factory for the detected cgroup mode.
func New(configs *Configs) (*Wranglers, error) {
	w := &Wranglers{
		configs: configs,
		m:       make(map[Task]ProcessWrangler),
	}

	var err error
	switch cgroupslib.GetMode() {
	case cgroupslib.CG1:
		w.create, err = newCG1(configs)
	case cgroupslib.CG2:
		w.create, err = newCG2(configs)
	default:
		configs.Logger.Warn("cgroup resource limits and CPU pinning are disabled because cgroups are unavailable")
		w.create = newDefaultWrangler
	}

	return w, err
}

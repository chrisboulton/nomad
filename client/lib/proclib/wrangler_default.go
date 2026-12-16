// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

//go:build !linux

package proclib

// New creates a Wranglers backed by the DefaultWrangler implementation, which
// does not do anything.
func New(configs *Configs) (*Wranglers, error) {
	w := &Wranglers{
		configs: configs,
		m:       make(map[Task]ProcessWrangler),
		create:  newDefaultWrangler,
	}

	return w, nil
}

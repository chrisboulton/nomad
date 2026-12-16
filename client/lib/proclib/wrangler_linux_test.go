// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

//go:build linux

package proclib

import (
	"testing"

	"github.com/hashicorp/nomad/client/lib/cgroupslib"
	"github.com/hashicorp/nomad/client/lib/idset"
	"github.com/hashicorp/nomad/client/lib/numalib/hw"
	"github.com/hashicorp/nomad/helper/testlog"
	"github.com/shoenig/test/must"
)

func TestProcessWrangler_NoCgroups(t *testing.T) {
	if cgroupslib.GetMode() != cgroupslib.OFF {
		t.Skip("requires cgroups to be off")
	}

	w, err := New(&Configs{
		Logger:      testlog.HCLogger(t),
		UsableCores: idset.Empty[hw.CoreID](),
	})
	must.NoError(t, err)

	task := Task{AllocID: "test-alloc-id", Task: "test"}
	must.NoError(t, w.Setup(task))
	_, isDefault := w.m[task].(*DefaultWrangler)
	must.True(t, isDefault)
	must.NoError(t, w.Destroy(task))
}

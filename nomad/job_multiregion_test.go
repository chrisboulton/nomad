// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package nomad

import (
	"testing"
	"time"

	"github.com/hashicorp/nomad/ci"
	"github.com/hashicorp/nomad/nomad/mock"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func federatedServers(t *testing.T, regions ...string) []*Server {
	t.Helper()
	var servers []*Server
	for _, region := range regions {
		s, cleanup := TestServer(t, func(c *Config) { c.Region = region })
		t.Cleanup(cleanup)
		servers = append(servers, s)
	}
	TestJoin(t, servers...)
	for _, s := range servers {
		testutil.WaitForLeader(t, s.RPC)
		require.Eventually(t, func() bool { return len(s.Regions()) == len(regions) }, 5*time.Second, 20*time.Millisecond)
	}
	return servers
}

func registerMultiregion(t *testing.T, s *Server, job *structs.Job) {
	t.Helper()
	req := &structs.JobRegisterRequest{Job: job.Copy(), WriteRequest: structs.WriteRequest{Namespace: job.Namespace, Region: s.Region()}}
	var resp structs.JobRegisterResponse
	require.NoError(t, s.RPC("Job.Register", req, &resp))
	require.NotZero(t, resp.JobModifyIndex)
}

func regionalJob(t *testing.T, s *Server, job *structs.Job) *structs.Job {
	t.Helper()
	req := &structs.JobSpecificRequest{JobID: job.ID, QueryOptions: structs.QueryOptions{Namespace: job.Namespace, Region: s.Region()}}
	var resp structs.SingleJobResponse
	require.NoError(t, s.RPC("Job.GetJob", req, &resp))
	return resp.Job
}

func TestJobEndpoint_MultiregionRegister(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east")
	west, east := servers[0], servers[1]
	job := mock.MultiregionJob()
	job.TaskGroups[0].Count = 0
	job.Meta = map[string]string{"shared": "yes", "region_code": "job"}
	job.Multiregion.Regions[1].Datacenters = nil
	job.Multiregion.Regions[0].NodePool = "missing"
	req := &structs.JobRegisterRequest{Job: job.Copy(), WriteRequest: structs.WriteRequest{Namespace: job.Namespace, Region: "east"}}
	require.ErrorContains(t, east.RPC("Job.Register", req, &structs.JobRegisterResponse{}), "missing")
	for _, s := range servers {
		require.Nil(t, regionalJob(t, s, job))
	}
	job.Multiregion.Regions[0].NodePool = ""
	registerMultiregion(t, east, job)
	w, e := regionalJob(t, west, job), regionalJob(t, east, job)
	require.Equal(t, "west", w.Region)
	require.Equal(t, 2, w.TaskGroups[0].Count)
	require.Equal(t, []string{"west-1", "west-2"}, w.Datacenters)
	require.Equal(t, map[string]string{"shared": "yes", "region_code": "W"}, w.Meta)
	require.Equal(t, "east", e.Region)
	require.Equal(t, 1, e.TaskGroups[0].Count)
	require.Equal(t, job.Datacenters, e.Datacenters)
	require.Equal(t, map[string]string{"shared": "yes", "region_code": "E"}, e.Meta)
	require.Equal(t, w.Version, e.Version)
	registerMultiregion(t, west, job)
	require.Equal(t, w.Version, regionalJob(t, west, job).Version)
	require.Equal(t, e.Version, regionalJob(t, east, job).Version)

	reqStop := &structs.JobDeregisterRequest{JobID: job.ID, WriteRequest: structs.WriteRequest{Region: "east", Namespace: job.Namespace}}
	require.NoError(t, east.RPC("Job.Deregister", reqStop, &structs.JobDeregisterResponse{}))
	require.True(t, regionalJob(t, east, job).Stop)
	require.False(t, regionalJob(t, west, job).Stop)
	registerMultiregion(t, west, job)
	w, e = regionalJob(t, west, job), regionalJob(t, east, job)
	require.Equal(t, w.Version, e.Version)
	require.False(t, e.Stop)
	job.Multiregion.Regions = job.Multiregion.Regions[:1]
	registerMultiregion(t, west, job)
	require.Equal(t, e.Version, regionalJob(t, east, job).Version)
	require.False(t, regionalJob(t, east, job).Stop)
	job.Multiregion.Regions = job.Multiregion.Regions[:2]
	registerMultiregion(t, west, job)
	reqStop.Global = true
	require.NoError(t, east.RPC("Job.Deregister", reqStop, &structs.JobDeregisterResponse{}))
	for _, s := range servers {
		require.True(t, regionalJob(t, s, job).Stop)
	}
}

func addRegionalClients(t *testing.T, servers []*Server) {
	t.Helper()
	for _, s := range servers {
		testutil.WaitForKeyring(t, s.RPC, s.Region())
		node := mock.Node()
		node.Attributes["nomad.version"] = "1.11.0"
		req := &structs.NodeRegisterRequest{Node: node, WriteRequest: structs.WriteRequest{Region: s.Region()}}
		require.NoError(t, s.RPC("Node.Register", req, &structs.NodeUpdateResponse{}))
	}
}

func waitForRegionalDeployment(t *testing.T, s *Server, job *structs.Job, status string) *structs.Deployment {
	t.Helper()
	req := &structs.JobSpecificRequest{JobID: job.ID, QueryOptions: structs.QueryOptions{Namespace: job.Namespace, Region: s.Region()}}
	var out structs.SingleDeploymentResponse
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, s.RPC("Job.LatestDeployment", req, &out))
		require.NotNil(c, out.Deployment)
		require.Equal(c, status, out.Deployment.Status, s.Region())
	}, 5*time.Second, 20*time.Millisecond)
	return out.Deployment
}

func markRegionHealthy(t *testing.T, s *Server, d *structs.Deployment) {
	t.Helper()
	get := &structs.DeploymentSpecificRequest{DeploymentID: d.ID, QueryOptions: structs.QueryOptions{Namespace: d.Namespace, Region: s.Region()}}
	var out structs.AllocListResponse
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, s.RPC("Deployment.Allocations", get, &out))
		require.Len(c, out.Allocations, 1)
	}, 5*time.Second, 20*time.Millisecond)
	req := &structs.DeploymentAllocHealthRequest{DeploymentID: d.ID, HealthyAllocationIDs: []string{out.Allocations[0].ID}, WriteRequest: structs.WriteRequest{Namespace: d.Namespace, Region: s.Region()}}
	require.NoError(t, s.RPC("Deployment.SetAllocHealth", req, &structs.DeploymentUpdateResponse{}))
}

func TestJobEndpoint_MultiregionRollout(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east", "north")
	addRegionalClients(t, servers)
	job := mock.MultiregionMinJob()
	job.Multiregion.Regions = append(job.Multiregion.Regions, &structs.MultiregionRegion{Name: "north", Count: 1})
	job.Multiregion.Strategy = &structs.MultiregionStrategy{MaxParallel: 2}
	registerMultiregion(t, servers[2], job)
	west := waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
	east := waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusRunning)
	north := waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusPending)
	require.Empty(t, north.TaskGroups)
	// Neither resuming nor explicitly running a pending deployment may
	// bypass the rollout limit.
	write := structs.WriteRequest{Region: "north", Namespace: job.Namespace}
	require.Error(t, servers[2].RPC("Deployment.Pause", &structs.DeploymentPauseRequest{DeploymentID: north.ID, WriteRequest: write}, &structs.DeploymentUpdateResponse{}))
	require.Error(t, servers[2].RPC("Deployment.Run", &structs.DeploymentRunRequest{DeploymentID: north.ID, WriteRequest: write}, &structs.DeploymentUpdateResponse{}))
	markRegionHealthy(t, servers[1], east)
	waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusBlocked)
	north = waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusRunning)
	markRegionHealthy(t, servers[2], north)
	waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusBlocked)
	markRegionHealthy(t, servers[0], west)
	for _, s := range servers {
		waitForRegionalDeployment(t, s, job, structs.DeploymentStatusSuccessful)
		require.True(t, regionalJob(t, s, job).Stable)
	}
}

func TestJobEndpoint_MultiregionLeaderChange(t *testing.T) {
	ci.Parallel(t)
	// Give the pending region a Raft quorum so its watcher can move to a
	// different leader while the first region is still rolling out.
	cluster := newTestCluster(t, tcArgs{size: 3})
	leader := cluster.leader()
	require.NotNil(t, leader)
	west, cleanup := TestServer(t, func(c *Config) { c.Region = "west" })
	t.Cleanup(cleanup)
	TestJoin(t, west, leader)
	for _, s := range append(cluster.server, west) {
		require.Eventually(t, func() bool { return len(s.Regions()) == 2 }, 5*time.Second, 20*time.Millisecond)
	}
	addRegionalClients(t, []*Server{west, leader})
	job := mock.MultiregionMinJob()
	job.Multiregion.Regions[1].Name = leader.Region()
	job.Multiregion.Strategy = &structs.MultiregionStrategy{MaxParallel: 1}
	registerMultiregion(t, west, job)
	first := waitForRegionalDeployment(t, west, job, structs.DeploymentStatusRunning)
	pending := waitForRegionalDeployment(t, leader, job, structs.DeploymentStatusPending)

	transfer := &structs.RaftPeerRequest{
		RaftIDAddress: structs.RaftIDAddress{ID: cluster.anyFollowerRaftServerID()},
		WriteRequest:  structs.WriteRequest{Region: leader.Region()},
	}
	require.NoError(t, leader.RPC("Operator.TransferLeadershipToPeer", transfer, &structs.LeadershipTransferResponse{}))
	next := cluster.leader()
	require.NotNil(t, next)
	require.NotSame(t, leader, next)
	require.Equal(t, pending.ID, waitForRegionalDeployment(t, next, job, structs.DeploymentStatusPending).ID)

	markRegionHealthy(t, west, first)
	running := waitForRegionalDeployment(t, next, job, structs.DeploymentStatusRunning)
	require.Equal(t, pending.ID, running.ID)
	markRegionHealthy(t, next, running)
	waitForRegionalDeployment(t, west, job, structs.DeploymentStatusSuccessful)
	waitForRegionalDeployment(t, next, job, structs.DeploymentStatusSuccessful)
}

func failRegionalDeployment(t *testing.T, s *Server, d *structs.Deployment) {
	t.Helper()
	req := &structs.DeploymentFailRequest{DeploymentID: d.ID, WriteRequest: structs.WriteRequest{Namespace: d.Namespace, Region: s.Region()}}
	require.NoError(t, s.RPC("Deployment.Fail", req, &structs.DeploymentUpdateResponse{}))
}

func unblockRegion(t *testing.T, s *Server, d *structs.Deployment) error {
	t.Helper()
	req := &structs.DeploymentUnblockRequest{DeploymentID: d.ID, WriteRequest: structs.WriteRequest{Namespace: d.Namespace, Region: s.Region()}}
	return s.RPC("Deployment.Unblock", req, &structs.DeploymentUpdateResponse{})
}

func TestJobEndpoint_MultiregionFailure(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east", "north")
	addRegionalClients(t, servers)
	for _, tc := range []struct {
		name, policy, first, last string
	}{
		{"default", "", structs.DeploymentStatusBlocked, structs.DeploymentStatusFailed},
		{"fail all", "fail_all", structs.DeploymentStatusFailed, structs.DeploymentStatusFailed},
		{"fail local", "fail_local", structs.DeploymentStatusBlocked, structs.DeploymentStatusRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := mock.MultiregionMinJob()
			job.Multiregion.Regions = append(job.Multiregion.Regions, &structs.MultiregionRegion{Name: "north", Count: 1})
			job.Multiregion.Strategy = &structs.MultiregionStrategy{MaxParallel: 1, OnFailure: tc.policy}
			registerMultiregion(t, servers[1], job)
			first := waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
			require.Error(t, unblockRegion(t, servers[0], first))
			markRegionHealthy(t, servers[0], first)
			middle := waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusRunning)
			waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusPending)
			failRegionalDeployment(t, servers[1], middle)
			waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusFailed)
			last := waitForRegionalDeployment(t, servers[2], job, tc.last)
			if tc.last == structs.DeploymentStatusRunning {
				markRegionHealthy(t, servers[2], last)
				waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusBlocked)
				require.NoError(t, unblockRegion(t, servers[2], last))
				waitForRegionalDeployment(t, servers[2], job, structs.DeploymentStatusSuccessful)
			} else {
				require.Equal(t, structs.DeploymentStatusDescriptionFailedByPeer, last.StatusDescription)
			}
			waitForRegionalDeployment(t, servers[0], job, tc.first)
			if tc.first == structs.DeploymentStatusBlocked {
				require.NoError(t, unblockRegion(t, servers[0], first))
				waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusSuccessful)
			}
			// Re-submission must open a fresh rollout even if the spec is unchanged.
			registerMultiregion(t, servers[0], job)
			next := waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
			require.NotEqual(t, first.ID, next.ID)
			require.Greater(t, next.JobVersion, first.JobVersion)
		})
	}
}

func TestJobEndpoint_MultiregionRollback(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east")
	addRegionalClients(t, servers)
	job := mock.MultiregionMinJob()
	job.TaskGroups[0].Update.AutoRevert = true
	registerMultiregion(t, servers[1], job)
	// Without a strategy both regions start together.
	west := waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
	east := waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusRunning)
	markRegionHealthy(t, servers[0], west)
	markRegionHealthy(t, servers[1], east)
	for _, s := range servers {
		waitForRegionalDeployment(t, s, job, structs.DeploymentStatusSuccessful)
	}
	job.Multiregion.Strategy = &structs.MultiregionStrategy{MaxParallel: 1}
	job.TaskGroups[0].Tasks[0].Config["run_for"] = "2h"
	registerMultiregion(t, servers[0], job)
	west = waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
	east = waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusPending)
	failRegionalDeployment(t, servers[0], west)
	for i, d := range []*structs.Deployment{west, east} {
		s := servers[i]
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			get := &structs.DeploymentSpecificRequest{DeploymentID: d.ID, QueryOptions: structs.QueryOptions{Namespace: d.Namespace, Region: s.Region()}}
			var resp structs.SingleDeploymentResponse
			require.NoError(c, s.RPC("Deployment.GetDeployment", get, &resp))
			require.Equal(c, structs.DeploymentStatusFailed, resp.Deployment.Status)
			require.Contains(c, resp.Deployment.StatusDescription, "rolling back to job version 0")
		}, 5*time.Second, 20*time.Millisecond)
		reverted := regionalJob(t, s, job)
		require.Greater(t, reverted.Version, d.JobVersion)
		require.Equal(t, "10m", reverted.TaskGroups[0].Tasks[0].Config["run_for"])
	}
}

func TestJobEndpoint_MultiregionSystem(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east")
	addRegionalClients(t, servers)
	job := mock.SystemJob()
	job.TaskGroups[0].Update = new(*structs.DefaultUpdateStrategy)
	job.Multiregion = mock.MultiregionMinJob().Multiregion
	job.Multiregion.Strategy = &structs.MultiregionStrategy{MaxParallel: 1, OnFailure: "fail_all"}
	registerMultiregion(t, servers[1], job)
	west := waitForRegionalDeployment(t, servers[0], job, structs.DeploymentStatusRunning)
	waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusPending)
	failRegionalDeployment(t, servers[0], west)
	east := waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusRunning)
	markRegionHealthy(t, servers[1], east)
	waitForRegionalDeployment(t, servers[1], job, structs.DeploymentStatusSuccessful)
}

func TestJobEndpoint_MultiregionPlan(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east")
	job := mock.MultiregionMinJob()
	job.TaskGroups[0].Count = 0
	job.Multiregion.Regions[0].Count = 2
	job.Multiregion.Regions[1].Count = 5
	for i, s := range servers {
		req := &structs.JobPlanRequest{Job: job.Copy(), Diff: true, WriteRequest: structs.WriteRequest{Region: s.Region(), Namespace: job.Namespace}}
		var resp structs.JobPlanResponse
		require.NoError(t, s.RPC("Job.Plan", req, &resp))
		require.Equal(t, []uint64{2, 5}[i], resp.Annotations.DesiredTGUpdates["g"].Place)
		require.Nil(t, regionalJob(t, s, job))
	}
	job.Multiregion.Regions[1].Name = "not-a-peer"
	req := &structs.JobValidateRequest{Job: job, WriteRequest: structs.WriteRequest{Region: "west", Namespace: job.Namespace}}
	var resp structs.JobValidateResponse
	require.NoError(t, servers[0].RPC("Job.Validate", req, &resp))
	require.Contains(t, resp.Error, "not-a-peer")
}

func TestJobEndpoint_MultiregionParents(t *testing.T) {
	ci.Parallel(t)
	servers := federatedServers(t, "west", "east")
	periodic := mock.PeriodicJob()
	periodic.Periodic.TimeZone = "America/New_York"
	periodic.Multiregion = mock.MultiregionMinJob().Multiregion
	registerMultiregion(t, servers[1], periodic)
	batch := mock.BatchJob()
	batch.ParameterizedJob = &structs.ParameterizedJobConfig{}
	batch.Multiregion = mock.MultiregionJob().Multiregion
	registerMultiregion(t, servers[0], batch)
	for _, s := range servers {
		require.Equal(t, "America/New_York", regionalJob(t, s, periodic).Periodic.TimeZone)
		for _, parent := range []*structs.Job{periodic, batch} {
			get := &structs.JobSpecificRequest{JobID: parent.ID, QueryOptions: structs.QueryOptions{Namespace: parent.Namespace, Region: s.Region()}}
			var out structs.SingleDeploymentResponse
			require.NoError(t, s.RPC("Job.LatestDeployment", get, &out))
			require.Nil(t, out.Deployment)
		}
	}
	dispatch := &structs.JobDispatchRequest{JobID: batch.ID, WriteRequest: structs.WriteRequest{Region: "east", Namespace: batch.Namespace}}
	var resp structs.JobDispatchResponse
	require.NoError(t, servers[1].RPC("Job.Dispatch", dispatch, &resp))
	child := &structs.Job{ID: resp.DispatchedJobID, Namespace: batch.Namespace}
	require.Nil(t, regionalJob(t, servers[0], child))
	dispatched := regionalJob(t, servers[1], child)
	require.Equal(t, "E", dispatched.Meta["region_code"])
	require.False(t, dispatched.IsMultiregion())
}

func TestJobEndpoint_MultiregionACL(t *testing.T) {
	ci.Parallel(t)
	west, westRoot, stopWest := TestACLServer(t, func(c *Config) {
		c.Region = "west"
		c.AuthoritativeRegion = "west"
	})
	t.Cleanup(stopWest)
	east, eastRoot, stopEast := TestACLServer(t, func(c *Config) {
		c.Region = "east"
		c.AuthoritativeRegion = "east"
	})
	t.Cleanup(stopEast)
	TestJoin(t, west, east)
	for _, s := range []*Server{west, east} {
		testutil.WaitForLeader(t, s.RPC)
		require.Eventually(t, func() bool { return len(s.Regions()) == 2 }, 5*time.Second, 20*time.Millisecond)
	}
	job := mock.MultiregionMinJob()
	req := &structs.JobRegisterRequest{Job: job, WriteRequest: structs.WriteRequest{Region: "west", Namespace: job.Namespace, AuthToken: westRoot.SecretID}}
	// This token has no rights on the peer.
	require.ErrorContains(t, west.RPC("Job.Register", req, &structs.JobRegisterResponse{}), "Permission denied")

	// A global register-job token suffices for rollout coordination, even
	// without the read-job, fail-deployment, or unblock-deployment capabilities.
	token := mock.ACLToken()
	token.Policies = []string{"registrar"}
	token.Global = true
	token.SetHash()
	for _, s := range []*Server{west, east} {
		mock.CreatePolicy(t, s.State(), 10, "registrar", mock.NamespacePolicy(job.Namespace, "", []string{"register-job"}))
		require.NoError(t, s.State().UpsertACLTokens(structs.MsgTypeTestSetup, 11, []*structs.ACLToken{token.Copy()}))
	}
	req.AuthToken = token.SecretID
	require.NoError(t, west.RPC("Job.Register", req, &structs.JobRegisterResponse{}))
	for region, root := range map[string]*structs.ACLToken{"west": westRoot, "east": eastRoot} {
		get := &structs.JobSpecificRequest{JobID: job.ID, QueryOptions: structs.QueryOptions{Namespace: job.Namespace, Region: region, AuthToken: root.SecretID}}
		var out structs.SingleDeploymentResponse
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			require.NoError(c, west.RPC("Job.LatestDeployment", get, &out))
			require.NotNil(c, out.Deployment)
			require.Equal(c, structs.DeploymentStatusRunning, out.Deployment.Status)
		}, 5*time.Second, 20*time.Millisecond)
	}
}

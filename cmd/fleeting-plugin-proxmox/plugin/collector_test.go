package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luthermonson/go-proxmox"
	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

func TestCollector_CollectInstance_PausedAndNotFound(t *testing.T) {
	ctx := context.Background()

	var (
		stoppedCalled atomic.Bool
		deletedCalled atomic.Bool
	)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/101/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":101,"name":"fleeting-removing","status":"paused"}}`))
		case "/api2/json/nodes/pve1/qemu/101/config":
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-removing"}}`))
		case "/api2/json/nodes/pve1/qemu/101/status/stop":
			stoppedCalled.Store(true)
			_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000001:qmstop:101:root@pam:"}`))
		case "/api2/json/nodes/pve1/qemu/101":
			if req.Method == http.MethodDelete {
				deletedCalled.Store(true)
				_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000002:qmdestroy:101:root@pam:"}`))
				return
			}
			writer.WriteHeader(http.StatusNotFound)
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000001:qmstop:101:root@pam:/status",
			"/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000002:qmdestroy:101:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
		case "/api2/json/nodes/pve1/qemu/404/status/current":
			writer.WriteHeader(http.StatusNotFound)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	taskInterval := 1
	ig := InstanceGroup{
		Settings: Settings{
			ProxmoxTaskWaitInterval: &taskInterval,
		},
	}
	tlsConfig, err := ig.buildTLSConfig()
	require.NoError(t, err)
	client, err := ig.buildProxmoxClientForURL(server.URL, &proxmoxCredentials{TokenID: "ci@pve!t", Secret: "s"}, tlsConfig)
	require.NoError(t, err)
	ig.proxmox = client

	// Paused VM must be stopped then deleted.
	ig.collectInstance(ctx, proxmox.ClusterResource{VMID: 101, Node: "pve1", Name: "fleeting-removing"})
	require.True(t, stoppedCalled.Load())
	require.True(t, deletedCalled.Load())

	// Missing VM (404) must complete cleanly without panics or errors.
	ig.collectInstance(ctx, proxmox.ClusterResource{VMID: 404, Node: "pve1", Name: "fleeting-removing"})
}

func TestCollector_CollectInstance_ClearsStateAndSkipsForeignVM(t *testing.T) {
	ctx := context.Background()

	var (
		touchedForeign117 atomic.Bool
		deletedOwn118     atomic.Bool
	)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/117/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":117,"name":"gitlab-fleeting-epyc-running-117","status":"running"}}`))
		case "/api2/json/nodes/pve1/qemu/117/config":
			_, _ = writer.Write([]byte(`{"data":{"name":"gitlab-fleeting-epyc-running-117"}}`))
		case "/api2/json/nodes/pve1/qemu/117/status/stop",
			"/api2/json/nodes/pve1/qemu/117":
			touchedForeign117.Store(true)
			writer.WriteHeader(http.StatusInternalServerError)
		case "/api2/json/nodes/pve1/qemu/118/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":118,"name":"gitlab-fleeting-win-removing-118","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/118/config":
			_, _ = writer.Write([]byte(`{"data":{"name":"gitlab-fleeting-win-removing-118"}}`))
		case "/api2/json/nodes/pve1/qemu/118":
			if req.Method == http.MethodDelete {
				deletedOwn118.Store(true)
				_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000002:qmdestroy:118:root@pam:"}`))
				return
			}
			writer.WriteHeader(http.StatusNotFound)
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000002:qmdestroy:118:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	taskInterval := 1
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			InstanceNameCreating:    "gitlab-fleeting-win-creating",
			InstanceNameRunning:     "gitlab-fleeting-win-running",
			InstanceNameRemoving:    "gitlab-fleeting-win-removing",
			InstanceNameIncludeVMID: true,
			ProxmoxTaskWaitInterval: &taskInterval,
		},
	}

	ig.setInstanceState(117, provider.StateDeleting)
	ig.setInstanceState(118, provider.StateDeleting)

	// Foreign VM 117 must NOT be stopped or deleted, and stale state must be cleared.
	ig.collectInstance(ctx, proxmox.ClusterResource{VMID: 117, Node: "pve1", Name: "gitlab-fleeting-win-removing-117"})
	require.False(t, touchedForeign117.Load())
	_, has117 := ig.getInstanceState(117)
	require.False(t, has117)

	// Owned VM 118 must be deleted AND its state cleared immediately upon deletion.
	ig.collectInstance(ctx, proxmox.ClusterResource{VMID: 118, Node: "pve1", Name: "gitlab-fleeting-win-removing-118"})
	require.True(t, deletedOwn118.Load())
	_, has118 := ig.getInstanceState(118)
	require.False(t, has118)
}

func TestCollector_ReapOrphanedCreatingInstances(t *testing.T) {
	ctx := context.Background()

	var renamedVM202 atomic.Bool

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/202/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":202,"name":"fleeting-creating","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/202/config":
			if req.Method == http.MethodPost || req.Method == http.MethodPut {
				renamedVM202.Store(true)
				_, _ = writer.Write([]byte(`{"data":null}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-creating"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := proxmox.NewClient(server.URL + "/api2/json")
	staleTimeout := 60
	templateID := 9000

	ig := InstanceGroup{
		proxmox: client,
		Settings: Settings{
			TemplateID:           &templateID,
			InstanceNameCreating: DefaultInstanceNameCreating,
			InstanceNameRunning:  DefaultInstanceNameRunning,
			InstanceNameRemoving: DefaultInstanceNameRemoving,
			StaleCreatingTimeout: &staleTimeout,
		},
	}

	// 201 is actively deploying, 202 is orphaned creating.
	ig.markActiveDeploy(201)

	members := []proxmox.ClusterResource{
		{Type: "qemu", VMID: 201, Node: "pve1", Name: "fleeting-creating"},
		{Type: "qemu", VMID: 202, Node: "pve1", Name: "fleeting-creating"},
	}

	start := time.Now()
	// First observation records timestamp without marking for removal yet.
	ig.reapOrphanedCreatingInstances(ctx, members, start)
	require.False(t, renamedVM202.Load())

	// Before timeout elapses, still not reaped.
	ig.reapOrphanedCreatingInstances(ctx, members, start.Add(30*time.Second))
	require.False(t, renamedVM202.Load())

	// Past timeout: orphaned 202 is marked for removal, active deploy 201 is untouched.
	ig.reapOrphanedCreatingInstances(ctx, members, start.Add(65*time.Second))
	require.True(t, renamedVM202.Load())

	state202, ok := ig.getInstanceState(202)
	require.True(t, ok)
	require.Equal(t, provider.StateDeleting, state202)

	_, has201Deleting := ig.getInstanceState(201)
	require.False(t, has201Deleting)
}

func TestCollector_DetectRecoveredNodes(t *testing.T) {
	ig := InstanceGroup{}

	// Initial observation never triggers recovery.
	recovered := ig.updateNodeStatesAndDetectRecoveries(proxmox.NodeStatuses{
		{Node: "ci", Status: "online", Uptime: 5000},
		{Node: "epyc", Status: "online", Uptime: 9000},
	})
	require.Empty(t, recovered)

	// Uptime advancing normally does not trigger recovery.
	recovered = ig.updateNodeStatesAndDetectRecoveries(proxmox.NodeStatuses{
		{Node: "ci", Status: "online", Uptime: 5060},
		{Node: "epyc", Status: "offline", Uptime: 0},
	})
	require.Empty(t, recovered)

	// Uptime decrease on ci (reboot) and offline -> online on epyc both trigger recovery.
	recovered = ig.updateNodeStatesAndDetectRecoveries(proxmox.NodeStatuses{
		{Node: "ci", Status: "online", Uptime: 120},
		{Node: "epyc", Status: "online", Uptime: 30},
	})
	require.Contains(t, recovered, "ci")
	require.Contains(t, recovered, "epyc")
	require.Len(t, recovered, 2)
}

func TestCollector_ReapRecoveredNodeInstances(t *testing.T) {
	ctx := context.Background()

	var (
		marked301 atomic.Bool
		marked302 atomic.Bool
		marked303 atomic.Bool
		touched   atomic.Int32
	)

	fixtures := map[string]struct {
		status string
		name   string
		marked *atomic.Bool
	}{
		"301": {status: "running", name: "fleeting-creating", marked: &marked301},
		"302": {status: "stopped", name: "fleeting-creating", marked: &marked302},
		"303": {status: "stopped", name: "fleeting-running", marked: &marked303},
	}

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		for vmid, fixture := range fixtures {
			prefix := "/api2/json/nodes/ci/qemu/" + vmid
			if req.URL.Path == prefix+"/status/current" {
				_, _ = writer.Write([]byte(`{"data":{"vmid":` + vmid + `,"name":"` + fixture.name + `","status":"` + fixture.status + `"}}`))
				return
			}
			if req.URL.Path == prefix+"/config" {
				if req.Method == http.MethodPost || req.Method == http.MethodPut {
					fixture.marked.Store(true)
					_, _ = writer.Write([]byte(`{"data":null}`))
					return
				}
				_, _ = writer.Write([]byte(`{"data":{"name":"` + fixture.name + `"}}`))
				return
			}
		}
		touched.Add(1)
		writer.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	templateID := 9000
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			TemplateID:           &templateID,
			InstanceNameCreating: DefaultInstanceNameCreating,
			InstanceNameRunning:  DefaultInstanceNameRunning,
			InstanceNameRemoving: DefaultInstanceNameRemoving,
		},
	}

	ig.markActiveDeploy(304)

	members := []proxmox.ClusterResource{
		{Type: "qemu", VMID: 301, Node: "ci", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineRunning},
		{Type: "qemu", VMID: 302, Node: "ci", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineStopped},
		{Type: "qemu", VMID: 303, Node: "ci", Name: "fleeting-running", Status: proxmox.StatusVirtualMachineStopped},
		{Type: "qemu", VMID: 304, Node: "ci", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineRunning},
		{Type: "qemu", VMID: 305, Node: "ci", Name: "foreign-vm", Status: proxmox.StatusVirtualMachineStopped},
		{Type: "qemu", VMID: 306, Node: "epyc", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineStopped},
	}

	ig.reapRecoveredNodeInstances(ctx, members, map[string]struct{}{"ci": {}})

	require.True(t, marked301.Load())
	require.True(t, marked302.Load())
	require.True(t, marked303.Load())
	require.Zero(t, touched.Load())

	for _, vmid := range []uint64{301, 302, 303} {
		state, ok := ig.getInstanceState(vmid)
		require.True(t, ok)
		require.Equal(t, provider.StateDeleting, state)
	}

	for _, vmid := range []uint64{304, 305, 306} {
		_, ok := ig.getInstanceState(vmid)
		require.False(t, ok)
	}
}

func TestCollector_ReapOrphanedCreatingInstances_StoppedUsesShortGrace(t *testing.T) {
	ctx := context.Background()

	var (
		renamedStopped401 atomic.Bool
		renamedRunning402 atomic.Bool
	)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/401/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":401,"name":"fleeting-creating","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/401/config":
			if req.Method == http.MethodPost || req.Method == http.MethodPut {
				renamedStopped401.Store(true)
				_, _ = writer.Write([]byte(`{"data":null}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-creating"}}`))
		case "/api2/json/nodes/pve1/qemu/402/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":402,"name":"fleeting-creating","status":"running"}}`))
		case "/api2/json/nodes/pve1/qemu/402/config":
			if req.Method == http.MethodPost || req.Method == http.MethodPut {
				renamedRunning402.Store(true)
				_, _ = writer.Write([]byte(`{"data":null}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-creating"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	staleTimeout := 600
	templateID := 9000
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			TemplateID:           &templateID,
			InstanceNameCreating: DefaultInstanceNameCreating,
			InstanceNameRunning:  DefaultInstanceNameRunning,
			InstanceNameRemoving: DefaultInstanceNameRemoving,
			StaleCreatingTimeout: &staleTimeout,
		},
	}

	members := []proxmox.ClusterResource{
		{Type: "qemu", VMID: 401, Node: "pve1", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineStopped},
		{Type: "qemu", VMID: 402, Node: "pve1", Name: "fleeting-creating", Status: proxmox.StatusVirtualMachineRunning},
	}

	start := time.Now()
	ig.reapOrphanedCreatingInstances(ctx, members, start)
	require.False(t, renamedStopped401.Load())
	require.False(t, renamedRunning402.Load())

	// At 65s: stopped orphan is reaped via short grace period; running orphan still waits for 600s.
	ig.reapOrphanedCreatingInstances(ctx, members, start.Add(65*time.Second))
	require.True(t, renamedStopped401.Load())
	require.False(t, renamedRunning402.Load())

	// At 605s: running orphan is finally reaped.
	ig.reapOrphanedCreatingInstances(ctx, members, start.Add(605*time.Second))
	require.True(t, renamedRunning402.Load())
}

func TestCollector_CollectInstance_UnlocksStaleLockWhenNoActiveTask(t *testing.T) {
	ctx := context.Background()

	var (
		locked          atomic.Bool
		unlockCalled    atomic.Bool
		deleteCalls     atomic.Int32
		activeTaskQuery atomic.Bool
	)
	locked.Store(true)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/501/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":501,"name":"fleeting-removing","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/501/config":
			if req.Method == http.MethodPost {
				unlockCalled.Store(true)
				locked.Store(false)
				_, _ = writer.Write([]byte(`{"data":null}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-removing","lock":"clone"}}`))
		case "/api2/json/nodes/pve1/tasks":
			activeTaskQuery.Store(true)
			require.Equal(t, "active", req.URL.Query().Get("source"))
			require.Equal(t, "501", req.URL.Query().Get("vmid"))
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/nodes/pve1/qemu/501":
			if req.Method == http.MethodDelete {
				deleteCalls.Add(1)
				if locked.Load() {
					_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000001:qmdestroy:501:root@pam:"}`))
					return
				}
				_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000002:qmdestroy:501:root@pam:"}`))
				return
			}
			writer.WriteHeader(http.StatusNotFound)
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000001:qmdestroy:501:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"VM is locked (clone)"}}`))
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000002:qmdestroy:501:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	taskInterval := 1
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			ProxmoxTaskWaitInterval: &taskInterval,
		},
	}

	ig.setInstanceState(501, provider.StateDeleting)
	ig.collectInstanceWithRecovery(ctx, proxmox.ClusterResource{VMID: 501, Node: "pve1", Name: "fleeting-removing"}, true)

	require.True(t, activeTaskQuery.Load())
	require.True(t, unlockCalled.Load())
	require.GreaterOrEqual(t, deleteCalls.Load(), int32(3))
	_, stillTracked := ig.getInstanceState(501)
	require.False(t, stillTracked)
}

func TestCollector_CollectInstance_SkipsUnlockWhenTaskActive(t *testing.T) {
	ctx := context.Background()

	var (
		unlockCalled    atomic.Bool
		activeTaskQuery atomic.Bool
	)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/502/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":502,"name":"fleeting-removing","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/502/config":
			if req.Method == http.MethodPost {
				unlockCalled.Store(true)
				_, _ = writer.Write([]byte(`{"data":null}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-removing","lock":"clone"}}`))
		case "/api2/json/nodes/pve1/tasks":
			activeTaskQuery.Store(true)
			_, _ = writer.Write([]byte(`{"data":[{"upid":"UPID:pve1:00001234:00005678:65000001:qmclone:502:root@pam:","status":""}]}`))
		case "/api2/json/nodes/pve1/qemu/502":
			_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000002:qmdestroy:502:root@pam:"}`))
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000002:qmdestroy:502:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"VM is locked (clone)"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	taskInterval := 1
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			ProxmoxTaskWaitInterval: &taskInterval,
		},
	}

	ig.collectInstanceWithRecovery(ctx, proxmox.ClusterResource{VMID: 502, Node: "pve1", Name: "fleeting-removing"}, true)
	require.True(t, activeTaskQuery.Load())
	require.False(t, unlockCalled.Load())
}

func TestCollector_CollectInstance_HandlesNonRootUnlockRejection(t *testing.T) {
	ctx := context.Background()

	var unlockCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/pve1/qemu/503/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":503,"name":"fleeting-removing","status":"stopped"}}`))
		case "/api2/json/nodes/pve1/qemu/503/config":
			if req.Method == http.MethodPost {
				unlockCalls.Add(1)
				writer.WriteHeader(http.StatusBadRequest)
				_, _ = writer.Write([]byte(`{"data":null,"errors":{"skiplock":"Only root may use this option."}}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":{"name":"fleeting-removing","lock":"clone"}}`))
		case "/api2/json/nodes/pve1/tasks":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/nodes/pve1/qemu/503":
			_, _ = writer.Write([]byte(`{"data":"UPID:pve1:00001234:00005678:65000003:qmdestroy:503:root@pam:"}`))
		case "/api2/json/nodes/pve1/tasks/UPID:pve1:00001234:00005678:65000003:qmdestroy:503:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"VM is locked (clone)"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	taskInterval := 1
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			ProxmoxTaskWaitInterval: &taskInterval,
		},
	}

	member := proxmox.ClusterResource{VMID: 503, Node: "pve1", Name: "fleeting-removing"}
	// First call hits threshold on recovered node, attempts unlock once, and records non-permitted.
	ig.collectInstanceWithRecovery(ctx, member, true)
	require.Equal(t, int32(1), unlockCalls.Load())

	// Second call must NOT spam unlock again.
	ig.collectInstanceWithRecovery(ctx, member, true)
	require.Equal(t, int32(1), unlockCalls.Load())
}

func TestCollector_OutOfPoolOrphans(t *testing.T) {
	ctx := context.Background()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if req.URL.Path == "/api2/json/cluster/status" {
			_, _ = writer.Write([]byte(`{"data":[]}`))
			return
		}
		if req.URL.Path == "/api2/json/cluster/resources" {
			_, _ = writer.Write([]byte(`{"data":[
				{"type":"qemu","vmid":44100,"node":"ci","name":"gitlab-fleeting-light-ci-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":44101,"node":"ci","name":"gitlab-fleeting-light-ci-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":44102,"node":"ci","name":"gitlab-fleeting-light-ci-running-44102","template":1,"status":"stopped"},
				{"type":"qemu","vmid":44103,"node":"ci","name":"foreign-vm","template":0,"status":"stopped"},
				{"type":"qemu","vmid":45100,"node":"ci","name":"gitlab-fleeting-light-ci-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":44104,"node":"ci","name":"gitlab-fleeting-light-ci-creating","template":0,"status":"stopped"}
			]}`))
			return
		}
		writer.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	minID := 44000
	maxID := 44999
	templateID := 29012
	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			TemplateID:              &templateID,
			VMIDMin:                 &minID,
			VMIDMax:                 &maxID,
			InstanceNameCreating:    "gitlab-fleeting-light-ci-creating",
			InstanceNameRunning:     "gitlab-fleeting-light-ci-running",
			InstanceNameRemoving:    "gitlab-fleeting-light-ci-removing",
			InstanceNameIncludeVMID: true,
			AllowedNodes:            []string{"ci"},
		},
	}

	// 44101 is actively deploying, 44104 is already in pool.
	ig.markActiveDeploy(44101)
	poolMembers := []proxmox.ClusterResource{
		{Type: "qemu", VMID: 44104, Node: "ci", Name: "gitlab-fleeting-light-ci-creating"},
	}

	start := time.Now()
	// First scan only records 44100.
	orphans := ig.collectOutOfPoolOrphans(ctx, poolMembers, nil, start)
	require.Empty(t, orphans)

	// Re-scan after grace period returns only 44100.
	orphans = ig.collectOutOfPoolOrphans(ctx, poolMembers, nil, start.Add(outOfPoolScanInterval))
	require.Len(t, orphans, 1)
	require.Equal(t, uint64(44100), orphans[0].VMID)

	state44100, ok := ig.getInstanceState(44100)
	require.True(t, ok)
	require.Equal(t, provider.StateDeleting, state44100)

	// On recovered node, out-of-pool orphan is returned immediately without waiting for grace period.
	orphans = ig.collectOutOfPoolOrphans(ctx, poolMembers, map[string]struct{}{"ci": {}}, start.Add(outOfPoolScanInterval+time.Second))
	require.Len(t, orphans, 1)
	require.Equal(t, uint64(44100), orphans[0].VMID)
}

func TestCollector_OutOfPoolOrphans_MultiNode(t *testing.T) {
	ctx := context.Background()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if req.URL.Path == "/api2/json/cluster/status" {
			_, _ = writer.Write([]byte(`{"data":[]}`))
			return
		}
		if req.URL.Path == "/api2/json/cluster/resources" {
			_, _ = writer.Write([]byte(`{"data":[
				{"type":"qemu","vmid":47010,"node":"optane","name":"gitlab-fleeting-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":41010,"node":"ci","name":"gitlab-fleeting-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":49001,"node":"optane","name":"gitlab-fleeting-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":29012,"node":"ci","name":"gitlab-fleeting-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":47011,"node":"ci","name":"gitlab-fleeting-creating","template":0,"status":"stopped"},
				{"type":"qemu","vmid":41011,"node":"epyc","name":"gitlab-fleeting-creating","template":0,"status":"stopped"}
			]}`))
			return
		}
		writer.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	tplOptane, tplCI := 49001, 29012
	optMin, optMax := 47000, 47999
	ciMin, ciMax := 41000, 41999

	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			InstanceNameCreating:    "gitlab-fleeting-creating",
			InstanceNameRunning:     "gitlab-fleeting-running",
			InstanceNameRemoving:    "gitlab-fleeting-removing",
			InstanceNameIncludeVMID: true,
			Nodes: []NodeConfig{
				{Name: "optane", Priority: 100, TemplateID: &tplOptane, VMIDMin: &optMin, VMIDMax: &optMax},
				{Name: "ci", Priority: 50, TemplateID: &tplCI, VMIDMin: &ciMin, VMIDMax: &ciMax},
			},
		},
	}

	orphans := ig.collectOutOfPoolOrphans(ctx, nil, map[string]struct{}{"optane": {}, "ci": {}}, time.Now())
	found := make(map[uint64]string, len(orphans))
	for _, orphan := range orphans {
		found[orphan.VMID] = orphan.Node
	}

	require.Equal(t, map[uint64]string{
		47010: "optane",
		41010: "ci",
	}, found)
}

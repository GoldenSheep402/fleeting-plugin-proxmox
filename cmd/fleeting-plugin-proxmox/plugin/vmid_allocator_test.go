package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luthermonson/go-proxmox"
	"github.com/stretchr/testify/require"
)

func TestVMIDErrorClassification(t *testing.T) {
	zfsErr := errors.New("proxmox task failed: exit_status='clone failed: zfs error: cannot create 'zhitai/vm-128-cloudinit': dataset already exists'")
	require.True(t, isDuplicateVMIDError(zfsErr))
	require.True(t, isOrphanVolumeConflictError(zfsErr))

	concurrentVMErr := errors.New("proxmox task failed: exit_status='VM 103 already exists on node 'epyc''")
	require.True(t, isDuplicateVMIDError(concurrentVMErr))
	require.False(t, isOrphanVolumeConflictError(concurrentVMErr))

	otherErr := errors.New("proxmox task failed: disk full")
	require.False(t, isDuplicateVMIDError(otherErr))
	require.False(t, isOrphanVolumeConflictError(otherErr))
}

func TestAllocateVMIDInRange_SkipsClusterUsedAndAdvancesRoundRobin(t *testing.T) {
	ctx := context.Background()
	var checkCalls []int
	var mu sync.Mutex

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/cluster/status":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/resources":
			// 41000 and 41002 are already used in cluster.
			_, _ = writer.Write([]byte(`{"data":[{"id":"qemu/41000","type":"qemu","vmid":41000},{"id":"qemu/41002","type":"qemu","vmid":41002}]}`))
		case "/api2/json/cluster/nextid":
			vmidStr := req.URL.Query().Get("vmid")
			id, err := strconv.Atoi(vmidStr)
			require.NoError(t, err)
			mu.Lock()
			checkCalls = append(checkCalls, id)
			mu.Unlock()
			if id == 41001 {
				// Pretend 41001 was created concurrently after /cluster/resources snapshot.
				writer.WriteHeader(http.StatusBadRequest)
				_, _ = writer.Write([]byte(`{"errors":{"vmid":"VM 41001 already exists"}}`))
				return
			}
			_, _ = writer.Write([]byte(fmt.Sprintf(`{"data":"%d"}`, id)))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := proxmox.NewClient(server.URL + "/api2/json")
	minID, maxID := 41000, 41005
	ig := InstanceGroup{
		proxmox:        client,
		vmidCursor:     41000,
		vmidCursorInit: true,
		Settings: Settings{
			VMIDMin: &minID,
			VMIDMax: &maxID,
		},
	}

	first, err := ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	// Skips 41000 (resources), 41001 (CheckID=false), 41002 (resources), selects 41003.
	require.Equal(t, 41003, first)

	second, err := ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 41004, second)

	// Releasing 41003 does not cause the next allocation to go backwards to 41003.
	ig.releaseReservedVMID(41003)
	third, err := ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 41005, third)

	// 41000 and 41002 were filtered out in-memory from /cluster/resources without calling CheckID.
	require.Equal(t, []int{41001, 41003, 41004, 41005}, checkCalls)
}

func TestAllocateVMIDInRange_QuarantineCooldownAndExhaustion(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/cluster/status":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/resources":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/nextid":
			vmidStr := req.URL.Query().Get("vmid")
			_, _ = writer.Write([]byte(fmt.Sprintf(`{"data":"%s"}`, vmidStr)))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := proxmox.NewClient(server.URL + "/api2/json")
	minID, maxID := 41000, 41002
	cooldownSec := 120
	quarantineSec := 1800

	ig := InstanceGroup{
		proxmox:        client,
		vmidCursor:     41000,
		vmidCursorInit: true,
		nowFunc:        func() time.Time { return now },
		Settings: Settings{
			VMIDMin:           &minID,
			VMIDMax:           &maxID,
			VMIDQuarantineTTL: &quarantineSec,
			VMIDCooldownTTL:   &cooldownSec,
		},
	}

	ig.quarantineVMID(41000, ig.vmidQuarantineTTL(), "dataset already exists")
	ig.markVMIDCooldown(41001)

	got, err := ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 41002, got)

	// 41000 quarantined, 41001 cooling, 41002 reserved => exhausted.
	_, err = ig.allocateVMID(ctx, nil)
	require.ErrorIs(t, err, ErrNoAvailableVMID)

	// Advance past cooldown (120s), 41001 becomes eligible again while 41000 remains quarantined.
	now = now.Add(121 * time.Second)
	got, err = ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 41001, got)

	// Advance past quarantine (1800s), 41000 becomes eligible again.
	now = now.Add(1800 * time.Second)
	got, err = ig.allocateVMID(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 41000, got)
}

func TestAllocateVMIDInRange_ConcurrentNoDuplicates(t *testing.T) {
	ctx := context.Background()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/cluster/status":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/resources":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/nextid":
			vmidStr := req.URL.Query().Get("vmid")
			_, _ = writer.Write([]byte(fmt.Sprintf(`{"data":"%s"}`, vmidStr)))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := proxmox.NewClient(server.URL + "/api2/json")
	minID, maxID := 42000, 42049
	ig := InstanceGroup{
		proxmox: client,
		Settings: Settings{
			VMIDMin: &minID,
			VMIDMax: &maxID,
		},
	}

	const workers = 20
	results := make(chan int, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, allocErr := ig.allocateVMID(ctx, nil)
			if allocErr != nil {
				errs <- allocErr
				return
			}
			results <- id
		}()
	}

	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	seen := make(map[int]struct{})
	for id := range results {
		require.GreaterOrEqual(t, id, minID)
		require.LessOrEqual(t, id, maxID)
		_, dup := seen[id]
		require.False(t, dup, "duplicate VMID allocated concurrently: %d", id)
		seen[id] = struct{}{}
	}
	require.Len(t, seen, workers)
}

func TestCloneTemplate_FallbackModeBreaksOutOfPoisonedNextIDLoop(t *testing.T) {
	ctx := context.Background()
	var clonedIDs []int
	var mu sync.Mutex
	var nextIDCalls atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/nodes/epyc/qemu/39003/status/current":
			_, _ = writer.Write([]byte(`{"data":{"vmid":39003,"name":"tpl","status":"stopped","template":1,"maxmem":2147483648}}`))
		case "/api2/json/nodes/epyc/qemu/39003/config":
			_, _ = writer.Write([]byte(`{"data":{"template":1,"memory":"2048"}}`))
		case "/api2/json/nodes/epyc/qemu/39003/feature":
			_, _ = writer.Write([]byte(`{"data":{"hasFeature":true,"nodes":["epyc"]}}`))
		case "/api2/json/nodes":
			_, _ = writer.Write([]byte(`{"data":[{"node":"epyc","status":"online","mem":2147483648,"maxmem":17179869184,"cpu":0.1}]}`))
		case "/api2/json/cluster/status":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/resources":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/nextid":
			vmidParam := req.URL.Query().Get("vmid")
			if vmidParam != "" {
				// Probe for 129+ succeeds.
				_, _ = writer.Write([]byte(fmt.Sprintf(`{"data":"%s"}`, vmidParam)))
				return
			}
			// Simulate PVE /cluster/nextid ALWAYS returning poisoned 128 because orphan dataset zhitai/vm-128-cloudinit exists!
			nextIDCalls.Add(1)
			_, _ = writer.Write([]byte(`{"data":"128"}`))
		case "/api2/json/nodes/epyc/qemu/39003/clone":
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(body, &payload))
			newID := int(payload["newid"].(float64))
			mu.Lock()
			clonedIDs = append(clonedIDs, newID)
			mu.Unlock()
			if newID == 128 {
				_, _ = writer.Write([]byte(`{"data":"UPID:epyc:00001234:00005678:65000001:qmclone:39003:root@pam:"}`))
				return
			}
			_, _ = writer.Write([]byte(`{"data":"UPID:epyc:00001234:00005678:65000002:qmclone:39003:root@pam:"}`))
		case "/api2/json/nodes/epyc/tasks/UPID:epyc:00001234:00005678:65000001:qmclone:39003:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"clone failed: zfs error: cannot create 'zhitai/vm-128-cloudinit': dataset already exists"}}`))
		case "/api2/json/nodes/epyc/tasks/UPID:epyc:00001234:00005678:65000002:qmclone:39003:root@pam:/status":
			_, _ = writer.Write([]byte(`{"data":{"status":"stopped","exitstatus":"OK"}}`))
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	client := proxmox.NewClient(server.URL + "/api2/json")
	template, err := (&proxmox.Node{}).New(client, "epyc").VirtualMachine(ctx, 39003)
	require.NoError(t, err)

	taskWaitInterval := 1
	ig := InstanceGroup{
		proxmox: client,
		Settings: Settings{
			Pool:                    "gitlab-runners",
			Storage:                 "zhitai",
			InstanceNameCreating:    DefaultInstanceNameCreating,
			ProxmoxTaskWaitInterval: &taskWaitInterval,
		},
	}

	var cloneMu sync.Mutex
	vmid, node, err := ig.cloneTemplate(ctx, template, &cloneMu)
	require.NoError(t, err)
	require.Equal(t, 129, vmid)
	require.Equal(t, "epyc", node)
	require.Equal(t, []int{128, 129}, clonedIDs)
	require.Equal(t, int32(2), nextIDCalls.Load())

	// Subsequent clone calls in the same process also skip quarantined 128 immediately.
	vmid2, _, err := ig.cloneTemplate(ctx, template, &cloneMu)
	require.NoError(t, err)
	require.Equal(t, 129, vmid2)
}

func TestAllocateVMIDForNode_PerNodeRangesAndCursors(t *testing.T) {
	ctx := context.Background()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch req.URL.Path {
		case "/api2/json/cluster/status":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/resources":
			_, _ = writer.Write([]byte(`{"data":[]}`))
		case "/api2/json/cluster/nextid":
			vmidParam := req.URL.Query().Get("vmid")
			_, _ = fmt.Fprintf(writer, `{"data":"%s"}`, vmidParam)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	tplOptane, tplCI := 49001, 29012
	optMin, optMax := 47000, 47002
	ciMin, ciMax := 41000, 41002

	ig := InstanceGroup{
		proxmox: proxmox.NewClient(server.URL + "/api2/json"),
		Settings: Settings{
			Nodes: []NodeConfig{
				{Name: "optane", TemplateID: &tplOptane, VMIDMin: &optMin, VMIDMax: &optMax},
				{Name: "ci", TemplateID: &tplCI, VMIDMin: &ciMin, VMIDMax: &ciMax},
			},
		},
	}

	optID1, err := ig.allocateVMIDForNode(ctx, "optane", nil)
	require.NoError(t, err)
	require.GreaterOrEqual(t, optID1, optMin)
	require.LessOrEqual(t, optID1, optMax)

	ciID1, err := ig.allocateVMIDForNode(ctx, "ci", nil)
	require.NoError(t, err)
	require.GreaterOrEqual(t, ciID1, ciMin)
	require.LessOrEqual(t, ciID1, ciMax)

	optID2, err := ig.allocateVMIDForNode(ctx, "optane", nil)
	require.NoError(t, err)
	require.NotEqual(t, optID1, optID2)
	require.GreaterOrEqual(t, optID2, optMin)
	require.LessOrEqual(t, optID2, optMax)

	ciID2, err := ig.allocateVMIDForNode(ctx, "ci", nil)
	require.NoError(t, err)
	require.NotEqual(t, ciID1, ciID2)
	require.GreaterOrEqual(t, ciID2, ciMin)
	require.LessOrEqual(t, ciID2, ciMax)

	ig.vmidMu.Lock()
	require.Contains(t, ig.vmidCursors, "optane")
	require.Contains(t, ig.vmidCursors, "ci")
	require.False(t, ig.vmidCursorInit)
	ig.vmidMu.Unlock()
}

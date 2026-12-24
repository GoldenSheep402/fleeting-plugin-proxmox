package plugin

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/luthermonson/go-proxmox"
)

const (
	transientVMIDQuarantineTTL = 60 * time.Second
	maxRangeCheckIDProbes      = 200
	defaultFallbackProbeLimit  = 500
)

// ErrNoAvailableVMID indicates all candidate VMIDs in the configured range are exhausted or quarantined.
var ErrNoAvailableVMID = errors.New("no available VMID in configured range")

func (ig *InstanceGroup) now() time.Time {
	if ig.nowFunc != nil {
		return ig.nowFunc()
	}

	return time.Now()
}

func (ig *InstanceGroup) vmidQuarantineTTL() time.Duration {
	if ig.Settings.VMIDQuarantineTTL != nil && *ig.Settings.VMIDQuarantineTTL > 0 {
		return time.Duration(*ig.Settings.VMIDQuarantineTTL) * time.Second
	}

	return time.Duration(DefaultVMIDQuarantineTTL) * time.Second
}

func (ig *InstanceGroup) vmidCooldownTTL() time.Duration {
	if ig.Settings.VMIDCooldownTTL != nil && *ig.Settings.VMIDCooldownTTL > 0 {
		return time.Duration(*ig.Settings.VMIDCooldownTTL) * time.Second
	}

	return time.Duration(DefaultVMIDCooldownTTL) * time.Second
}

func (ig *InstanceGroup) ensureVMIDMapsLocked() {
	if ig.reservedVMIDs == nil {
		ig.reservedVMIDs = make(map[int]struct{})
	}
	if ig.quarantinedVMIDs == nil {
		ig.quarantinedVMIDs = make(map[int]time.Time)
	}
	if ig.cooldownVMIDs == nil {
		ig.cooldownVMIDs = make(map[int]time.Time)
	}
}

func (ig *InstanceGroup) quarantineTTLForError(err error) time.Duration {
	if isOrphanVolumeConflictError(err) {
		return ig.vmidQuarantineTTL()
	}

	return transientVMIDQuarantineTTL
}

func (ig *InstanceGroup) quarantineVMID(vmid int, duration time.Duration, reason string) {
	if vmid < MinProxmoxVMID || duration <= 0 {
		return
	}

	until := ig.now().Add(duration)

	ig.vmidMu.Lock()
	ig.ensureVMIDMapsLocked()
	if existing, exists := ig.quarantinedVMIDs[vmid]; !exists || until.After(existing) {
		ig.quarantinedVMIDs[vmid] = until
	}
	ig.vmidMu.Unlock()

	ig.logWarn("quarantined VMID after conflict", "vmid", vmid, "quarantine_ttl", duration.String(), "reason", reason)
}

func (ig *InstanceGroup) markVMIDCooldown(vmid int) {
	if vmid < MinProxmoxVMID {
		return
	}

	ttl := ig.vmidCooldownTTL()
	if ttl <= 0 {
		return
	}

	until := ig.now().Add(ttl)

	ig.vmidMu.Lock()
	ig.ensureVMIDMapsLocked()
	ig.cooldownVMIDs[vmid] = until
	ig.vmidMu.Unlock()
}

func (ig *InstanceGroup) releaseReservedVMID(vmid int) {
	if vmid < MinProxmoxVMID {
		return
	}

	ig.vmidMu.Lock()
	if ig.reservedVMIDs != nil {
		delete(ig.reservedVMIDs, vmid)
	}
	ig.vmidMu.Unlock()
}

func (ig *InstanceGroup) isVMIDBlockedLocked(vmid int, now time.Time, exclude map[int]struct{}) bool {
	if _, excluded := exclude[vmid]; excluded {
		return true
	}

	if _, reserved := ig.reservedVMIDs[vmid]; reserved {
		return true
	}

	if until, quarantined := ig.quarantinedVMIDs[vmid]; quarantined {
		if now.Before(until) {
			return true
		}
		delete(ig.quarantinedVMIDs, vmid)
	}

	if until, cooling := ig.cooldownVMIDs[vmid]; cooling {
		if now.Before(until) {
			return true
		}
		delete(ig.cooldownVMIDs, vmid)
	}

	return false
}

func (ig *InstanceGroup) tryReserveVMID(vmid int, exclude map[int]struct{}) bool {
	ig.vmidMu.Lock()
	defer ig.vmidMu.Unlock()

	ig.ensureVMIDMapsLocked()
	if ig.isVMIDBlockedLocked(vmid, ig.now(), exclude) {
		return false
	}

	ig.reservedVMIDs[vmid] = struct{}{}

	return true
}

func (ig *InstanceGroup) allocateVMID(ctx context.Context, exclude map[int]struct{}) (int, error) {
	return ig.allocateVMIDForNode(ctx, "", exclude)
}

func (ig *InstanceGroup) allocateVMIDForNode(ctx context.Context, nodeName string, exclude map[int]struct{}) (int, error) {
	cluster, err := ig.getProxmoxCluster(ctx)
	if err != nil {
		return -1, err
	}

	if cfg, exists := ig.Settings.nodeConfig(nodeName); exists && cfg.VMIDMin != nil && cfg.VMIDMax != nil {
		return ig.allocateVMIDInRangeForKey(ctx, cluster, nodeName, *cfg.VMIDMin, *cfg.VMIDMax, exclude)
	}

	if ig.Settings.hasVMIDRange() {
		return ig.allocateVMIDInRangeForKey(ctx, cluster, "", *ig.Settings.VMIDMin, *ig.Settings.VMIDMax, exclude)
	}

	return ig.allocateVMIDFallback(ctx, cluster, exclude)
}

func (ig *InstanceGroup) allocateVMIDInRangeForKey(
	ctx context.Context,
	cluster *proxmox.Cluster,
	cursorKey string,
	minID, maxID int,
	exclude map[int]struct{},
) (int, error) {
	rangeSize := maxID - minID + 1

	clusterUsed := ig.fetchClusterUsedVMIDs(ctx, cluster)
	remaining := rangeSize
	probes := 0

	for remaining > 0 && probes < maxRangeCheckIDProbes {
		candidate, found := ig.nextRangeCandidateForKey(cursorKey, minID, maxID, &remaining, clusterUsed, exclude)
		if !found {
			break
		}

		probes++
		free, checkErr := ig.checkClusterVMIDFree(ctx, cluster, candidate)
		if checkErr != nil {
			if isDuplicateVMIDError(checkErr) {
				clusterUsed[candidate] = struct{}{}
				continue
			}

			return -1, checkErr
		}

		if !free {
			clusterUsed[candidate] = struct{}{}
			continue
		}

		if ig.tryReserveVMID(candidate, exclude) {
			return candidate, nil
		}
	}

	return -1, fmt.Errorf("%w [%d, %d]", ErrNoAvailableVMID, minID, maxID)
}

func (ig *InstanceGroup) nextRangeCandidateForKey(
	cursorKey string,
	minID, maxID int,
	remaining *int,
	clusterUsed map[int]struct{},
	exclude map[int]struct{},
) (int, bool) {
	rangeSize := maxID - minID + 1
	now := ig.now()

	ig.vmidMu.Lock()
	defer ig.vmidMu.Unlock()

	ig.ensureVMIDMapsLocked()

	cursor := ig.getOrInitCursorLocked(cursorKey, minID, maxID, rangeSize)

	for *remaining > 0 {
		candidate := cursor
		cursor = advanceCursorInRange(candidate, minID, maxID)
		ig.setCursorLocked(cursorKey, cursor)
		*remaining--

		if _, used := clusterUsed[candidate]; used {
			continue
		}
		if ig.isVMIDBlockedLocked(candidate, now, exclude) {
			continue
		}

		return candidate, true
	}

	return 0, false
}

func (ig *InstanceGroup) getOrInitCursorLocked(cursorKey string, minID, maxID, rangeSize int) int {
	if cursorKey == "" {
		if !ig.vmidCursorInit || ig.vmidCursor < minID || ig.vmidCursor > maxID {
			ig.vmidCursor = minID + cryptoRandIntN(rangeSize)
			ig.vmidCursorInit = true
		}

		return ig.vmidCursor
	}

	if ig.vmidCursors == nil {
		ig.vmidCursors = make(map[string]int)
	}

	cursor, exists := ig.vmidCursors[cursorKey]
	if !exists || cursor < minID || cursor > maxID {
		cursor = minID + cryptoRandIntN(rangeSize)
		ig.vmidCursors[cursorKey] = cursor
	}

	return cursor
}

func (ig *InstanceGroup) setCursorLocked(cursorKey string, cursor int) {
	if cursorKey == "" {
		ig.vmidCursor = cursor
		return
	}

	if ig.vmidCursors == nil {
		ig.vmidCursors = make(map[string]int)
	}

	ig.vmidCursors[cursorKey] = cursor
}

func (ig *InstanceGroup) allocateVMIDFallback(ctx context.Context, cluster *proxmox.Cluster, exclude map[int]struct{}) (int, error) {
	nextID, err := ig.nextClusterVMID(ctx, cluster)
	if err != nil {
		return -1, fmt.Errorf("failed to query next cluster VMID: %w", err)
	}

	if ig.tryReserveVMID(nextID, exclude) {
		return nextID, nil
	}

	ig.logWarn("cluster nextid returned blocked or quarantined VMID, probing for clean VMID", "blocked_vmid", nextID)

	clusterUsed := ig.fetchClusterUsedVMIDs(ctx, cluster)
	startID := maxProbeStart(nextID, exclude)

	for offset := 0; offset < defaultFallbackProbeLimit; offset++ {
		candidate := startID + offset
		if candidate > MaxProxmoxVMID {
			break
		}

		if _, used := clusterUsed[candidate]; used {
			continue
		}

		if !ig.isCandidateLocallyAvailable(candidate, exclude) {
			continue
		}

		free, checkErr := ig.checkClusterVMIDFree(ctx, cluster, candidate)
		if checkErr != nil {
			if isDuplicateVMIDError(checkErr) {
				clusterUsed[candidate] = struct{}{}
				continue
			}

			return -1, checkErr
		}

		if !free {
			clusterUsed[candidate] = struct{}{}
			continue
		}

		if ig.tryReserveVMID(candidate, exclude) {
			return candidate, nil
		}
	}

	return -1, fmt.Errorf("%w: fallback probe exhausted starting at %d", ErrNoAvailableVMID, startID)
}

func (ig *InstanceGroup) isCandidateLocallyAvailable(vmid int, exclude map[int]struct{}) bool {
	ig.vmidMu.Lock()
	defer ig.vmidMu.Unlock()

	ig.ensureVMIDMapsLocked()

	return !ig.isVMIDBlockedLocked(vmid, ig.now(), exclude)
}

func (ig *InstanceGroup) fetchClusterUsedVMIDs(ctx context.Context, cluster *proxmox.Cluster) map[int]struct{} {
	used := make(map[int]struct{})

	resources, err := cluster.Resources(ctx, "vm")
	if err != nil {
		ig.logDebug("failed to list cluster VM resources for VMID filtering, falling back to CheckID", "err", err)
		return used
	}

	for _, res := range resources {
		if res.VMID > 0 {
			used[int(res.VMID)] = struct{}{}
		}
	}

	return used
}

func (ig *InstanceGroup) withClusterFailover(ctx context.Context, cluster *proxmox.Cluster, op func(*proxmox.Cluster) error) error {
	targetCluster := cluster
	retried := false

	return ig.withFailover(ctx, func(client *proxmox.Client) error {
		if retried && client != nil {
			rebound, err := client.Cluster(ctx)
			if err != nil {
				return err
			}
			targetCluster = rebound
		}
		retried = true

		return op(targetCluster)
	})
}

func (ig *InstanceGroup) nextClusterVMID(ctx context.Context, cluster *proxmox.Cluster) (int, error) {
	var nextID int

	err := ig.withClusterFailover(ctx, cluster, func(cl *proxmox.Cluster) error {
		var callErr error
		nextID, callErr = cl.NextID(ctx)
		return callErr
	})

	return nextID, err
}

func (ig *InstanceGroup) checkClusterVMIDFree(ctx context.Context, cluster *proxmox.Cluster, vmid int) (bool, error) {
	var free bool

	err := ig.withClusterFailover(ctx, cluster, func(cl *proxmox.Cluster) error {
		var callErr error
		free, callErr = cl.CheckID(ctx, vmid)
		return callErr
	})

	return free, err
}

func advanceCursorInRange(current, minID, maxID int) int {
	if current >= maxID {
		return minID
	}

	return current + 1
}

func maxProbeStart(nextID int, exclude map[int]struct{}) int {
	highest := nextID
	for id := range exclude {
		if id > highest {
			highest = id
		}
	}

	if highest < MinProxmoxVMID {
		return MinProxmoxVMID
	}

	return highest + 1
}

func cryptoRandIntN(upperBound int) int {
	if upperBound <= 1 {
		return 0
	}

	val, err := rand.Int(rand.Reader, big.NewInt(int64(upperBound)))
	if err != nil {
		return 0
	}

	return int(val.Int64())
}

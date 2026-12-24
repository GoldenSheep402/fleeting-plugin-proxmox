package plugin

import (
	"context"
	"sync"
	"time"

	"github.com/luthermonson/go-proxmox"
	"gitlab.com/gitlab-org/fleeting/fleeting/provider"
)

const (
	collectionInterval         = 1 * time.Minute
	collectionTimeout          = 5 * time.Minute
	collectionWaitAfterTrigger = 2 * time.Second
	stoppedCreatingGracePeriod = 60 * time.Second
	outOfPoolScanInterval      = 5 * time.Minute
	outOfPoolGracePeriod       = 60 * time.Second
	staleLockUnlockThreshold   = 2
	lockRetryAttempts          = 2
	lockRetryBaseDelay         = 500 * time.Millisecond
)

func (ig *InstanceGroup) startRemovedInstanceCollector() {
	ig.collectorWaitGroup.Add(1)

	go func() {
		defer ig.collectorWaitGroup.Done()
		ig.runRemovedInstanceCollector()
	}()
}

func (ig *InstanceGroup) runRemovedInstanceCollector() {
	baseCtx := ig.lifecycleContext()
	ig.collectRemovedInstances()

	for {
		intervalTimer := time.NewTimer(collectionInterval)
		select {
		case <-baseCtx.Done():
			intervalTimer.Stop()
			return
		case <-ig.collectorShutdownTrigger:
			intervalTimer.Stop()
			return
		case <-intervalTimer.C:
			ig.collectRemovedInstances()
		case <-ig.instanceCollectionTrigger:
			intervalTimer.Stop()
			ig.drainInstanceCollectionTriggerChannel()

			waitTimer := time.NewTimer(collectionWaitAfterTrigger)
			select {
			case <-baseCtx.Done():
				waitTimer.Stop()
				return
			case <-ig.collectorShutdownTrigger:
				waitTimer.Stop()
				return
			case <-waitTimer.C:
			}

			ig.collectRemovedInstances()
		}
	}
}

func (ig *InstanceGroup) collectRemovedInstances() {
	baseCtx := ig.lifecycleContext()
	if baseCtx.Err() != nil {
		return
	}

	timeout := ig.taskWaitTimeout()
	if timeout < collectionTimeout {
		timeout = collectionTimeout
	}

	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	pool, err := ig.getProxmoxPool(ctx)
	if err != nil {
		ig.logError("collector failed to list instances", "err", err)
		return
	}

	now := ig.now()
	recoveredNodes := ig.detectRecoveredNodes(ctx)
	ig.reapRecoveredNodeInstances(ctx, pool.Members, recoveredNodes)
	ig.reapOrphanedCreatingInstances(ctx, pool.Members, now)
	ig.reapStoppedRunningInstances(ctx, pool.Members)

	var wg sync.WaitGroup
	defer wg.Wait()

	toCollect := make([]proxmox.ClusterResource, 0, len(pool.Members))
	for _, member := range pool.Members {
		if !ig.isProxmoxResourceAnInstance(member) {
			continue
		}

		if !ig.isInstanceDeleting(member) {
			continue
		}

		toCollect = append(toCollect, member)
	}

	outOfPoolOrphans := ig.collectOutOfPoolOrphans(ctx, pool.Members, recoveredNodes, now)
	toCollect = append(toCollect, outOfPoolOrphans...)

	for _, member := range toCollect {
		if !ig.tryStartCollecting(member.VMID) {
			continue
		}

		ig.logInfo("collector found instance to remove", "vmid", member.VMID, "name", member.Name)

		_, nodeRecovered := recoveredNodes[member.Node]

		wg.Add(1)

		go func(resource proxmox.ClusterResource, recovered bool) {
			defer wg.Done()
			defer ig.finishCollecting(resource.VMID)
			ig.collectInstanceWithRecovery(ctx, resource, recovered)
		}(member, nodeRecovered)
	}
}

func (ig *InstanceGroup) detectRecoveredNodes(ctx context.Context) map[string]struct{} {
	if ig.currentClient() == nil {
		return nil
	}

	nodes, err := ig.getProxmoxNodes(ctx)
	if err != nil {
		ig.logDebug("skipping node reboot detection due to node listing error", "err", err)
		return nil
	}

	return ig.updateNodeStatesAndDetectRecoveries(nodes)
}

func (ig *InstanceGroup) updateNodeStatesAndDetectRecoveries(nodes proxmox.NodeStatuses) map[string]struct{} {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.nodeStates == nil {
		ig.nodeStates = make(map[string]trackedNodeState)
	}

	var recovered map[string]struct{}

	for _, node := range nodes {
		if node == nil || node.Node == "" {
			continue
		}

		prev, seen := ig.nodeStates[node.Node]
		if seen && isNodeRecovered(prev, node) {
			if recovered == nil {
				recovered = make(map[string]struct{})
			}

			recovered[node.Node] = struct{}{}
			ig.logWarn(
				"detected proxmox node recovery or reboot, scheduling orphan cleanup",
				"node", node.Node,
				"prev_status", prev.status,
				"prev_uptime", prev.uptime,
				"uptime", node.Uptime,
			)
		}

		nextState := trackedNodeState{
			status: node.Status,
			uptime: prev.uptime,
		}
		if node.Status == "online" {
			nextState.uptime = node.Uptime
		}

		ig.nodeStates[node.Node] = nextState
	}

	return recovered
}

func isNodeRecovered(prev trackedNodeState, node *proxmox.NodeStatus) bool {
	if node.Status != "online" {
		return false
	}

	if prev.status != "online" {
		return true
	}

	return prev.uptime > 0 && node.Uptime > 0 && node.Uptime < prev.uptime
}

func (ig *InstanceGroup) reapRecoveredNodeInstances(ctx context.Context, members []proxmox.ClusterResource, recoveredNodes map[string]struct{}) {
	if len(recoveredNodes) == 0 {
		return
	}

	var toMark []*proxmox.ClusterResource

	for _, member := range members {
		if !ig.isProxmoxResourceAnInstance(member) {
			continue
		}

		if _, recovered := recoveredNodes[member.Node]; !recovered {
			continue
		}

		if ig.isActiveDeploy(member.VMID) || ig.isInstanceDeleting(member) {
			continue
		}

		if member.Name != "" && !ig.ownsInstanceName(member.Name, member.VMID) {
			continue
		}

		if !ig.isInstanceCreating(member) && member.Status != proxmox.StatusVirtualMachineStopped {
			continue
		}

		ig.logWarn("node recovered, immediately marking orphaned instance for removal", "vmid", member.VMID, "node", member.Node, "name", member.Name, "status", member.Status)
		memberCopy := member
		toMark = append(toMark, &memberCopy)
	}

	if len(toMark) == 0 {
		return
	}

	if err := ig.markInstancesForRemoval(ctx, toMark...); err != nil {
		ig.logError("failed to mark recovered-node orphaned instances for removal", "err", err)
	}
}

func (ig *InstanceGroup) reapStoppedRunningInstances(ctx context.Context, members []proxmox.ClusterResource) {
	for _, member := range members {
		if !ig.isProxmoxResourceAnInstance(member) || member.Status != proxmox.StatusVirtualMachineStopped {
			continue
		}

		if ig.isActiveDeploy(member.VMID) || ig.isInstanceDeleting(member) || ig.isInstanceCreating(member) {
			continue
		}

		if member.Name != "" && !ig.ownsInstanceName(member.Name, member.VMID) {
			continue
		}

		if !ig.isInstanceMarkedRunning(member) {
			continue
		}

		ig.handleUnexpectedlyStoppedInstance(ctx, member)
	}
}

func (ig *InstanceGroup) isInstanceMarkedRunning(member proxmox.ClusterResource) bool {
	if state, found := ig.getInstanceState(member.VMID); found {
		return state == provider.StateRunning
	}

	state, found := ig.matchInstanceStateByName(member)

	return found && state == provider.StateRunning
}

func (ig *InstanceGroup) hasConfiguredInstanceNames() bool {
	return ig.Settings.InstanceNameCreating != "" ||
		ig.Settings.InstanceNameRunning != "" ||
		ig.Settings.InstanceNameRemoving != ""
}

func (ig *InstanceGroup) shouldScanOutOfPool(now time.Time, recoveredNodes map[string]struct{}) bool {
	if !ig.Settings.hasVMIDRange() || !ig.hasConfiguredInstanceNames() || ig.currentClient() == nil {
		return false
	}

	if len(recoveredNodes) > 0 {
		return true
	}

	ig.stateMu.RLock()
	lastScan := ig.lastOutOfPoolScan
	ig.stateMu.RUnlock()

	return lastScan.IsZero() || now.Sub(lastScan) >= outOfPoolScanInterval
}

func (ig *InstanceGroup) collectOutOfPoolOrphans(
	ctx context.Context,
	poolMembers []proxmox.ClusterResource,
	recoveredNodes map[string]struct{},
	now time.Time,
) []proxmox.ClusterResource {
	if !ig.shouldScanOutOfPool(now, recoveredNodes) {
		return nil
	}

	resources, err := ig.getClusterVMResources(ctx)
	if err != nil {
		ig.logDebug("skipping out-of-pool orphan scan due to cluster resource error", "err", err)
		return nil
	}

	ig.stateMu.Lock()
	ig.lastOutOfPoolScan = now
	ig.stateMu.Unlock()

	inPool := make(map[uint64]struct{}, len(poolMembers))
	for _, member := range poolMembers {
		inPool[member.VMID] = struct{}{}
	}

	candidates := make(map[uint64]proxmox.ClusterResource)
	for _, resource := range resources {
		if resource == nil || !ig.isEligibleOutOfPoolOrphan(*resource, inPool) {
			continue
		}

		candidates[resource.VMID] = *resource
	}

	ready := ig.collectTimedOutOutOfPoolOrphans(candidates, recoveredNodes, now)
	for _, orphan := range ready {
		ig.logWarn("found out-of-pool orphaned instance in managed VMID range, scheduling removal", "vmid", orphan.VMID, "node", orphan.Node, "name", orphan.Name)
		ig.setInstanceState(orphan.VMID, provider.StateDeleting)
	}

	return ready
}

func (ig *InstanceGroup) isEligibleOutOfPoolOrphan(resource proxmox.ClusterResource, inPool map[uint64]struct{}) bool {
	if resource.Type != "qemu" || resource.Template != 0 {
		return false
	}

	if ig.Settings.TemplateID != nil && resource.VMID == uint64(*ig.Settings.TemplateID) {
		return false
	}

	if _, exists := inPool[resource.VMID]; exists {
		return false
	}

	vmid := int(resource.VMID)
	if vmid < *ig.Settings.VMIDMin || vmid > *ig.Settings.VMIDMax {
		return false
	}

	if resource.Name == "" || !ig.ownsInstanceName(resource.Name, resource.VMID) {
		return false
	}

	if ig.isActiveDeploy(resource.VMID) {
		return false
	}

	return isNodeAllowed(resource.Node, ig.Settings.AllowedNodes, ig.Settings.ExcludedNodes)
}

func (ig *InstanceGroup) collectTimedOutOutOfPoolOrphans(
	candidates map[uint64]proxmox.ClusterResource,
	recoveredNodes map[string]struct{},
	now time.Time,
) []proxmox.ClusterResource {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.staleOutOfPoolSeen == nil {
		ig.staleOutOfPoolSeen = make(map[uint64]time.Time)
	}

	for vmid := range ig.staleOutOfPoolSeen {
		if _, exists := candidates[vmid]; !exists {
			delete(ig.staleOutOfPoolSeen, vmid)
		}
	}

	var ready []proxmox.ClusterResource

	for vmid, resource := range candidates {
		if _, recovered := recoveredNodes[resource.Node]; recovered {
			delete(ig.staleOutOfPoolSeen, vmid)
			ready = append(ready, resource)
			continue
		}

		firstSeen, tracked := ig.staleOutOfPoolSeen[vmid]
		if !tracked {
			ig.staleOutOfPoolSeen[vmid] = now
			continue
		}

		if now.Sub(firstSeen) >= outOfPoolGracePeriod {
			delete(ig.staleOutOfPoolSeen, vmid)
			ready = append(ready, resource)
		}
	}

	return ready
}

func (ig *InstanceGroup) reapOrphanedCreatingInstances(ctx context.Context, members []proxmox.ClusterResource, now time.Time) {
	staleTimeout := ig.staleCreatingTimeout()
	if staleTimeout <= 0 {
		return
	}

	creatingVMIDs := make(map[uint64]proxmox.ClusterResource)
	for _, member := range members {
		if !ig.isProxmoxResourceAnInstance(member) {
			continue
		}

		if ig.isInstanceCreating(member) && !ig.isActiveDeploy(member.VMID) {
			creatingVMIDs[member.VMID] = member
		}
	}

	toMark := ig.collectTimedOutCreatingMembers(creatingVMIDs, now, staleTimeout)
	if len(toMark) == 0 {
		return
	}

	for _, member := range toMark {
		ig.logWarn("found orphaned creating instance past timeout, marking for removal", "vmid", member.VMID, "node", member.Node, "timeout", staleTimeout)
	}

	if err := ig.markInstancesForRemoval(ctx, toMark...); err != nil {
		ig.logError("failed to mark orphaned creating instances for removal", "err", err)
	}
}

func (ig *InstanceGroup) collectTimedOutCreatingMembers(
	creatingVMIDs map[uint64]proxmox.ClusterResource,
	now time.Time,
	staleTimeout time.Duration,
) []*proxmox.ClusterResource {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.staleCreatingSeen == nil {
		ig.staleCreatingSeen = make(map[uint64]time.Time)
	}

	for vmid := range ig.staleCreatingSeen {
		if _, exists := creatingVMIDs[vmid]; !exists {
			delete(ig.staleCreatingSeen, vmid)
		}
	}

	var timedOut []*proxmox.ClusterResource

	for vmid, member := range creatingVMIDs {
		firstSeen, tracked := ig.staleCreatingSeen[vmid]
		if !tracked {
			ig.staleCreatingSeen[vmid] = now
			continue
		}

		effectiveTimeout := staleTimeout
		if member.Status == proxmox.StatusVirtualMachineStopped && effectiveTimeout > stoppedCreatingGracePeriod {
			effectiveTimeout = stoppedCreatingGracePeriod
		}

		if now.Sub(firstSeen) >= effectiveTimeout {
			memberCopy := member
			timedOut = append(timedOut, &memberCopy)
			delete(ig.staleCreatingSeen, vmid)
		}
	}

	return timedOut
}

func (ig *InstanceGroup) collectInstance(ctx context.Context, member proxmox.ClusterResource) {
	ig.collectInstanceWithRecovery(ctx, member, false)
}

func (ig *InstanceGroup) collectInstanceWithRecovery(ctx context.Context, member proxmox.ClusterResource, nodeRecovered bool) {
	vm, err := ig.getProxmoxVMOnNode(ctx, int(member.VMID), member.Node)
	if err != nil {
		if isVMNotFoundError(err) || proxmox.IsNotAuthorized(err) {
			ig.deleteInstanceState(member.VMID)
			ig.logInfo("collector instance already removed", "vmid", member.VMID, "node", member.Node)

			return
		}

		ig.logError("collector failed to fetch instance info", "vmid", member.VMID, "err", err)

		return
	}

	if vm.Name != "" && !ig.ownsInstanceName(vm.Name, member.VMID) {
		ig.logWarn("collector skipping recycled VMID owned by foreign name", "vmid", member.VMID, "name", vm.Name)
		ig.deleteInstanceState(member.VMID)

		return
	}

	if vm.Status != proxmox.StatusVirtualMachineStopped {
		if !ig.stopVMWithRecovery(ctx, vm, member.VMID, nodeRecovered) {
			return
		}
	}

	ig.deleteVMWithRecovery(ctx, vm, member.VMID, nodeRecovered)
}

func (ig *InstanceGroup) stopVMWithRecovery(ctx context.Context, vm *proxmox.VirtualMachine, vmid uint64, nodeRecovered bool) bool {
	stopFn := func() error {
		return retryOnProxmoxLock(ctx, lockRetryAttempts, lockRetryBaseDelay, func() error {
			task, stopErr := vm.Stop(ctx)
			if stopErr != nil {
				return stopErr
			}

			return waitForProxmoxTask(ctx, task, ig.taskWaitInterval(), ig.taskWaitTimeout())
		})
	}

	err := stopFn()
	if err != nil && isProxmoxLockError(err) && ig.shouldAttemptStaleUnlock(vmid, nodeRecovered) {
		if ig.tryClearStaleLock(ctx, vm, vmid) {
			err = stopFn()
		}
	}

	if err == nil {
		return true
	}

	if isVMNotFoundError(err) || proxmox.IsNotAuthorized(err) {
		ig.deleteInstanceState(vmid)
	}

	ig.logCollectError("stop", vmid, err)

	return false
}

func (ig *InstanceGroup) deleteVMWithRecovery(ctx context.Context, vm *proxmox.VirtualMachine, vmid uint64, nodeRecovered bool) {
	deleteFn := func() error {
		return retryOnProxmoxLock(ctx, lockRetryAttempts, lockRetryBaseDelay, func() error {
			task, delErr := vm.Delete(ctx, &proxmox.VirtualMachineDeleteOptions{
				DestroyUnreferencedDisks: true,
				Purge:                    true,
			})
			if delErr != nil {
				return delErr
			}

			return waitForProxmoxTask(ctx, task, ig.taskWaitInterval(), ig.taskWaitTimeout())
		})
	}

	err := deleteFn()
	if err != nil && isProxmoxLockError(err) && ig.shouldAttemptStaleUnlock(vmid, nodeRecovered) {
		if ig.tryClearStaleLock(ctx, vm, vmid) {
			err = deleteFn()
		}
	}

	if err == nil {
		ig.deleteInstanceState(vmid)
		ig.markVMIDCooldown(int(vmid))
		return
	}

	if isVMNotFoundError(err) || proxmox.IsNotAuthorized(err) {
		ig.deleteInstanceState(vmid)
	}

	ig.logCollectError("delete", vmid, err)
}

func (ig *InstanceGroup) shouldAttemptStaleUnlock(vmid uint64, nodeRecovered bool) bool {
	if ig.isActiveDeploy(vmid) {
		return false
	}

	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.lockFailureCounts == nil {
		ig.lockFailureCounts = make(map[uint64]int)
	}

	ig.lockFailureCounts[vmid]++
	failures := ig.lockFailureCounts[vmid]

	if _, denied := ig.unlockNotPermitted[vmid]; denied {
		return false
	}

	return nodeRecovered || failures >= staleLockUnlockThreshold
}

func (ig *InstanceGroup) tryClearStaleLock(ctx context.Context, vm *proxmox.VirtualMachine, vmid uint64) bool {
	hasActive, err := ig.hasActiveProxmoxTaskForVM(ctx, vm.Node, int(vm.VMID))
	if err != nil {
		ig.logDebug("skipping stale lock removal because active task check failed", "vmid", vmid, "node", vm.Node, "err", err)
		return false
	}

	if hasActive {
		ig.logDebug("skipping stale lock removal because active task exists for VM", "vmid", vmid, "node", vm.Node)
		return false
	}

	if unlockErr := ig.unlockStaleVM(ctx, vm); unlockErr != nil {
		if isUnlockNotPermittedError(unlockErr) {
			ig.markUnlockNotPermitted(vmid)
			ig.logWarn("cannot auto-unlock stale VM lock without root@pam; run 'qm unlock' on node", "vmid", vmid, "node", vm.Node, "err", unlockErr)
			return false
		}

		ig.logWarn("failed to clear stale proxmox lock on deleting instance", "vmid", vmid, "node", vm.Node, "err", unlockErr)
		return false
	}

	ig.clearLockFailureCount(vmid)
	ig.logWarn("cleared stale proxmox lock on deleting instance", "vmid", vmid, "node", vm.Node)

	return true
}

func (ig *InstanceGroup) markUnlockNotPermitted(vmid uint64) {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.unlockNotPermitted == nil {
		ig.unlockNotPermitted = make(map[uint64]struct{})
	}

	ig.unlockNotPermitted[vmid] = struct{}{}
}

func (ig *InstanceGroup) clearLockFailureCount(vmid uint64) {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.lockFailureCounts != nil {
		delete(ig.lockFailureCounts, vmid)
	}
}

func (ig *InstanceGroup) logCollectError(action string, vmid uint64, err error) {
	if isVMNotFoundError(err) {
		ig.logInfo("collector instance already absent during "+action, "vmid", vmid)
		return
	}

	if isProxmoxLockError(err) {
		ig.logWarn("collector deferred "+action+" due to proxmox lock", "vmid", vmid, "err", err)
		return
	}

	ig.logError("collector failed to "+action+" instance", "vmid", vmid, "err", err)
}

func (ig *InstanceGroup) tryStartCollecting(vmid uint64) bool {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	if ig.collectingInstances == nil {
		ig.collectingInstances = make(map[uint64]struct{})
	}

	if _, exists := ig.collectingInstances[vmid]; exists {
		return false
	}

	ig.collectingInstances[vmid] = struct{}{}

	return true
}

func (ig *InstanceGroup) finishCollecting(vmid uint64) {
	ig.stateMu.Lock()
	defer ig.stateMu.Unlock()

	delete(ig.collectingInstances, vmid)
}

func (ig *InstanceGroup) drainInstanceCollectionTriggerChannel() {
	for {
		select {
		case <-ig.instanceCollectionTrigger:
			// NOOP
		default:
			return
		}
	}
}

package plugin

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrRequiredSettingMissing  = errors.New("required setting is missing")
	ErrSettingInvalidParameter = errors.New("setting has invalid parameter")
)

// Available network protocols to look for when discovering instance's IP address.
type NetworkProtocol = string

const (
	// Tries to find one internal and one external IPv4 address.
	NetworkProtocolIPv4 NetworkProtocol = "ipv4"

	// Tries to find one internal (ULA) and one global (GUA) IPv6 address.
	NetworkProtocolIPv6 NetworkProtocol = "ipv6"

	// Will prioritize IPv6 but return IPv4 if there is no IPv6.
	NetworkProtocolAny NetworkProtocol = "any"
)

// Available scheduling strategies for multi-node placement.
type SchedulingStrategy = string

const (
	// Selects the least loaded eligible node.
	SchedulingStrategyBalanced SchedulingStrategy = "balanced"

	// Fills higher-priority eligible nodes first before overflowing to lower tiers.
	SchedulingStrategyPriority SchedulingStrategy = "priority"
)

// NodeConfig defines per-node scheduling, template, quota, and VMID range overrides.
type NodeConfig struct {
	Name            string   `json:"name"`
	Priority        int      `json:"priority,omitempty"`
	TemplateID      *int     `json:"template_id,omitempty"`
	Storage         string   `json:"storage,omitempty"`
	CloneBWLimit    *uint64  `json:"clone_bwlimit,omitempty"`
	MaxInstances    *int     `json:"max_instances,omitempty"`
	MinIdle         *int     `json:"min_idle,omitempty"`
	VMCores         *int     `json:"vm_cores,omitempty"`
	VMMemory        *int     `json:"vm_memory,omitempty"`
	NodeMaxMemRatio *float64 `json:"node_max_mem_ratio,omitempty"`
	NodeMaxCPURatio *float64 `json:"node_max_cpu_ratio,omitempty"`
	VMIDMin         *int     `json:"vmid_min,omitempty"`
	VMIDMax         *int     `json:"vmid_max,omitempty"`
}

// Default values for plugin settings.
const (
	DefaultInstanceNetworkInterface = "ens18"
	DefaultInstanceNetworkProtocol  = NetworkProtocolIPv4

	DefaultInstanceNameCreating = "fleeting-creating"
	DefaultInstanceNameRunning  = "fleeting-running"
	DefaultInstanceNameRemoving = "fleeting-removing"

	DefaultProxmoxTaskWaitInterval   = 1
	DefaultProxmoxTaskWaitTimeout    = 300
	DefaultProxmoxAgentStartTimeout  = 120
	DefaultProxmoxHTTPTimeout        = 30
	DefaultMaxConcurrentClones       = 1
	DefaultStaleCreatingTimeout      = 600
	DefaultNetworkInterfaceAutoValue = "auto"

	MinProxmoxVMID           = 100
	MaxProxmoxVMID           = 999999999
	DefaultVMIDQuarantineTTL = 1800
	DefaultVMIDCooldownTTL   = 120
)

// Settings holds the configuration for the Proxmox fleeting plugin.
type Settings struct {
	// Proxmox VE URL.
	URL string `json:"url"`

	// Optional list of Proxmox VE URLs for API failover (used alongside URL if both are set).
	URLs []string `json:"urls,omitempty"`

	// If true then TLS certificate verification is disabled.
	InsecureSkipTLSVerify bool `json:"insecure_skip_tls_verify"`

	// Optional path to PEM-encoded CA certificate bundle for verifying Proxmox TLS certificates.
	CACertPath string `json:"ca_cert_path,omitempty"`

	// Path to Proxmox VE credentials file.
	CredentialsFilePath string `json:"credentials_file_path"`

	// Name of the Proxmox VE pool to use.
	Pool string `json:"pool"`

	// Name of the Proxmox VE storage to use.
	Storage string `json:"storage"`

	// ID of the Proxmox VE VM to create instances from.
	TemplateID *int `json:"template_id,omitempty"`

	// Maximum instances than can be deployed.
	MaxInstances *int `json:"max_instances,omitempty"`

	// Maximum concurrent clone tasks allowed at a time.
	MaxConcurrentClones *int `json:"max_concurrent_clones,omitempty"`

	// Optional clone disk bandwidth limit in KiB/s.
	CloneBWLimit *uint64 `json:"clone_bwlimit,omitempty"`

	// Optional allowlist of Proxmox cluster node names eligible for instance placement.
	AllowedNodes []string `json:"allowed_nodes,omitempty"`

	// Optional denylist of Proxmox cluster node names excluded from instance placement.
	ExcludedNodes []string `json:"excluded_nodes,omitempty"`

	// Optional hard upper bound for node memory utilization ratio (0, 1] during scheduling.
	NodeMaxMemRatio *float64 `json:"node_max_mem_ratio,omitempty"`

	// Optional hard upper bound for node CPU utilization ratio (0, 1] during scheduling.
	NodeMaxCPURatio *float64 `json:"node_max_cpu_ratio,omitempty"`

	// Optional CPU cores override applied to cloned VMs before boot.
	VMCores *int `json:"vm_cores,omitempty"`

	// Optional memory size override in MiB applied to cloned VMs before boot.
	VMMemory *int `json:"vm_memory,omitempty"`

	// Network interface to read instance's IP address from ("auto" or comma-separated fallback list supported).
	InstanceNetworkInterface string `json:"instance_network_interface"`

	// Network protocol to look for when discovering instance's IP address.
	InstanceNetworkProtocol NetworkProtocol `json:"instance_network_protocol"`

	// Name to set for instances during creation.
	InstanceNameCreating string `json:"instance_name_creating"`

	// Name to set for running instances.
	InstanceNameRunning string `json:"instance_name_running"`

	// Name to set for instances during removal.
	InstanceNameRemoving string `json:"instance_name_removing"`

	// If true, append "-<vmid>" to instance names so each VM has a unique name in Proxmox.
	InstanceNameIncludeVMID bool `json:"instance_name_include_vmid,omitempty"`

	// Tags to set for instances during creation, semicolon delimited.
	InstanceTagsCreating string `json:"instance_tags_creating"`

	// Tags to set for running instances, semicolon delimited.
	InstanceTagsRunning string `json:"instance_tags_running"`

	// Tags to set for instances during removal, semicolon delimited.
	InstanceTagsRemoving string `json:"instance_tags_removing"`

	// How often (in seconds) task status should be queried.
	ProxmoxTaskWaitInterval *int `json:"proxmox_task_wait_interval,omitempty"`

	// Maximum time (in seconds) to wait for a Proxmox task (e.g. clone/start/config).
	ProxmoxTaskWaitTimeout *int `json:"proxmox_task_wait_timeout,omitempty"`

	// Maximum time (in seconds) to wait for QEMU guest agent and IP discovery.
	ProxmoxAgentStartTimeout *int `json:"proxmox_agent_start_timeout,omitempty"`

	// Per-request HTTP timeout (in seconds) for Proxmox API calls.
	ProxmoxHTTPTimeout *int `json:"proxmox_http_timeout,omitempty"`

	// Time (in seconds) before an orphaned creating VM with no active deploy is auto-reaped.
	StaleCreatingTimeout *int `json:"stale_creating_timeout,omitempty"`

	// Optional inclusive lower bound of dedicated VMID range for this instance group.
	VMIDMin *int `json:"vmid_min,omitempty"`

	// Optional inclusive upper bound of dedicated VMID range for this instance group.
	VMIDMax *int `json:"vmid_max,omitempty"`

	// Time (in seconds) to quarantine a VMID after an orphan-volume or duplicate VMID failure.
	VMIDQuarantineTTL *int `json:"vmid_quarantine_ttl,omitempty"`

	// Optional scheduling strategy for multi-node placement ("balanced" or "priority").
	SchedulingStrategy SchedulingStrategy `json:"scheduling_strategy,omitempty"`

	// Optional per-node overrides supporting tiered priority, local templates, quotas, and VMID ranges.
	Nodes []NodeConfig `json:"nodes,omitempty"`

	// Time (in seconds) to avoid reusing a VMID after this plugin destroys it.
	VMIDCooldownTTL *int `json:"vmid_cooldown_ttl,omitempty"`
}

func (s *Settings) hasVMIDRange() bool {
	return s.VMIDMin != nil && s.VMIDMax != nil
}

func (s *Settings) hasNodeConfigs() bool {
	return len(s.Nodes) > 0
}

func (s *Settings) nodeConfig(nodeName string) (*NodeConfig, bool) {
	if nodeName == "" {
		return nil, false
	}

	for idx := range s.Nodes {
		if strings.TrimSpace(s.Nodes[idx].Name) == nodeName {
			return &s.Nodes[idx], true
		}
	}

	return nil, false
}

func (s *Settings) effectiveSchedulingStrategy() SchedulingStrategy {
	if s.SchedulingStrategy == SchedulingStrategyPriority {
		return SchedulingStrategyPriority
	}

	return SchedulingStrategyBalanced
}

func (s *Settings) effectiveTemplateID(nodeName string) (int, bool) {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.TemplateID != nil {
		return *cfg.TemplateID, true
	}

	if s.TemplateID != nil {
		return *s.TemplateID, true
	}

	return 0, false
}

func (s *Settings) effectiveStorage(nodeName string) string {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.Storage != "" {
		return cfg.Storage
	}

	return s.Storage
}

func (s *Settings) effectiveCloneBWLimit(nodeName string) *uint64 {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.CloneBWLimit != nil {
		return cfg.CloneBWLimit
	}

	return s.CloneBWLimit
}

func (s *Settings) effectiveVMCores(nodeName string) *int {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.VMCores != nil {
		return cfg.VMCores
	}

	return s.VMCores
}

func (s *Settings) effectiveVMMemory(nodeName string) *int {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.VMMemory != nil {
		return cfg.VMMemory
	}

	return s.VMMemory
}

func (s *Settings) effectiveNodeMaxMemRatio(nodeName string) *float64 {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.NodeMaxMemRatio != nil {
		return cfg.NodeMaxMemRatio
	}

	return s.NodeMaxMemRatio
}

func (s *Settings) effectiveNodeMaxCPURatio(nodeName string) *float64 {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.NodeMaxCPURatio != nil {
		return cfg.NodeMaxCPURatio
	}

	return s.NodeMaxCPURatio
}

func (s *Settings) effectiveVMIDRange(nodeName string) (int, int, bool) {
	if cfg, exists := s.nodeConfig(nodeName); exists && cfg.VMIDMin != nil && cfg.VMIDMax != nil {
		return *cfg.VMIDMin, *cfg.VMIDMax, true
	}

	if s.hasVMIDRange() {
		return *s.VMIDMin, *s.VMIDMax, true
	}

	return 0, 0, false
}

func (s *Settings) hasAnyVMIDRange() bool {
	if s.hasVMIDRange() {
		return true
	}

	for _, cfg := range s.Nodes {
		if cfg.VMIDMin != nil && cfg.VMIDMax != nil {
			return true
		}
	}

	return false
}

func (s *Settings) isTemplateVMID(vmid uint64) bool {
	if s.TemplateID != nil && *s.TemplateID > 0 && vmid == uint64(*s.TemplateID) {
		return true
	}

	for _, cfg := range s.Nodes {
		if cfg.TemplateID != nil && *cfg.TemplateID > 0 && vmid == uint64(*cfg.TemplateID) {
			return true
		}
	}

	return false
}

func (s *Settings) isNodeAllowedByConfig(nodeName string) bool {
	if !isNodeAllowed(nodeName, s.AllowedNodes, s.ExcludedNodes) {
		return false
	}

	if !s.hasNodeConfigs() {
		return true
	}

	_, exists := s.nodeConfig(nodeName)

	return exists
}

// ConfiguredURLs returns deduplicated Proxmox API URLs from URL and URLs in priority order.
func (s *Settings) ConfiguredURLs() []string {
	seen := make(map[string]struct{}, 1+len(s.URLs))
	urls := make([]string, 0, 1+len(s.URLs))

	addURL := func(raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if _, exists := seen[trimmed]; exists {
			return
		}
		seen[trimmed] = struct{}{}
		urls = append(urls, trimmed)
	}

	addURL(s.URL)
	for _, rawURL := range s.URLs {
		addURL(rawURL)
	}

	return urls
}

func (s *Settings) FillWithDefaults() {
	if s.InstanceNetworkInterface == "" {
		s.InstanceNetworkInterface = DefaultInstanceNetworkInterface
	}

	if s.InstanceNetworkProtocol == "" {
		s.InstanceNetworkProtocol = DefaultInstanceNetworkProtocol
	}

	if s.InstanceNameCreating == "" {
		s.InstanceNameCreating = DefaultInstanceNameCreating
	}

	if s.InstanceNameRunning == "" {
		s.InstanceNameRunning = DefaultInstanceNameRunning
	}

	if s.InstanceNameRemoving == "" {
		s.InstanceNameRemoving = DefaultInstanceNameRemoving
	}

	if s.SchedulingStrategy == "" {
		s.SchedulingStrategy = SchedulingStrategyBalanced
	}

	fillIntDefault(&s.ProxmoxTaskWaitInterval, DefaultProxmoxTaskWaitInterval)
	fillIntDefault(&s.ProxmoxTaskWaitTimeout, DefaultProxmoxTaskWaitTimeout)
	fillIntDefault(&s.ProxmoxAgentStartTimeout, DefaultProxmoxAgentStartTimeout)
	fillIntDefault(&s.ProxmoxHTTPTimeout, DefaultProxmoxHTTPTimeout)
	fillIntDefault(&s.MaxConcurrentClones, DefaultMaxConcurrentClones)
	fillIntDefault(&s.StaleCreatingTimeout, DefaultStaleCreatingTimeout)
	fillIntDefault(&s.VMIDQuarantineTTL, DefaultVMIDQuarantineTTL)
	fillIntDefault(&s.VMIDCooldownTTL, DefaultVMIDCooldownTTL)
}

func fillIntDefault(target **int, defaultVal int) {
	if *target == nil || **target <= 0 {
		val := defaultVal
		*target = &val
	}
}

func (s *Settings) CheckRequiredFields() error {
	if len(s.ConfiguredURLs()) == 0 {
		return fmt.Errorf("%w: url", ErrRequiredSettingMissing)
	}

	if s.CredentialsFilePath == "" {
		return fmt.Errorf("%w: credentials_file_path", ErrRequiredSettingMissing)
	}

	if s.Pool == "" {
		return fmt.Errorf("%w: pool", ErrRequiredSettingMissing)
	}

	if s.TemplateID == nil && !s.hasNodeConfigs() {
		return fmt.Errorf("%w: template_id", ErrRequiredSettingMissing)
	}

	if s.MaxInstances == nil {
		return fmt.Errorf("%w: max_instances", ErrRequiredSettingMissing)
	}

	return s.validateOptionalParameters()
}

func (s *Settings) validateOptionalParameters() error {
	if s.InstanceNetworkProtocol != "" && s.InstanceNetworkProtocol != NetworkProtocolIPv4 && s.InstanceNetworkProtocol != NetworkProtocolIPv6 && s.InstanceNetworkProtocol != NetworkProtocolAny {
		return fmt.Errorf("%w: instance_network_protocol: must be ipv4, ipv6 or any", ErrSettingInvalidParameter)
	}

	if err := validateSchedulingStrategy(s.SchedulingStrategy); err != nil {
		return err
	}

	if err := validatePositiveIntPtr("max_concurrent_clones", s.MaxConcurrentClones); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("vm_cores", s.VMCores); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("vm_memory", s.VMMemory); err != nil {
		return err
	}
	if err := validateRatioPtr("node_max_mem_ratio", s.NodeMaxMemRatio); err != nil {
		return err
	}
	if err := validateRatioPtr("node_max_cpu_ratio", s.NodeMaxCPURatio); err != nil {
		return err
	}
	if err := validateVMIDRange(s.VMIDMin, s.VMIDMax); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("vmid_quarantine_ttl", s.VMIDQuarantineTTL); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("vmid_cooldown_ttl", s.VMIDCooldownTTL); err != nil {
		return err
	}

	return s.validateNodeConfigs()
}

type nodeVMIDRange struct {
	name  string
	minID int
	maxID int
}

func (s *Settings) validateNodeConfigs() error {
	if len(s.Nodes) == 0 {
		return nil
	}

	seenNames := make(map[string]struct{}, len(s.Nodes))
	ranges := make([]nodeVMIDRange, 0, len(s.Nodes))

	for idx := range s.Nodes {
		cfg := s.Nodes[idx]
		name := strings.TrimSpace(cfg.Name)
		if name == "" {
			return fmt.Errorf("%w: nodes[%d].name must not be empty", ErrSettingInvalidParameter, idx)
		}

		if _, dup := seenNames[name]; dup {
			return fmt.Errorf("%w: duplicate node name '%s' in nodes", ErrSettingInvalidParameter, name)
		}
		seenNames[name] = struct{}{}

		if err := s.validateSingleNodeConfig(cfg, name); err != nil {
			return err
		}

		if cfg.VMIDMin != nil && cfg.VMIDMax != nil {
			newRange := nodeVMIDRange{name: name, minID: *cfg.VMIDMin, maxID: *cfg.VMIDMax}
			if err := checkOverlappingVMIDRange(ranges, newRange); err != nil {
				return err
			}
			ranges = append(ranges, newRange)
		}
	}

	return nil
}

func (s *Settings) validateSingleNodeConfig(cfg NodeConfig, name string) error {
	if cfg.TemplateID == nil && s.TemplateID == nil {
		return fmt.Errorf("%w: nodes[%s].template_id is required when top-level template_id is unset", ErrRequiredSettingMissing, name)
	}

	if err := validatePositiveIntPtr("nodes["+name+"].template_id", cfg.TemplateID); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("nodes["+name+"].max_instances", cfg.MaxInstances); err != nil {
		return err
	}
	if cfg.MinIdle != nil && *cfg.MinIdle < 0 {
		return fmt.Errorf("%w: nodes[%s].min_idle: must be >= 0", ErrSettingInvalidParameter, name)
	}
	if cfg.MinIdle != nil && cfg.MaxInstances != nil && *cfg.MinIdle > *cfg.MaxInstances {
		return fmt.Errorf("%w: nodes[%s].min_idle (%d) must be <= max_instances (%d)", ErrSettingInvalidParameter, name, *cfg.MinIdle, *cfg.MaxInstances)
	}
	if err := validatePositiveIntPtr("nodes["+name+"].vm_cores", cfg.VMCores); err != nil {
		return err
	}
	if err := validatePositiveIntPtr("nodes["+name+"].vm_memory", cfg.VMMemory); err != nil {
		return err
	}
	if err := validateRatioPtr("nodes["+name+"].node_max_mem_ratio", cfg.NodeMaxMemRatio); err != nil {
		return err
	}
	if err := validateRatioPtr("nodes["+name+"].node_max_cpu_ratio", cfg.NodeMaxCPURatio); err != nil {
		return err
	}

	return validateVMIDRange(cfg.VMIDMin, cfg.VMIDMax)
}

func checkOverlappingVMIDRange(existing []nodeVMIDRange, candidate nodeVMIDRange) error {
	for _, item := range existing {
		if candidate.minID <= item.maxID && item.minID <= candidate.maxID {
			return fmt.Errorf(
				"%w: VMID range [%d, %d] on node '%s' overlaps [%d, %d] on node '%s'",
				ErrSettingInvalidParameter,
				candidate.minID,
				candidate.maxID,
				candidate.name,
				item.minID,
				item.maxID,
				item.name,
			)
		}
	}

	return nil
}

func validateVMIDRange(minID, maxID *int) error {
	if (minID == nil) != (maxID == nil) {
		return fmt.Errorf("%w: vmid_min and vmid_max must both be specified", ErrSettingInvalidParameter)
	}
	if minID == nil {
		return nil
	}
	if *minID < MinProxmoxVMID || *maxID > MaxProxmoxVMID {
		return fmt.Errorf("%w: vmid_min/vmid_max must be within [%d, %d]", ErrSettingInvalidParameter, MinProxmoxVMID, MaxProxmoxVMID)
	}
	if *minID > *maxID {
		return fmt.Errorf("%w: vmid_min (%d) must be <= vmid_max (%d)", ErrSettingInvalidParameter, *minID, *maxID)
	}

	return nil
}

func validatePositiveIntPtr(field string, val *int) error {
	if val != nil && *val <= 0 {
		return fmt.Errorf("%w: %s: must be greater than 0", ErrSettingInvalidParameter, field)
	}

	return nil
}

func validateSchedulingStrategy(strategy SchedulingStrategy) error {
	if strategy != "" && strategy != SchedulingStrategyBalanced && strategy != SchedulingStrategyPriority {
		return fmt.Errorf("%w: scheduling_strategy: must be balanced or priority", ErrSettingInvalidParameter)
	}

	return nil
}

func validateRatioPtr(field string, val *float64) error {
	if val != nil && (*val <= 0 || *val > 1) {
		return fmt.Errorf("%w: %s: must be in (0, 1]", ErrSettingInvalidParameter, field)
	}

	return nil
}

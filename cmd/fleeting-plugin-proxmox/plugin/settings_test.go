package plugin

import (
	"testing"

	"github.com/stretchr/testify/require"
)

//nolint:gochecknoglobals
var (
	sampleURL = "https://example.com"
	//nolint:gosec
	sampleCredentialsPath      = "/tmp/proxmox_credentials.json"
	samplePool                 = "sample_pool"
	sampleStorage              = "sample_storage"
	sampleTemplateID           = 20
	sampleMaxInstances         = 7
	sampleInstanceNameCreating = "proxmox-creating"
	sampleInstanceNameRunning  = "running-prox"
	sampleInstanceNameRemoving = "proxve-removing"
)

func TestSettings_fillWithDefaults(t *testing.T) {
	settings := Settings{}
	settings.FillWithDefaults()

	// Don't use consts here, we want to ensure they are not changed
	require.False(t, settings.InsecureSkipTLSVerify)
	require.Equal(t, "fleeting-creating", settings.InstanceNameCreating)
	require.Equal(t, "fleeting-running", settings.InstanceNameRunning)
	require.Equal(t, "fleeting-removing", settings.InstanceNameRemoving)
	require.Equal(t, "ens18", settings.InstanceNetworkInterface)
	require.Equal(t, "ipv4", settings.InstanceNetworkProtocol)
	require.NotNil(t, settings.ProxmoxTaskWaitInterval)
	require.Equal(t, 1, *settings.ProxmoxTaskWaitInterval)
	require.NotNil(t, settings.ProxmoxTaskWaitTimeout)
	require.Equal(t, 300, *settings.ProxmoxTaskWaitTimeout)
	require.NotNil(t, settings.ProxmoxAgentStartTimeout)
	require.Equal(t, 120, *settings.ProxmoxAgentStartTimeout)
	require.NotNil(t, settings.ProxmoxHTTPTimeout)
	require.Equal(t, 30, *settings.ProxmoxHTTPTimeout)
	require.NotNil(t, settings.MaxConcurrentClones)
	require.Equal(t, 1, *settings.MaxConcurrentClones)
	require.NotNil(t, settings.StaleCreatingTimeout)
	require.Equal(t, 600, *settings.StaleCreatingTimeout)
	require.NotNil(t, settings.VMIDQuarantineTTL)
	require.Equal(t, 1800, *settings.VMIDQuarantineTTL)
	require.NotNil(t, settings.VMIDCooldownTTL)
	require.Equal(t, 120, *settings.VMIDCooldownTTL)
	require.Equal(t, "balanced", settings.SchedulingStrategy)

	customInterval := 3
	customTaskTimeout := 600
	customConcurrent := 4
	customQuarantine := 900
	customCooldown := 60
	settings2 := Settings{
		InstanceNameCreating:    sampleInstanceNameCreating,
		InstanceNameRunning:     sampleInstanceNameRunning,
		InstanceNameRemoving:    sampleInstanceNameRemoving,
		InstanceTagsRunning:     "gitlab-runner",
		ProxmoxTaskWaitInterval: &customInterval,
		ProxmoxTaskWaitTimeout:  &customTaskTimeout,
		MaxConcurrentClones:     &customConcurrent,
		VMIDQuarantineTTL:       &customQuarantine,
		VMIDCooldownTTL:         &customCooldown,
	}
	settings2.FillWithDefaults()

	require.Equal(t, sampleInstanceNameCreating, settings2.InstanceNameCreating)
	require.Equal(t, sampleInstanceNameRunning, settings2.InstanceNameRunning)
	require.Equal(t, sampleInstanceNameRemoving, settings2.InstanceNameRemoving)
	require.Equal(t, "gitlab-runner", settings2.InstanceTagsRunning)
	require.Equal(t, 3, *settings2.ProxmoxTaskWaitInterval)
	require.Equal(t, 600, *settings2.ProxmoxTaskWaitTimeout)
	require.Equal(t, 4, *settings2.MaxConcurrentClones)
	require.Equal(t, 900, *settings2.VMIDQuarantineTTL)
	require.Equal(t, 60, *settings2.VMIDCooldownTTL)
}

func TestSettings_ConfiguredURLs(t *testing.T) {
	settings := Settings{
		URL:  " https://pve1.example.com:8006 ",
		URLs: []string{"", "https://pve2.example.com:8006", "https://pve1.example.com:8006", "  https://pve3.example.com:8006"},
	}

	require.Equal(t, []string{
		"https://pve1.example.com:8006",
		"https://pve2.example.com:8006",
		"https://pve3.example.com:8006",
	}, settings.ConfiguredURLs())
}

func TestSettings_checkRequiredFields(t *testing.T) {
	zero := 0
	negative := -1
	ratioZero := 0.0
	ratioOverOne := 1.1
	ratioValid := 0.85
	vmid99 := 99
	vmid41000 := 41000
	vmid41999 := 41999
	vmidOverMax := MaxProxmoxVMID + 1

	tests := []struct {
		name          string
		settings      Settings
		expectedError error
	}{
		{
			name: "Missing URL",
			settings: Settings{
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				Storage:             sampleStorage,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
			},
			expectedError: ErrRequiredSettingMissing,
		},
		{
			name: "URLs only without URL",
			settings: Settings{
				URLs:                []string{sampleURL},
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				Storage:             sampleStorage,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
			},
			expectedError: nil,
		},
		{
			name: "Missing credentials file path",
			settings: Settings{
				URL:          sampleURL,
				Pool:         samplePool,
				Storage:      sampleStorage,
				TemplateID:   &sampleTemplateID,
				MaxInstances: &sampleMaxInstances,
			},
			expectedError: ErrRequiredSettingMissing,
		},
		{
			name: "Missing pool",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Storage:             sampleStorage,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
			},
			expectedError: ErrRequiredSettingMissing,
		},
		{
			name: "Missing storage",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
			},
			expectedError: nil,
		},
		{
			name: "Missing template id",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				Storage:             sampleStorage,
				TemplateID:          nil,
				MaxInstances:        &sampleMaxInstances,
			},
			expectedError: ErrRequiredSettingMissing,
		},
		{
			name: "Missing max instances",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				Storage:             sampleStorage,
				TemplateID:          nil,
				MaxInstances:        nil,
			},
			expectedError: ErrRequiredSettingMissing,
		},
		{
			name: "No missing parameters",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				Storage:             sampleStorage,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				NodeMaxMemRatio:     &ratioValid,
				NodeMaxCPURatio:     &ratioValid,
			},
			expectedError: nil,
		},
		{
			name: "Invalid protocol",
			settings: Settings{
				URL:                     sampleURL,
				CredentialsFilePath:     sampleCredentialsPath,
				Pool:                    samplePool,
				Storage:                 sampleStorage,
				TemplateID:              &sampleTemplateID,
				MaxInstances:            &sampleMaxInstances,
				InstanceNetworkProtocol: "invalid-protocol",
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid max_concurrent_clones",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				MaxConcurrentClones: &zero,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid vm_cores",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMCores:             &negative,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid vm_memory",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMMemory:            &zero,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid node_max_mem_ratio zero",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				NodeMaxMemRatio:     &ratioZero,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid node_max_cpu_ratio above one",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				NodeMaxCPURatio:     &ratioOverOne,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Valid VMID range and TTLs",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDMin:             &vmid41000,
				VMIDMax:             &vmid41999,
				VMIDQuarantineTTL:   &vmid41000,
				VMIDCooldownTTL:     &vmid41000,
			},
			expectedError: nil,
		},
		{
			name: "Only vmid_min specified",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDMin:             &vmid41000,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "vmid_min below 100",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDMin:             &vmid99,
				VMIDMax:             &vmid41999,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "vmid_max exceeds limit",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDMin:             &vmid41000,
				VMIDMax:             &vmidOverMax,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "vmid_min greater than vmid_max",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDMin:             &vmid41999,
				VMIDMax:             &vmid41000,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid vmid_quarantine_ttl zero",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDQuarantineTTL:   &zero,
			},
			expectedError: ErrSettingInvalidParameter,
		},
		{
			name: "Invalid vmid_cooldown_ttl negative",
			settings: Settings{
				URL:                 sampleURL,
				CredentialsFilePath: sampleCredentialsPath,
				Pool:                samplePool,
				TemplateID:          &sampleTemplateID,
				MaxInstances:        &sampleMaxInstances,
				VMIDCooldownTTL:     &negative,
			},
			expectedError: ErrSettingInvalidParameter,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.settings.CheckRequiredFields()
			require.ErrorIs(t, err, tt.expectedError)
		})
	}
}

func TestSettings_NodesValidation(t *testing.T) {
	tplOptane := 49001
	tplCI := 29012
	maxOptane := 5
	maxCI := 12
	minIdleOptane := 2
	negative := -1
	tooHighIdle := 6
	optMin := 47000
	optMax := 47999
	ciMin := 41000
	ciMax := 41999
	overlapMin := 47500
	overlapMax := 48500
	maxTotal := 17

	valid := Settings{
		URL:                 sampleURL,
		CredentialsFilePath: sampleCredentialsPath,
		Pool:                samplePool,
		MaxInstances:        &maxTotal,
		SchedulingStrategy:  SchedulingStrategyPriority,
		Nodes: []NodeConfig{
			{
				Name:         "optane",
				Priority:     100,
				TemplateID:   &tplOptane,
				MaxInstances: &maxOptane,
				MinIdle:      &minIdleOptane,
				VMIDMin:      &optMin,
				VMIDMax:      &optMax,
			},
			{
				Name:         "ci",
				Priority:     50,
				TemplateID:   &tplCI,
				MaxInstances: &maxCI,
				VMIDMin:      &ciMin,
				VMIDMax:      &ciMax,
			},
		},
	}
	require.NoError(t, valid.CheckRequiredFields())
	require.True(t, valid.isTemplateVMID(49001))
	require.True(t, valid.isTemplateVMID(29012))
	require.False(t, valid.isTemplateVMID(47001))

	invalidStrategy := valid
	invalidStrategy.SchedulingStrategy = "random"
	require.ErrorIs(t, invalidStrategy.CheckRequiredFields(), ErrSettingInvalidParameter)

	dupName := valid
	dupName.Nodes = []NodeConfig{
		{Name: "optane", TemplateID: &tplOptane},
		{Name: "optane", TemplateID: &tplCI},
	}
	require.ErrorIs(t, dupName.CheckRequiredFields(), ErrSettingInvalidParameter)

	missingTpl := valid
	missingTpl.Nodes = []NodeConfig{{Name: "optane"}}
	require.ErrorIs(t, missingTpl.CheckRequiredFields(), ErrRequiredSettingMissing)

	negIdle := valid
	negIdle.Nodes = []NodeConfig{{Name: "optane", TemplateID: &tplOptane, MinIdle: &negative}}
	require.ErrorIs(t, negIdle.CheckRequiredFields(), ErrSettingInvalidParameter)

	idleExceedsMax := valid
	idleExceedsMax.Nodes = []NodeConfig{{Name: "optane", TemplateID: &tplOptane, MaxInstances: &maxOptane, MinIdle: &tooHighIdle}}
	require.ErrorIs(t, idleExceedsMax.CheckRequiredFields(), ErrSettingInvalidParameter)

	overlap := valid
	overlap.Nodes = []NodeConfig{
		{Name: "optane", TemplateID: &tplOptane, VMIDMin: &optMin, VMIDMax: &optMax},
		{Name: "ci", TemplateID: &tplCI, VMIDMin: &overlapMin, VMIDMax: &overlapMax},
	}
	require.ErrorIs(t, overlap.CheckRequiredFields(), ErrSettingInvalidParameter)
}

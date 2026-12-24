# Fleeting plugin for Proxmox Virtual Environment

This is a [fleeting](https://gitlab.com/gitlab-org/fleeting/fleeting) plugin for [Proxmox Virtual Environment](https://www.proxmox.com/en/proxmox-virtual-environment/overview).

## Installation

See [Releases](https://github.com/GoldenSheep402/fleeting-plugin-proxmox/releases) for available versions and installation instructions.

## Configuration

### Plugin settings

| Parameter                     | Type                      | Default value                      | Description                                                                                                          |
| ----------------------------- | ------------------------- | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `url`                         | string                    | N/A (required unless `urls` set)   | Proxmox VE URL.                                                                                                      |
| `urls`                        | []string                  | `[]`                               | Optional list of Proxmox VE URLs for API failover (used alongside `url` if both are set).                            |
| `insecure_skip_tls_verify`    | bool                      | `false`                            | If `true` then TLS certificate verification is disabled.                                                             |
| `ca_cert_path`                | string                    | `""`                               | Optional path to a PEM-encoded CA bundle for verifying Proxmox TLS certificates.                                     |
| `credentials_file_path`       | string                    | N/A (required)                     | Path to Proxmox VE credentials file.                                                                                 |
| `pool`                        | string                    | N/A (required)                     | Name of the Proxmox VE pool to use.                                                                                  |
| `storage`                     | string                    | N/A (required if template is a VM) | Name of the Proxmox VE storage to use.                                                                               |
| `template_id`                 | int                       | N/A (required)                     | ID of the Proxmox VE VM to create instances from.                                                                    |
| `max_instances`               | int                       | N/A (required)                     | Maximum instances than can be deployed.                                                                              |
| `max_concurrent_clones`       | int                       | `1`                                | Maximum concurrent clone tasks allowed at a time (`>= 1`).                                                           |
| `clone_bwlimit`               | uint64                    | `nil` (PVE default)                | Optional disk clone bandwidth limit in KiB/s.                                                                        |
| `allowed_nodes`               | []string                  | `[]`                               | Optional allowlist of Proxmox cluster nodes eligible for instance placement.                                         |
| `excluded_nodes`              | []string                  | `[]`                               | Optional denylist of Proxmox cluster nodes excluded from instance placement (takes precedence over `allowed_nodes`). |
| `node_max_mem_ratio`          | float64                   | `nil` (no hard cap)                | Optional hard upper bound `(0, 1]` on estimated node memory utilization during scheduling.                           |
| `node_max_cpu_ratio`          | float64                   | `nil` (no hard cap)                | Optional hard upper bound `(0, 1]` on node CPU utilization during scheduling.                                        |
| `vm_cores`                    | int                       | `nil` (template default)           | Optional CPU cores override applied to cloned VMs before boot.                                                       |
| `vm_memory`                   | int                       | `nil` (template default)           | Optional RAM size override in MiB applied to cloned VMs before boot.                                                 |
| `instance_network_interface`  | string                    | `ens18`                            | Network interface to read instance's IP from (`auto` or comma-separated fallback list supported).                    |
| `instance_network_protocol`   | `any` or `ipv4` or `ipv6` | `ipv4`                             | Network protocol to look for when discovering instance's IP address. `any` prioritizes IPv6.                         |
| `instance_name_creating`      | string                    | `fleeting-creating`                | Name to set for instances during creation.                                                                           |
| `instance_name_running`       | string                    | `fleeting-running`                 | Name to set for running instances.                                                                                   |
| `instance_name_removing`      | string                    | `fleeting-removing`                | Name to set for instances during removal.                                                                            |
| `instance_name_include_vmid`  | bool                      | `false`                            | If `true`, appends `-<vmid>` to instance names (e.g. `fleeting-running-105`).                                        |
| `instance_tags_creating`      | string                    | `""`                               | Semicolon-delimited tags to set for instances during creation.                                                       |
| `instance_tags_running`       | string                    | `""`                               | Semicolon-delimited tags to set for running instances.                                                               |
| `instance_tags_removing`      | string                    | `""`                               | Semicolon-delimited tags to set for instances during removal.                                                        |
| `proxmox_task_wait_interval`  | int                       | `1`                                | Interval in seconds between Proxmox task status checks.                                                              |
| `proxmox_task_wait_timeout`   | int                       | `300`                              | Maximum timeout in seconds for waiting on a Proxmox task.                                                            |
| `proxmox_agent_start_timeout` | int                       | `120`                              | Maximum timeout in seconds for waiting on QEMU guest agent and IP discovery.                                         |
| `proxmox_http_timeout`        | int                       | `30`                               | Per-request HTTP timeout in seconds for Proxmox API calls.                                                           |
| `stale_creating_timeout`      | int                       | `600`                              | Seconds before an orphaned creating VM without an active deploy is automatically marked for removal.                 |
| `vmid_min`                    | int                       | `nil` (PVE `nextid`)               | Optional inclusive lower bound (`>= 100`) of a dedicated VMID range for this runner; must be set with `vmid_max`.    |
| `vmid_max`                    | int                       | `nil` (PVE `nextid`)               | Optional inclusive upper bound (`<= 999999999`) of a dedicated VMID range for this runner; must be set with `vmid_min`. |
| `vmid_quarantine_ttl`         | int                       | `1800`                             | Seconds to quarantine a VMID after an orphan storage volume or duplicate VMID clone conflict.                        |
| `vmid_cooldown_ttl`           | int                       | `120`                              | Seconds to avoid reusing a VMID after this plugin deletes it, giving storage backends time to clean up volumes.      |
| `scheduling_strategy`         | `balanced` or `priority`  | `balanced`                         | Multi-node placement strategy (`priority` fills higher-priority `nodes` first before overflowing).                   |
| `nodes`                       | []NodeConfig              | `[]`                               | Optional per-node configs (`name`, `priority`, `template_id`, `max_instances`, `min_idle`, `vm_cores`, `vm_memory`, `vmid_min`, `vmid_max`, `node_max_mem_ratio`, `node_max_cpu_ratio`, `storage`, `clone_bwlimit`). |

### Multi-runner VMID isolation (recommended)

When multiple `gitlab-runner` instances share the same Proxmox cluster, configure non-overlapping `[vmid_min, vmid_max]` ranges per runner (for example `41000-41999`, `42000-42999`, `43000-43999`) together with `instance_name_include_vmid = true` so runners never collide on PVE `/cluster/nextid` or stale storage datasets.

### Multi-node priority scheduling

To consolidate runners sharing the same GitLab tag into a single runner with strict node priority and automatic overflow/failover, set `scheduling_strategy = "priority"` and define `nodes`:

```toml
[runners.autoscaler.plugin_config]
  scheduling_strategy = "priority"
  pool = "gitlab-runners"
  instance_name_include_vmid = true

  [[runners.autoscaler.plugin_config.nodes]]
    name = "optane"
    priority = 100
    template_id = 49001
    max_instances = 5
    min_idle = 2
    vm_cores = 12
    vm_memory = 8192
    node_max_mem_ratio = 0.88
    vmid_min = 47000
    vmid_max = 47999

  [[runners.autoscaler.plugin_config.nodes]]
    name = "ci"
    priority = 50
    template_id = 29012
    max_instances = 12
    min_idle = 2
    vm_cores = 8
    vm_memory = 16384
    node_max_mem_ratio = 0.85
    vmid_min = 41000
    vmid_max = 41999
```

When `min_idle` is set on nodes, nodes still below their `min_idle` target are scheduled first (ordered by `priority` descending). Once all `min_idle` targets are met, `priority` mode fills higher-priority nodes up to their `max_instances` and resource limits before spilling over to lower-priority nodes.

### Reboot & orphan recovery

The background collector automatically monitors node `status` and `uptime` to recover from unexpected Proxmox node reboots:

- **Reboot detection:** When a node transitions from offline to online or its `uptime` decreases, owned non-active `creating` and `stopped` instances on that node are immediately marked for removal without waiting for `stale_creating_timeout`.
- **Faster stopped-orphan reaping:** Stopped `creating` orphans without an active deploy are reaped after a 60s grace period even when `stale_creating_timeout` is higher.
- **Out-of-pool orphan scan:** When `vmid_min`/`vmid_max` are configured, the collector periodically (and immediately after a node reboot) removes out-of-pool non-template VMs in that range whose names strictly match this runner's instance prefixes.
- **Stale-lock auto-unlock:** If stopping or deleting an owned instance repeatedly fails with a lock error and no active Proxmox task exists for that VMID, the plugin attempts to remove the stale lock via `skiplock` (requires `root@pam` credentials; otherwise logs a warning to run `qm unlock`).
- **401 session re-auth:** For username/password auth, HTTP 401 triggers an immediate deduplicated ticket refresh and single retry. For production, API token auth with multi-URL `urls` failover is recommended.

### Credentials file

Both **API Token** (recommended) and **Username/Password** authentication are supported.

#### API Token (recommended)

```json
{
  "token_id": "gitlab-runner@pve!fleeting",
  "secret": "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
}
```

#### Username / Password

<!-- TODO: Document `path` and `privs`  -->
| Parameter  | Type   | Description                                       |
| ---------- | ------ | ------------------------------------------------- |
| `token_id` | string | Proxmox API token ID (e.g. `user@realm!tokenname`) |
| `secret`   | string | Proxmox API token secret                          |
| `realm`    | string | Authentication Realm (for username/password auth) |
| `username` | string | User name                                         |
| `password` | string | User password                                     |
| `otp`      | string | One-time password for 2FA                         |

### Template VM configuration

The template must be a bootable VM with enabled DHCP and QEMU guest agent installed. See [Proxmox documentation](https://pve.proxmox.com/wiki/Qemu-guest-agent) for more details.

### Proxmox configuration

You **MUST** create a **DEDICATED** user, pool and storage for usage with this plugin. Any other configuration is untested and unsupported.

After creating a **DEDICATED** user, pool and storage follow procedure below to add required permissions:

1. Add template VM as a member to the pool.
2. Add storage as a member to the pool.
3. Add following roles for the user to the pool:
   * `PVEVMAdmin`,
   * `PVEPoolUser`,
   * `PVEDatastoreUser`.
4. Add following role for the user to the network that you will use for deployed VMs:
    * `PVESDNAdmin`.
5. Add following role for the user to the node with the storage, network, template etc.:
    * `PVEAuditor` without propagation.

## Development

### Integration tests

1. Create and fill out `credentials.json` file in project root (see [Credentials file](#credentials-file) for details)
    ```bash
    cp credentials.example.json credentials.json
    ```
2. Create and fill out `config.json` file in project root (see [Plugin settings](#plugin-settings) for details)
    ```bash
    cp config.example.json config.json
    ```
3. Run integration tests:
    ```bash
    make integration-test
    ```

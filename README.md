# Kodelet subagent

A Kodelet extension for running named background agents that you can wait on, steer, cancel, and give follow-up work. It ships as a single static executable, `kodelet-extension-subagent`.

## Tools

| Tool | Purpose |
| --- | --- |
| `spawn_agent` | Start a named background agent. |
| `wait_agent` | Wait for an agent and return its result. |
| `list_agents` | List this conversation's agents. |
| `followup_agent` | Give an agent a new task. |
| `steer_agent` | Send guidance to a running agent. |
| `cancel_agent` | Cancel a running agent. |

## Installation

Install the binary alongside `kodelet` on the runner's `PATH`. Kodelet 0.10 also checks installed extensions on the server, but subagents run on the runner: they need workspace access, lifecycle hooks and background task leases. A standalone runner needs normal Kodelet client access to the same server for `kodelet acp`; its runner token alone is not enough.

```bash
# Latest release into ~/.local/bin
curl -fsSL https://raw.githubusercontent.com/jingkaihe/kodelet-subagent/main/install.sh | bash

# A specific version, or another prefix (installs into <prefix>/bin)
curl -fsSL https://raw.githubusercontent.com/jingkaihe/kodelet-subagent/main/install.sh | KODELET_SUBAGENT_VERSION=0.7.0 bash
curl -fsSL https://raw.githubusercontent.com/jingkaihe/kodelet-subagent/main/install.sh | KODELET_SUBAGENT_INSTALL_DIR=/usr/local bash

# Or build from source into $(go env GOPATH)/bin
go install github.com/jingkaihe/kodelet-subagent/cmd/kodelet-extension-subagent@latest

# Check that the runner finds it
kodelet extension inspect subagent
```

## Upgrading from the Python package

Versions up to 0.6.7 were a Python plugin, and Kodelet won't run it alongside this binary. With the runner stopped:

1. `rm -rf ~/.kodelet/plugins/jingkaihe@kodelet-subagent`
2. Run the installer above, then start the runner.

Existing agents are imported on first use. Any that were running come back as interrupted and can be resumed with `followup_agent`.

## Context and profiles

By default, `spawn_agent` forks the parent conversation, including earlier instructions. Use `context_mode: fresh` for a self-contained task that should not inherit them. Both modes create child conversations. In a Kodelet project, children share its data but do not get panel tools.

Fresh agents use the parent conversation's model profile. To use a different profile, set `KODELET_SUBAGENT_PROFILE` (for example, `generic`) in the environment of the runner that hosts the extension, then restart that runner. Forked agents and follow-ups keep the conversation's saved settings.

## Agent mailboxes (opt-in)

Requires Kodelet 0.8.21-beta or later. On hosts supporting `extensions.config`, configure the runner's `config.yaml` or workspace `kodelet-config.yaml`:

```yaml
extensions:
  config:
    subagent:
      mailbox: enabled
```

`mailbox: enabled | disabled` overrides the `KODELET_AGENT_MAILBOX=enabled` environment fallback. Reload after workspace changes; restart the runner after global changes. Each participant has an inbox scoped to the main conversation; workers can message main and one another without lifecycle controls.

| Tool | Purpose |
| --- | --- |
| `list_agent_contacts()` | Discover main and worker agents for inter-agent messaging. |
| `send_agent_message({contact_id, subject, body})` | Send an inter-agent inbox message without waking or interrupting its recipient. |
| `list_agent_messages({status?, limit?, offset?})` | List inbox headers and team updates; defaults to unread, newest first. |
| `read_agent_messages({ids})` | Read bodies and atomically mark them read; safe to re-read. |

## Commands

```bash
kodelet-extension-subagent                                   # serve the extension over stdio; Kodelet runs this
kodelet-extension-subagent version                           # print the version
kodelet-extension-subagent migrate path/to/subagents.sqlite  # upgrade a database ahead of time
```

## License

Licensed under the MIT License. See `LICENSE`.

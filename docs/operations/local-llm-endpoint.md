# Local LLM endpoint standard

## Decision

Use `http://192.168.10.82:11434` as the sole active Ollama endpoint for Hermes profiles and LiteLLM. The former `192.168.10.57:11434` endpoint timed out from the Hermes host during the 2026-12-07 verification and is retired from active profile configuration.

## Verification on 2026-12-07

- Ollama `/api/tags` on `192.168.10.82:11434`: HTTP 200; seven models listed.
- Ollama OpenAI-compatible `/v1/models` on `192.168.10.82:11434`: HTTP 200.
- LiteLLM readiness: HTTP 200; database connected.
- Authenticated LiteLLM `/v1/models`: ten configured aliases listed.
- LiteLLM `local-fast` chat completion using Qwen2.5 3B: successful; returned `LIGHT_LLM_OK`.
- Former endpoint `192.168.10.57:11434`: connection timeout.

## Applied runtime change

Updated the active `config.yaml` for nine Hermes profiles, replacing twelve references to the former endpoint with `192.168.10.82`. A timestamped `config.yaml.pre-endpoint-migration-*.bak` was retained beside each changed profile config. Historical backups and logs were intentionally not rewritten.

The profile configuration files live under `/root/.hermes/profiles/` outside this Git repository; this commit records the operational decision and verification, not those private runtime files. No unrelated working-tree changes are included.

## Safety boundary

This change retires the old endpoint from active Hermes profile routing. It does not uninstall Ollama from the machine that previously hosted `192.168.10.57`, delete model data, or stop any service. Those host-level destructive actions require a separate explicit scope and verification.

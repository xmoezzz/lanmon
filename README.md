# lanmon

`lanmon` is a small Rust-based tool for maintaining lab machines on a local network.  
It provides zero-configuration discovery of hosts, periodic status reporting, and a simple web dashboard so you always know which machines are alive and how to reach them.

## What it does

- **Zero-conf discovery**  
  A central server automatically discovers clients in the same LAN (no manual IP lists).
- **Lightweight client agent**  
  Each lab machine runs a small client that announces itself and sends basic status.
- **Extensible via scripts**  
  Clients can run arbitrary executables (shell scripts, Python, binaries, etc.) and send their stdout back as status data.
- **Web dashboard**  
  The server exposes a simple web page listing all discovered machines and their latest reports, making it easy to find targets for remote access (SSH, web consoles, etc.).

## Components

- `lanmon-server`: runs on one host in the lab, discovers clients and serves the web UI.
- `lanmon-client`: runs on each lab machine, announces itself and periodically reports status.

## Quick start (development)

```bash
# Run server on one machine
cargo run -p lanmon-server

# On each lab machine, run a client
cargo run -p lanmon-client
```

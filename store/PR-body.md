## Plugin update

- Plugin ID: `io.github.yuzhi.modbus` (existing catalog entry, first published at `0.1.0` by merged PR #323)
- Version: `0.3.0`
- Publisher ID: `yuzhi` (unchanged — this is a version update, not a new listing or an identity transfer)

`plugins/io.github.yuzhi.modbus.json` and `catalog/` were not edited by hand; the
only added file is `candidates/io.github.yuzhi.modbus.json`.

## Response to the review on #369

| Point | What changed |
| --- | --- |
| Duplicate listing / identity transfer | The earlier submission in this PR used a new id `io.github.bobocha214.modbus` and a new publisher. That was wrong: it would have created a second entry and left 0.1.0 users without an upgrade path. This PR is updated in place and goes back to `io.github.yuzhi.modbus` + `yuzhi`, so 0.1.0 installs upgrade instead of getting a second entry. No separate new-id PR remains open. |
| "Writes have a second confirmation" was untrue | The claim is gone from the manifest descriptions, both READMEs and the store metadata. The behaviour was also tightened: **only `Enter` writes**. `Esc` *and* leaving the field both cancel, and a dropped edit reports "Not written — press Enter" instead of vanishing. A double-click that types nothing still writes nothing. |
| No LICENSE inside the package | `dbx-plugin.toml` now stages it: `[package] include = ["assets", "ui", "LICENSE"]`. The `.dbxp` carries `LICENSE` at the package root. |
| Description should name the connection target | The plugin description now says it connects to the host and port the user enters (502 by default). |

## Version

`0.3.0` is a fresh tag, cut after `0.2.2` on the same `yuzhi` identity.

## Source repository and tag

https://github.com/bobocha214/dbx-plugin-modbus — tag `v0.3.0`

Candidates are the unsigned `.dbxp` assets attached to that release, built by
`t8y2/dbx/.github/workflows/plugin-release-reusable.yml@main` on one native
runner per target (five targets). SHA-256 and size are pinned to the bytes the
release workflow uploaded; `release-candidates.json` on the release carries the
same values.

## What 0.3.0 delivers

- **Stable reconnection.** The polling loop no longer clears the backoff timer,
  so a dropped device retries on a 1→30 s schedule instead of redialling on every
  tick; this prevents the reconnect storm that exhausted PLC connection slots.
  The dial probe now reuses one socket, and out-of-sync MBAP frames (mismatched
  transaction id, wrong protocol id, truncated response) are retried once on a
  fresh connection instead of sticking the session on a dead socket. Modbus
  exception responses are still never retried.
- **AI and MCP access.** The workbench's `modbus_read` tool resolves the
  host-bound connection to the focused workbench device, so the DBX Agent reads
  the device the user selected. Five tools are exposed to the built-in Agent and
  the external DBX MCP server: `modbus_read` and `modbus_list_devices` at
  `access: read`, plus `modbus_write`, `modbus_create_device` and
  `modbus_configure_device` at `access: write`. Every mutating tool additionally
  requires an explicit `confirm: true` argument, so an accidental call cannot
  change a physical output. Device definitions are mirrored into the sidecar:
  devices created by an MCP client appear in the workbench on its next load, and
  workbench edits are pushed back to the mirror. The device page also has a
  refresh button and re-reads the mirror every five seconds while it is open, so
  a device an MCP client creates shows up without reopening the workbench.
  Workbench saves now merge into the mirror instead of replacing it — otherwise
  an edit made while the page was open would delete the device the AI had just
  created — and deleting a device removes its mirrored definition too. `host.ai`
  is declared, and the plugin requires DBX ≥ 0.6.31 for the external-tool schema.
- **Addresses read like PLC documentation.** Holding registers start at 40001,
  input registers at 30001, discrete inputs at 10001 and coils at 00001, which
  is how a device manual prints them — no more counting from 00000 and guessing
  the area. The start field still takes the zero-based protocol address and the
  form spells out the conversion, so a 4xxxx label is never sent by mistake. AI
  read and write results also return the label as `plcAddress`.
- **The register sheet now follows Modbus Poll.** `Rows` is the only layout
  setting: columns follow as `values / rows`, values fill down each column and
  paging is gone, so an address never moves between cells when the view changes.
  Every cell carries its own address on the left and its value on the right, so
  no offset has to be counted, and the header still names each column's base
  address (`00000` style). The sheet sizes to its content instead of stretching
  across the pane.
- **A communication view shows the wire.** Every read and write captures the
  complete MBAP frames it exchanged; the `Frames` drawer lists them newest first
  with a TX/RX marker and the slave id and function code (or the exception code
  when the device rejected the request). Retried requests and exception
  responses are both recorded, which is what makes a failing address diagnosable
  without a separate sniffing tool.
- **Connection form asks for a workspace name only.** Host, port, slave id and
  timeout belong to the devices added inside the workbench, so the host dialog no
  longer asks for values the user has not looked up. A workbench opened with no
  connection still works (`standalone` in the header).
- **Devices and ranges are managed in the workbench.** Each device is an
  endpoint with its own session and status; each range is one contiguous block
  over coils, discrete inputs, holding registers or input registers with its own
  data type, byte order, word order, format and scan interval. A new range reads
  ten addresses.
- **Editing a definition takes effect immediately.** Changing device, area,
  start, quantity or data type issues a fresh read itself; a wider data type
  fetches the extra registers instead of leaving half the grid empty. Editing an
  endpoint re-dials the session.
- **Writes are explicit.** Double-click a holding register or coil, type, press
  `Enter`. Read-only areas reject writes in the backend as well.
- **New icon.** The official Modbus mark as a 512×512 vector SVG: the gear and
  the blue wordmark on a transparent background, with no tile behind them.

## Permissions, data access, and network access

Manifest permissions: `host.ai`, `host.storage`.

- `host.ai` — publishes the workbench's AI recommendations and lets the DBX
  Agent call the plugin's read-only `modbus_read` tool after the user enables
  built-in AI tools in Plugin Center. The same tools are declared for the
  external DBX MCP server: reads at `access: read`, writes and device management
  at `access: write`, each also gated on a `confirm: true` argument. The plugin
  never calls a model itself.
- `host.storage` — persists the user's devices and range configurations. Live
  register values are deliberately not persisted.
- **Network** — outbound Modbus TCP to the `host:port` the user typed into a
  device inside the workbench (port 502 by default). Nothing else is contacted:
  no telemetry, no update check, no third-party APIs.
- **Credentials** — none. No username or password field, nothing written to the
  DBX Secret Store.
- **Filesystem** — the plugin reads no user files and writes none; the workbench
  uses `host.storage` instead of `localStorage`.

## Native sidecar behavior

Yes — a Rust sidecar (`bin/<target>/dbx-plugin-modbus`), one binary per platform,
built from `backend/src`.

- Transport: `stdio-jsonl` over stdin/stdout. No listening sockets, no ports.
- Filesystem: no reads or writes; no data directory.
- Subprocesses: none.
- Network: only the outbound Modbus TCP sockets described above.
- Dependencies: `std::net`, `std::sync`, `std::time` and `serde_json` — no TLS
  stack, no async runtime, no platform-specific crate.

## License

MIT (see `LICENSE`, shipped inside the package).

## Homepage or support URL

https://github.com/bobocha214/dbx-plugin-modbus

## Confirmation

- [x] The candidate packages are unsigned and match the disclosed source tag.
- [x] I have not included private keys, tokens, credentials, or proprietary data.
- [x] The candidates are listed in `candidates/io.github.yuzhi.modbus.json`;
      `plugins/` and `catalog/` were not edited manually.
- [x] `verified` is left to the maintainers.

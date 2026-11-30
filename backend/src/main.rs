//! DBX sidecar for the Modbus TCP industrial protocol.
//!
//! `modbus-tcp` — a hand-written Modbus TCP client ([`modbus`]).
//!
//! DBX calls `PluginHandler::handle` on plain worker threads, so blocking
//! sockets are safe here.

mod modbus;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dbx_plugin_sdk::{
    PluginEmitter, PluginError, PluginHandler, PluginMetadata, PluginServer, RequestContext,
};
use serde_json::{json, Value};

use modbus::{area_function_codes, decode_registers, encode_value, register_count, ModbusSession, WireFrame};

const PLUGIN_ID: &str = "io.github.yuzhi.modbus";
const PLUGIN_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Serialises the frames captured during one exchange so the workbench can show
/// them verbatim in its communication view.
fn frames_json(frames: &[WireFrame]) -> Value {
    Value::Array(
        frames
            .iter()
            .map(|frame| json!({ "dir": frame.dir, "hex": frame.hex() }))
            .collect(),
    )
}

/// Maximum number of read tasks accepted in a single `modbus/read` call.
const MAX_READ_TASKS: usize = 64;
/// Maximum number of write operations accepted in a single `modbus/write` call.
const MAX_WRITE_TASKS: usize = 32;

/// Tool names advertised through `mcp/tools`. Only the first and third are
/// read-only; the others mutate a device or a register and must be confirmed.
const MCP_TOOLS: [&str; 5] = [
    "modbus_read",
    "modbus_write",
    "modbus_list_devices",
    "modbus_create_device",
    "modbus_configure_device",
];
const MCP_MUTATING_TOOLS: [&str; 3] =
    ["modbus_write", "modbus_create_device", "modbus_configure_device"];

/// Told to the host when a connection-level action needs an address that the
/// connection does not carry. Creating a workspace asks for a name only — the
/// host, port and slave id belong to the devices configured in the workbench.
const NO_HOST_MESSAGE: &str = "This Modbus workspace has no address of its own. Open the Modbus workbench, add a device with its host and port, and connect it there.";

/// Byte order, word order and unit id captured when a session opened. The
/// connection form no longer collects them, so these fall back to the classic
/// defaults and the workbench names them explicitly on every read and write.
type ModbusDefaults = (String, String, u8);

/// A workbench device definition. The UI owns persistence in `host.storage`;
/// the sidecar keeps a mirror so MCP calls can create and configure devices
/// without reaching into the UI's storage. The workbench pulls this mirror on
/// boot and writes its own definitions back on every edit.
#[derive(Clone, Debug, PartialEq)]
struct DeviceConfig {
    id: String,
    name: String,
    host: String,
    port: u16,
    unit_id: u8,
    timeout_ms: u64,
    byte_order: String,
    word_order: String,
}

impl DeviceConfig {
    fn from_value(value: &Value) -> Result<Self, String> {
        let id = value.get("id").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if id.is_empty() {
            return Err("a device needs an id".to_string());
        }
        let port = value
            .get("port")
            .and_then(Value::as_u64)
            .unwrap_or(502)
            .clamp(1, 65_535) as u16;
        let unit_id = value
            .get("unitId")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            .min(255) as u8;
        let timeout_ms = value
            .get("timeoutMs")
            .and_then(Value::as_u64)
            .unwrap_or(3000)
            .clamp(200, 120_000);
        Ok(Self {
            id,
            name: value.get("name").and_then(Value::as_str).unwrap_or("").trim().to_string(),
            host: value.get("host").and_then(Value::as_str).unwrap_or("").trim().to_string(),
            port,
            unit_id,
            timeout_ms,
            byte_order: value
                .get("byteOrder")
                .and_then(Value::as_str)
                .unwrap_or("ABCD")
                .to_string(),
            word_order: value
                .get("wordOrder")
                .and_then(Value::as_str)
                .unwrap_or("big")
                .to_string(),
        })
    }

    fn to_value(&self) -> Value {
        json!({
            "id": self.id,
            "name": self.name,
            "host": self.host,
            "port": self.port,
            "unitId": self.unit_id,
            "timeoutMs": self.timeout_ms,
            "byteOrder": self.byte_order,
            "wordOrder": self.word_order,
        })
    }
}

/// Device sessions are opened by the workbench itself, one per device in its
/// list, so they are keyed distinctly from the connection DBX opened. The host
/// never guesses at these ids, and `modbus/read` resolves either kind the same
/// way.
const DEVICE_PREFIX: &str = "device:";

fn device_key(device_id: &str) -> String {
    format!("{DEVICE_PREFIX}{device_id}")
}

/// Splits a `host:port` endpoint. Splitting on the last colon keeps an IPv6
/// literal such as `[::1]:502` in one piece.
fn split_endpoint(endpoint: &str) -> (String, u16) {
    match endpoint.rsplit_once(':') {
        Some((host, port)) => (host.to_string(), port.parse::<u16>().unwrap_or(502)),
        None => (endpoint.to_string(), 502),
    }
}

enum Session {
    Modbus(ModbusSession),
}

struct Plugin {
    sessions: Mutex<HashMap<String, Arc<Session>>>,
    /// Byte order, word order and unit id captured when the connection opened.
    defaults: Mutex<HashMap<String, ModbusDefaults>>,
    /// Which workbench device an AI call for a host connection should read.
    /// The host only knows its own connection id; devices are keyed `device:*`.
    active_devices: Mutex<HashMap<String, String>>,
    /// Mirror of the workbench's device definitions, so MCP tools can see and
    /// manage devices the UI created and the UI can pick up MCP-created ones.
    devices: Mutex<HashMap<String, DeviceConfig>>,
}

impl Plugin {
    fn new() -> Result<Self, String> {
        Ok(Self {
            sessions: Mutex::new(HashMap::new()),
            defaults: Mutex::new(HashMap::new()),
            active_devices: Mutex::new(HashMap::new()),
            devices: Mutex::new(HashMap::new()),
        })
    }

    fn lookup(&self, connection_id: &str) -> Result<Arc<Session>, PluginError> {
        let sessions = self
            .sessions
            .lock()
            .map_err(|_| PluginError::new(-32000, "Session registry is poisoned"))?;
        sessions.get(connection_id).cloned().ok_or_else(|| {
            PluginError::new(
                -32002,
                format!("Connection {connection_id} is not open in this plugin"),
            )
        })
    }

    fn store(
        &self,
        connection_id: String,
        session: Session,
        defaults: Option<ModbusDefaults>,
    ) -> Result<(), PluginError> {
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| PluginError::new(-32000, "Session registry is poisoned"))?;
        sessions.insert(connection_id.clone(), Arc::new(session));
        drop(sessions);
        if let Some(defaults) = defaults {
            if let Ok(mut map) = self.defaults.lock() {
                map.insert(connection_id, defaults);
            }
        }
        Ok(())
    }

    fn drop_session(&self, connection_id: &str) -> Option<Arc<Session>> {
        if let Ok(mut map) = self.defaults.lock() {
            map.remove(connection_id);
        }
        self.sessions
            .lock()
            .ok()
            .and_then(|mut sessions| sessions.remove(connection_id))
    }

    fn modbus_defaults_for(&self, connection_id: &str) -> ModbusDefaults {
        self.defaults
            .lock()
            .ok()
            .and_then(|map| map.get(connection_id).cloned())
            .unwrap_or_else(|| ("ABCD".to_string(), "big".to_string(), 1))
    }

    /// Routes an AI tool call bound to a host connection to the device the
    /// workbench currently has focused. No session is opened here; the workbench
    /// still owns device connections, so a closed device simply cannot be read.
    fn bind(&self, connection_id: String, device_id: &str) -> Result<bool, PluginError> {
        if connection_id.trim().is_empty() || device_id.trim().is_empty() {
            return Ok(false);
        }
        let mut map = self
            .active_devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device binding is poisoned"))?;
        map.insert(connection_id, device_key(device_id));
        Ok(true)
    }

    fn has_session(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .map(|sessions| sessions.contains_key(session_id))
            .unwrap_or(false)
    }

    /// Direct session first (a legacy connection with its own endpoint), then
    /// the workbench device bound to this host connection.
    fn bound_session_id(&self, connection_id: &str) -> Option<String> {
        if self.has_session(connection_id) {
            return Some(connection_id.to_string());
        }
        let target = self
            .active_devices
            .lock()
            .ok()?
            .get(connection_id)
            .cloned()?;
        if self.has_session(&target) { Some(target) } else { None }
    }

    /// A standalone workbench has no host connection id to bind, but one open
    /// device is unambiguous. More than one device needs an explicit binding.
    fn only_device_session(&self) -> Option<String> {
        let sessions = self.sessions.lock().ok()?;
        let mut keys = sessions.keys().filter(|key| key.as_str().starts_with(DEVICE_PREFIX));
        let first = (*keys.next()?).clone();
        if keys.next().is_some() { None } else { Some(first) }
    }

    /// Merges device definitions into the mirror.
    ///
    /// `replace` is the boot-time path: the workbench sends its full list and
    /// the two sides converge without a storage API in the sidecar. `merge` is
    /// the edit path: the workbench only pushes what it touched, because a full
    /// replace would delete a device an MCP client created while the workbench
    /// page was open and had not seen it yet.
    ///
    /// A device with no host is still kept (the workbench allows an unfinished
    /// draft), but it is never dialled.
    fn sync_devices(&self, values: &[Value], replace: bool) -> Result<usize, PluginError> {
        let mut parsed: Vec<DeviceConfig> = Vec::new();
        for value in values {
            parsed.push(DeviceConfig::from_value(value).map_err(|error| {
                PluginError::new(-32602, format!("Invalid device definition: {error}"))
            })?);
        }
        let mut map = self
            .devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device registry is poisoned"))?;
        if replace {
            map.clear();
        }
        for device in parsed {
            map.insert(device.id.clone(), device);
        }
        Ok(map.len())
    }

    fn list_devices(&self) -> Result<Vec<Value>, PluginError> {
        let map = self
            .devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device registry is poisoned"))?;
        let mut values: Vec<Value> = map.values().map(DeviceConfig::to_value).collect();
        values.sort_by(|a, b| {
            a.get("id").and_then(Value::as_str).unwrap_or("")
                .cmp(b.get("id").and_then(Value::as_str).unwrap_or(""))
        });
        Ok(values)
    }

    fn get_device(&self, id: &str) -> Result<Option<DeviceConfig>, PluginError> {
        let map = self
            .devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device registry is poisoned"))?;
        Ok(map.get(id).cloned())
    }

    fn put_device(&self, device: DeviceConfig) -> Result<(), PluginError> {
        let mut map = self
            .devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device registry is poisoned"))?;
        map.insert(device.id.clone(), device);
        Ok(())
    }

    fn remove_device(&self, id: &str) -> Result<bool, PluginError> {
        let mut map = self
            .devices
            .lock()
            .map_err(|_| PluginError::new(-32000, "Device registry is poisoned"))?;
        Ok(map.remove(id).is_some())
    }

    /// Opens a device from its definition. Shared by the workbench's
    /// `modbus/open` and the MCP create/configure tools so both probe and bind
    /// identically. An empty host only stores the definition — never dials.
    fn open_config(&self, device: &DeviceConfig, connection_id: Option<&str>) -> Result<Value, PluginError> {
        let key = device_key(&device.id);
        if let Some(connection_id) = connection_id.filter(|id| !id.is_empty()) {
            self.bind(connection_id.to_string(), &device.id)?;
        }
        if let Some(previous) = self.drop_session(&key) {
            let Session::Modbus(session) = previous.as_ref();
            session.disconnect();
        }
        if device.host.is_empty() {
            return Ok(json!({
                "success": false,
                "message": "Device has no host; definition saved but not connected."
            }));
        }
        let session = ModbusSession::new(
            &device.host,
            device.port,
            Duration::from_millis(device.timeout_ms),
        );
        let endpoint = session.endpoint();
        let started = Instant::now();
        let probe = session.probe();
        let latency_ms = started.elapsed().as_millis() as u64;
        match probe {
            Ok((_, note)) => {
                self.store(
                    key,
                    Session::Modbus(session),
                    Some((device.byte_order.clone(), device.word_order.clone(), device.unit_id)),
                )?;
                Ok(json!({
                    "success": true,
                    "endpoint": endpoint,
                    "latencyMs": latency_ms,
                    "message": format!("{endpoint} reachable; {note}"),
                }))
            }
            Err(error) => Ok(json!({
                "success": false,
                "endpoint": endpoint,
                "latencyMs": latency_ms,
                "message": format!("Cannot reach {endpoint}: {error}"),
            })),
        }
    }
}

// ---------------------------------------------------------------------------
// Connection payload helpers
//
// DBX sends the saved connection as a JSON snapshot. Fields bound to standard
// bindings land on the top level (host/port/username/...); provider fields bound
// to `config` are nested under `external_config`. Read both so the plugin keeps
// working if the host flattens one of them.
// ---------------------------------------------------------------------------

pub fn field<'a>(connection: &'a Value, key: &str) -> Option<&'a Value> {
    connection
        .get(key)
        .or_else(|| connection.get("external_config").and_then(|config| config.get(key)))
        // Fields bound to `secret` are delivered in a separate bucket so plain
        // config dumps never contain them.
        .or_else(|| {
            connection
                .get("connection_secrets")
                .and_then(|secrets| secrets.get(key))
        })
}

pub fn text_field(connection: &Value, key: &str) -> Option<String> {
    field(connection, key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Request parameters, as opposed to connection snapshot fields.
fn param_text(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn param_u64(params: &Value, key: &str) -> Option<u64> {
    params.get(key).and_then(Value::as_u64)
}

pub fn number_field(connection: &Value, key: &str) -> Option<u64> {
    field(connection, key).and_then(|value| {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.trim().parse().ok()))
            .or_else(|| value.as_f64().map(|number| number as u64))
    })
}

fn connection_object(params: &Value) -> Result<&Value, PluginError> {
    params
        .get("connection")
        .ok_or_else(|| PluginError::new(-32602, "Missing connection payload"))
}

fn connection_id(params: &Value) -> Result<String, PluginError> {
    connection_object(params)?
        .get("id")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| PluginError::new(-32602, "Missing connection id"))
}

/// Connection id for calls made *after* connect.
///
/// Lifecycle requests (`connection/test|connect|disconnect`) carry a connection
/// snapshot, but every later call only carries a bare `connectionId`, because
/// the frontend refers to the session the backend already established.
fn target_connection_id(params: &Value) -> Result<String, PluginError> {
    params
        .get("connectionId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| {
            params
                .get("connection")
                .and_then(|connection| connection.get("id"))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| PluginError::new(-32602, "Missing connectionId"))
}

/// Resolves the provider type the host asked for.
///
/// DBX serialises a saved connection as `db_type: "plugin"` (always), plus
/// `plugin_connection_type` carrying the manifest `database_type` and
/// `plugin_connection_provider` carrying the contribution id. Older/other hosts
/// have shipped the bare `database_type` / `databaseType` / `dbType` spellings,
/// so every form is accepted — but the plugin-specific keys come first, because
/// `database_type` on its own says nothing useful.
fn provider_of(connection: &Value) -> String {
    for key in ["plugin_connection_type", "pluginConnectionType"] {
        if let Some(value) = connection.get(key).and_then(Value::as_str) {
            if !value.trim().is_empty() {
                return value.trim().to_string();
            }
        }
    }
    // A contribution id always reads `com.example.plugin.<kind>`; the last
    // segment is the database type the manifest declared.
    for key in ["plugin_connection_provider", "pluginConnectionProvider"] {
        if let Some(value) = connection.get(key).and_then(Value::as_str) {
            if let Some(kind) = value.trim().rsplit('.').next() {
                if !kind.is_empty() {
                    return kind.to_string();
                }
            }
        }
    }
    for key in ["database_type", "databaseType", "dbType"] {
        if let Some(value) = connection.get(key).and_then(Value::as_str) {
            if !value.trim().is_empty() {
                return value.trim().to_string();
            }
        }
    }
    String::new()
}

/// Endpoint DBX resolved for this connection, after any SSH tunnel or proxy.
fn runtime_endpoint(params: &Value) -> (Option<String>, Option<u16>) {
    let runtime = params.get("runtime");
    let host = runtime
        .and_then(|value| value.get("host"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let port = runtime
        .and_then(|value| value.get("port"))
        .and_then(Value::as_u64)
        .map(|value| value as u16);
    (host, port)
}

/// Address a host-side connection resolves to, if it has one.
///
/// The connection form no longer asks for a host: a workspace is created empty
/// and the devices inside it own the addresses. So "no host" is a normal state
/// rather than a typo, and both `test` and `connect` have to say so instead of
/// dialling a placeholder address.
fn connection_host(connection: &Value, params: &Value) -> Option<(String, u16)> {
    let (runtime_host, runtime_port) = runtime_endpoint(params);
    let host = runtime_host
        .or_else(|| text_field(connection, "host"))
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())?;
    let port = runtime_port
        .or_else(|| number_field(connection, "port").map(|value| value as u16))
        // A connection saved without a port field serialises as 0.
        .filter(|value| *value > 0)
        .unwrap_or(502);
    Some((host, port))
}

fn modbus_session(connection: &Value, params: &Value) -> Result<ModbusSession, String> {
    let (host, port) = connection_host(connection, params)
        .ok_or_else(|| NO_HOST_MESSAGE.to_string())?;
    let timeout_ms = number_field(connection, "timeout_ms")
        .unwrap_or(3000)
        .clamp(200, 120_000);
    Ok(ModbusSession::new(host, port, Duration::from_millis(timeout_ms)))
}

fn modbus_defaults(connection: &Value) -> ModbusDefaults {
    let byte_order = text_field(connection, "byte_order").unwrap_or_else(|| "ABCD".to_string());
    let word_order = text_field(connection, "word_order").unwrap_or_else(|| "big".to_string());
    let unit_id = number_field(connection, "unit_id").unwrap_or(1).min(255) as u8;
    (byte_order, word_order, unit_id)
}


// ---------------------------------------------------------------------------
// Modbus operations
// ---------------------------------------------------------------------------

fn read_task(session: &ModbusSession, task: &Value, defaults: &ModbusDefaults) -> Value {
    // Every result carries the wire frames the exchange produced, so the
    // workbench's communication view shows exactly what backed each value.
    let mut frames: Vec<WireFrame> = Vec::new();
    let mut result = read_task_inner(session, task, defaults, &mut frames);
    if let Some(object) = result.as_object_mut() {
        object.insert("frames".to_string(), frames_json(&frames));
    }
    result
}

fn read_task_inner(
    session: &ModbusSession,
    task: &Value,
    defaults: &ModbusDefaults,
    frames: &mut Vec<WireFrame>,
) -> Value {
    let (default_byte_order, default_word_order, default_unit) = defaults;
    let unit_id = task
        .get("unitId")
        .and_then(Value::as_u64)
        .map(|value| value.min(255) as u8)
        .unwrap_or(*default_unit);
    let area = task.get("area").and_then(Value::as_str).unwrap_or("holding");
    let address = task.get("address").and_then(Value::as_u64).unwrap_or(0) as u16;
    let data_type = task.get("dataType").and_then(Value::as_str).unwrap_or("uint16");
    let byte_order = task
        .get("byteOrder")
        .and_then(Value::as_str)
        .unwrap_or(default_byte_order);
    let word_order = task
        .get("wordOrder")
        .and_then(Value::as_str)
        .unwrap_or(default_word_order);

    let read_code = match area_function_codes(area) {
        Ok((read_code, _)) => read_code,
        Err(error) => return json!({ "ok": false, "error": error }),
    };

    match read_code {
        modbus::FC_READ_COILS | modbus::FC_READ_DISCRETE_INPUTS => {
            let quantity = task
                .get("quantity")
                .and_then(Value::as_u64)
                .unwrap_or(1)
                .clamp(1, 2000) as u16;
            match session.read_bits(unit_id, read_code, address, quantity, frames) {
                Ok(bits) => json!({
                    "ok": true,
                    "unitId": unit_id,
                    "area": area,
                    "address": address,
                    "plcAddress": modbus::plc_address(area, address),
                    "quantity": quantity,
                    "values": bits,
                }),
                Err(error) => json!({ "ok": false, "error": error }),
            }
        }
        modbus::FC_READ_HOLDING_REGISTERS | modbus::FC_READ_INPUT_REGISTERS => {
            // `quantity` arrives as a register count (the UI multiplies its
            // value/element count by `register_count(data_type)`). A wide type
            // can exceed the 125-register PDU limit, so read in chunks.
            let quantity = match task.get("quantity").and_then(Value::as_u64) {
                Some(value) => value.clamp(1, 2000),
                None => register_count(data_type).unwrap_or(1) as u64,
            } as u16;
            match session.read_registers_chunked(unit_id, read_code, address, quantity, frames) {
                Ok(registers) => {
                    let value = decode_registers(&registers, data_type, byte_order, word_order).ok();
                    json!({
                        "ok": true,
                        "unitId": unit_id,
                        "area": area,
                        "address": address,
                        "plcAddress": modbus::plc_address(area, address),
                        "quantity": quantity,
                        "dataType": data_type,
                        "byteOrder": byte_order,
                        "wordOrder": word_order,
                        "value": value,
                        "registers": registers,
                    })
                }
                Err(error) => json!({ "ok": false, "error": error }),
            }
        }
        other => json!({ "ok": false, "error": format!("unsupported read function code {other}") }),
    }
}

fn write_task(session: &ModbusSession, task: &Value, defaults: &ModbusDefaults) -> Value {
    let mut frames: Vec<WireFrame> = Vec::new();
    let mut result = write_task_inner(session, task, defaults, &mut frames);
    if let Some(object) = result.as_object_mut() {
        object.insert("frames".to_string(), frames_json(&frames));
    }
    result
}

fn write_task_inner(
    session: &ModbusSession,
    task: &Value,
    defaults: &ModbusDefaults,
    frames: &mut Vec<WireFrame>,
) -> Value {
    let (default_byte_order, default_word_order, default_unit) = defaults;
    let unit_id = task
        .get("unitId")
        .and_then(Value::as_u64)
        .map(|value| value.min(255) as u8)
        .unwrap_or(*default_unit);
    let area = task.get("area").and_then(Value::as_str).unwrap_or("holding");
    let address = task.get("address").and_then(Value::as_u64).unwrap_or(0) as u16;
    let byte_order = task
        .get("byteOrder")
        .and_then(Value::as_str)
        .unwrap_or(default_byte_order);
    let word_order = task
        .get("wordOrder")
        .and_then(Value::as_str)
        .unwrap_or(default_word_order);

    match area_function_codes(area) {
        Ok((modbus::FC_READ_COILS, _)) => {
            write_coils(session, task, unit_id, address, area, frames)
        }
        Ok((modbus::FC_READ_HOLDING_REGISTERS, _)) => {
            write_registers(session, task, unit_id, address, area, byte_order, word_order, frames)
        }
        Ok(_) => json!({
            "ok": false,
            "error": format!("area \"{area}\" is read-only (discrete inputs and input registers cannot be written)"),
        }),
        Err(error) => json!({ "ok": false, "error": error }),
    }
}

fn write_coils(
    session: &ModbusSession,
    task: &Value,
    unit_id: u8,
    address: u16,
    area: &str,
    frames: &mut Vec<WireFrame>,
) -> Value {
    let result = if let Some(values) = task.get("values").and_then(Value::as_array) {
        let bits: Result<Vec<bool>, String> = values
            .iter()
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| "coil values must be true or false".to_string())
            })
            .collect();
        match bits {
            Ok(bits) => session
                .write_multiple_coils(unit_id, address, &bits, frames)
                .map(|_| bits.len()),
            Err(error) => return json!({ "ok": false, "error": error }),
        }
    } else if let Some(value) = task.get("value").and_then(Value::as_bool) {
        session
            .write_single_coil(unit_id, address, value, frames)
            .map(|_| 1usize)
    } else {
        return json!({ "ok": false, "error": "a coil write needs value or values" });
    };

    match result {
        Ok(count) => json!({
            "ok": true,
            "unitId": unit_id,
            "area": area,
            "address": address,
            "plcAddress": modbus::plc_address(area, address),
            "written": count,
        }),
        Err(error) => json!({ "ok": false, "error": error }),
    }
}

fn write_registers(
    session: &ModbusSession,
    task: &Value,
    unit_id: u8,
    address: u16,
    area: &str,
    byte_order: &str,
    word_order: &str,
    frames: &mut Vec<WireFrame>,
) -> Value {
    // `raw: true` writes the values array as literal 16-bit registers, which is
    // what the register table in the workbench uses. Otherwise every value is
    // encoded with the requested data type and byte order.
    let raw = task.get("raw").and_then(Value::as_bool).unwrap_or(false);
    let data_type = task.get("dataType").and_then(Value::as_str).unwrap_or("uint16");

    let registers: Result<Vec<u16>, String> = if raw {
        let Some(values) = task.get("values").and_then(Value::as_array) else {
            return json!({ "ok": false, "error": "a raw register write needs a values array" });
        };
        values
            .iter()
            .map(|value| {
                value
                    .as_u64()
                    .filter(|number| *number <= u16::MAX as u64)
                    .map(|number| number as u16)
                    .ok_or_else(|| "raw register values must be 0..65535".to_string())
            })
            .collect()
    } else if let Some(values) = task.get("values").and_then(Value::as_array) {
        let mut encoded = Vec::new();
        for value in values {
            match encode_value(value, data_type, byte_order, word_order) {
                Ok(mut registers) => encoded.append(&mut registers),
                Err(error) => return json!({ "ok": false, "error": error }),
            }
        }
        Ok(encoded)
    } else if let Some(value) = task.get("value") {
        encode_value(value, data_type, byte_order, word_order)
    } else {
        return json!({ "ok": false, "error": "a register write needs value or values" });
    };

    let registers = match registers {
        Ok(registers) => registers,
        Err(error) => return json!({ "ok": false, "error": error }),
    };
    if registers.is_empty() || registers.len() > 123 {
        return json!({
            "ok": false,
            "error": format!(
                "a register write takes 1..=123 registers, got {}",
                registers.len()
            ),
        });
    }

    let result = if registers.len() == 1 {
        session
            .write_single_register(unit_id, address, registers[0], frames)
            .map(|_| 1usize)
    } else {
        session
            .write_multiple_registers(unit_id, address, &registers, frames)
            .map(|_| registers.len())
    };

    match result {
        Ok(count) => json!({
            "ok": true,
            "unitId": unit_id,
            "area": area,
            "address": address,
            "plcAddress": modbus::plc_address(area, address),
            "dataType": data_type,
            "registers": registers,
            "written": count,
        }),
        Err(error) => json!({ "ok": false, "error": error }),
    }
}

// ---------------------------------------------------------------------------
// Request dispatch
// ---------------------------------------------------------------------------

impl PluginHandler for Plugin {
    fn handle(
        &self,
        _context: RequestContext,
        method: &str,
        params: Value,
        emitter: &PluginEmitter,
    ) -> Result<Value, PluginError> {
        match method {
            "connection/test" => self.test_connection(&params, emitter),
            "connection/connect" => self.connect(&params, emitter),
            "connection/disconnect" => self.disconnect(&params),
            "modbus/read" => self.modbus_read(&params),
            "modbus/write" => self.modbus_write(&params),
            // Device sessions: the workbench keeps a list of devices and opens
            // one session per device, rather than being limited to the single
            // endpoint DBX passed in when the workbench was opened.
            "modbus/open" => self.modbus_open(&params),
            "modbus/close" => self.modbus_close(&params),
            "modbus/bind" => self.modbus_bind(&params),
            "modbus/devices" => self.modbus_devices(),
            "modbus/config" => self.modbus_config(&params),
            "modbus/connection_info" => self.modbus_connection_info(&params),
            "mcp/tools" => Ok(self.mcp_tools()),
            "mcp/call" => self.mcp_call(&params),
            // Cheap identity probe, handy when debugging the sidecar wiring.
            "industrial/ping" => Ok(json!({
                "ok": true,
                "plugin": PLUGIN_ID,
                "version": PLUGIN_VERSION,
                "language": "rust",
                "openConnections": self
                    .sessions
                    .lock()
                    .map(|sessions| sessions.len())
                    .unwrap_or(0),
            })),
            _ => Err(PluginError::method_not_found(method)),
        }
    }
}

impl Plugin {
    fn test_connection(&self, params: &Value, _emitter: &PluginEmitter) -> Result<Value, PluginError> {
        let connection = connection_object(params)?;
        let provider = provider_of(connection);

        if provider != "modbus-tcp" && provider != "modbus" {
            return Err(PluginError::new(
                -32602,
                format!("Unsupported connection type \"{provider}\""),
            ));
        }

        let session = match modbus_session(connection, params) {
            Ok(session) => session,
            Err(error) => return Ok(json!({ "success": false, "message": error })),
        };
        // A Modbus exception on the probe address still proves the endpoint
        // answers, so it is reported as a note rather than a failure.
        let probe = session.probe();
        session.disconnect();
        Ok(match probe {
            Ok((_, note)) => json!({
                "success": true,
                "message": format!("Modbus TCP reachable on {}; {note}", session.endpoint()),
            }),
            Err(error) => json!({
                "success": false,
                "message": format!("Cannot reach {}: {error}", session.endpoint()),
            }),
        })
    }

    fn connect(&self, params: &Value, _emitter: &PluginEmitter) -> Result<Value, PluginError> {
        let connection = connection_object(params)?;
        let connection_id = connection_id(params)?;
        let provider = provider_of(connection);

        // Connect is idempotent: drop any session already held for this id.
        if let Some(previous) = self.drop_session(&connection_id) {
            let Session::Modbus(session) = previous.as_ref();
            session.disconnect();
        }


        if provider == "modbus-tcp" || provider == "modbus" {
            // A workspace with no address of its own is the normal case now: the
            // devices inside the workbench own the addresses, so opening it is
            // not an error and the message says where the address belongs. With
            // an address, the store is lazy: the socket is opened on the first
            // read, which reconnects transparently once the device is actually
            // there. Reachability is reported in `connected` rather than
            // blocking the page when the IP is not answering.
            let session = match modbus_session(connection, params) {
                Ok(session) => session,
                Err(error) => return Ok(json!({ "success": true, "connected": false, "message": error })),
            };
            let endpoint = session.endpoint();
            let defaults = modbus_defaults(connection);
            let probe = session.probe();
            self.store(connection_id, Session::Modbus(session), Some(defaults))?;
            return Ok(match probe {
                Ok((_, note)) => json!({
                    "success": true,
                    "connected": true,
                    "message": format!("Connected to {endpoint}; {note}")
                }),
                Err(error) => json!({
                    "success": true,
                    "connected": false,
                    "message": format!(
                        "Endpoint not reachable yet: {error}. The workbench is open — configure the address and reconnect. Reads will automatically connect once the device answers."
                    ),
                }),
            });
        }

        Err(PluginError::new(
            -32602,
            format!("Unsupported connection type \"{provider}\""),
        ))
    }

    fn disconnect(&self, params: &Value) -> Result<Value, PluginError> {
        let connection_id = connection_id(params)?;
        if let Ok(mut map) = self.active_devices.lock() {
            map.remove(&connection_id);
        }
        match self.drop_session(&connection_id) {
            Some(session) => {
                let Session::Modbus(session) = session.as_ref();
                session.disconnect();
                Ok(json!({ "success": true }))
            }
            // Disconnect must be idempotent.
            None => Ok(json!({ "success": true })),
        }
    }

    fn modbus_read(&self, params: &Value) -> Result<Value, PluginError> {
        let connection_id = target_connection_id(params)?;
        let session = self.lookup(&connection_id)?;
        let Session::Modbus(session) = session.as_ref();

        let tasks = params
            .get("tasks")
            .and_then(Value::as_array)
            .cloned()
            .or_else(|| params.get("task").map(|task| vec![task.clone()]))
            .ok_or_else(|| PluginError::new(-32602, "Missing tasks"))?;
        if tasks.is_empty() || tasks.len() > MAX_READ_TASKS {
            return Err(PluginError::new(
                -32602,
                format!("A read takes 1..={MAX_READ_TASKS} tasks"),
            ));
        }

        let defaults = self.modbus_defaults_for(&connection_id);
        let results: Vec<Value> = tasks
            .iter()
            .map(|task| read_task(session, task, &defaults))
            .collect();
        Ok(json!({ "results": results }))
    }

    /// Points an AI tool call bound to this host connection at the device the
    /// workbench is currently showing. This is only routing metadata: it must
    /// never open a socket, because discovery calls can reach the sidecar
    /// without the user having asked for any work.
    fn modbus_bind(&self, params: &Value) -> Result<Value, PluginError> {
        let connection_id = param_text(params, "connectionId").unwrap_or_default();
        let device_id = param_text(params, "deviceId").unwrap_or_default();
        let bound = self.bind(connection_id, &device_id)?;
        Ok(json!({ "success": true, "bound": bound }))
    }

    /// Opens (or re-opens) a device session and reports whether the endpoint
    /// actually answers, with the round-trip it took.
    ///
    /// Probing here rather than at first read means a mistyped IP is a failure
    /// the device list can show immediately, instead of a read that fails later
    /// with no obvious cause.
    fn modbus_open(&self, params: &Value) -> Result<Value, PluginError> {
        let device_id = param_text(params, "deviceId")
            .ok_or_else(|| PluginError::new(-32602, "Missing deviceId"))?;
        let host = param_text(params, "host")
            .ok_or_else(|| PluginError::new(-32602, "Missing host"))?;
        let mut definition = DeviceConfig {
            id: device_id,
            name: param_text(params, "name").unwrap_or_default(),
            host,
            port: param_u64(params, "port").unwrap_or(502).clamp(1, 65_535) as u16,
            unit_id: param_u64(params, "unitId").unwrap_or(1).min(255) as u8,
            timeout_ms: param_u64(params, "timeoutMs").unwrap_or(3000).clamp(200, 120_000),
            byte_order: param_text(params, "byteOrder").unwrap_or_else(|| "ABCD".to_string()),
            word_order: param_text(params, "wordOrder").unwrap_or_else(|| "big".to_string()),
        };
        // Keep the mirror in step so an MCP client knows this device exists even
        // before the UI has pushed its own list.
        if let Ok(Some(existing)) = self.get_device(&definition.id) {
            if definition.name.is_empty() { definition.name = existing.name; }
        }
        self.put_device(definition.clone())?;
        self.open_config(&definition, param_text(params, "connectionId").as_deref())
    }

    fn modbus_close(&self, params: &Value) -> Result<Value, PluginError> {
        let device_id = param_text(params, "deviceId")
            .ok_or_else(|| PluginError::new(-32602, "Missing deviceId"))?;
        let key = device_key(&device_id);
        if let Ok(mut map) = self.active_devices.lock() {
            map.retain(|_, target| target.as_str() != key.as_str());
        }
        let closed = match self.drop_session(&key) {
            Some(session) => {
                let Session::Modbus(session) = session.as_ref();
                session.disconnect();
                true
            }
            None => false,
        };
        // `remove: true` is the workbench deleting the device; a plain close
        // only drops the socket and keeps the definition.
        let removed = if params.get("remove").and_then(Value::as_bool).unwrap_or(false) {
            self.remove_device(&device_id)?
        } else {
            false
        };
        Ok(json!({ "success": true, "closed": closed, "removed": removed }))
    }

    /// The device mirror. The UI pushes its device definitions here (with
    /// `merge: true` after an edit, so a device an MCP client just created is
    /// not wiped) and pulls them back without `devices`, which is how the
    /// workbench sees devices it did not create itself.
    fn modbus_config(&self, params: &Value) -> Result<Value, PluginError> {
        if let Some(values) = params.get("devices").and_then(Value::as_array) {
            let replace = !params
                .get("merge")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let count = self.sync_devices(values, replace)?;
            return Ok(json!({ "success": true, "count": count }));
        }
        Ok(json!({ "success": true, "devices": self.list_devices()? }))
    }

    /// Which devices currently hold an open session. The workbench asks on boot
    /// so a UI reload reuses the sockets the backend already has instead of
    /// reconnecting every device.
    fn modbus_devices(&self) -> Result<Value, PluginError> {
        // Collect the endpoints first, then read the defaults: holding the
        // session registry while taking the defaults lock would nest the two for
        // no reason.
        let mut found: Vec<(String, String)> = Vec::new();
        {
            let sessions = self
                .sessions
                .lock()
                .map_err(|_| PluginError::new(-32000, "Session registry is poisoned"))?;
            for (key, session) in sessions.iter() {
                let Some(device_id) = key.strip_prefix(DEVICE_PREFIX) else { continue };
                let Session::Modbus(session) = session.as_ref();
                found.push((device_id.to_string(), session.endpoint()));
            }
        }
        let devices: Vec<Value> = found
            .into_iter()
            .map(|(device_id, endpoint)| {
                let (_, _, unit_id) = self.modbus_defaults_for(&device_key(&device_id));
                json!({
                    "deviceId": device_id,
                    "endpoint": endpoint,
                    "unitId": unit_id,
                })
            })
            .collect();
        Ok(json!({ "devices": devices }))
    }

    /// The endpoint DBX opened this workbench against, so a fresh workbench can
    /// seed its device list from the saved connection instead of asking the user
    /// to retype the IP it already knows.
    fn modbus_connection_info(&self, params: &Value) -> Result<Value, PluginError> {
        let connection_id = target_connection_id(params)?;
        let session = self.lookup(&connection_id)?;
        let Session::Modbus(session) = session.as_ref();
        let endpoint = session.endpoint();
        let (host, port) = split_endpoint(&endpoint);
        let (_, _, unit_id) = self.modbus_defaults_for(&connection_id);
        Ok(json!({
            "host": host,
            "port": port,
            "unitId": unit_id,
            "endpoint": endpoint,
        }))
    }

    fn modbus_write(&self, params: &Value) -> Result<Value, PluginError> {
        let connection_id = target_connection_id(params)?;
        let session = self.lookup(&connection_id)?;
        let Session::Modbus(session) = session.as_ref();

        let writes = params
            .get("writes")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| PluginError::new(-32602, "Missing writes"))?;
        if writes.is_empty() || writes.len() > MAX_WRITE_TASKS {
            return Err(PluginError::new(
                -32602,
                format!("A write takes 1..={MAX_WRITE_TASKS} operations"),
            ));
        }

        let defaults = self.modbus_defaults_for(&connection_id);
        let results: Vec<Value> = writes
            .iter()
            .map(|task| write_task(session, task, &defaults))
            .collect();
        Ok(json!({ "results": results }))
    }



    /// Tools offered to the DBX AI assistant and the external MCP server.
    /// Mutating tools are deliberately not marked `readOnlyHint`, so the host
    /// asks the user for approval before they run.
    fn mcp_tools(&self) -> Value {
        json!({
            "tools": [
                {
                    "name": "modbus_read",
                    "description": "Read Modbus TCP coils, discrete inputs, holding registers or input registers from an open Modbus TCP connection. Returns the raw register values and, for registers, the value decoded with the requested data type and byte order.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "connectionId": {
                                "type": "string",
                                "description": "DBX plugin connection id. The host injects the bound connection; do not supply this argument."
                            },
                            "area": {
                                "type": "string",
                                "description": "Register area to read.",
                                "enum": ["coil", "discrete", "holding", "input"]
                            },
                            "address": {
                                "type": "integer",
                                "description": "Zero-based protocol address of the first item. The workbench prints the PLC label (holding offset 0 shows as 40001); pass the offset here, not the 4xxxx label.",
                                "minimum": 0,
                                "maximum": 65535
                            },
                            "quantity": {
                                "type": "integer",
                                "description": "Number of items to read. Defaults to the register count of the data type.",
                                "minimum": 1,
                                "maximum": 2000
                            },
                            "dataType": {
                                "type": "string",
                                "description": "Data type used to decode register values.",
                                "enum": ["uint16", "int16", "uint32", "int32", "float32", "uint64", "int64", "float64"]
                            },
                            "byteOrder": {
                                "type": "string",
                                "description": "Register byte order.",
                                "enum": ["ABCD", "BADC", "CDAB", "DCBA"]
                            },
                            "unitId": {
                                "type": "integer",
                                "description": "Modbus unit id (slave address). Defaults to the connection setting.",
                                "minimum": 0,
                                "maximum": 255
                            }
                        },
                        "required": ["area", "address"]
                    },
                    "annotations": { "readOnlyHint": true, "title": "Read Modbus TCP values" }
                },
                {
                    "name": "modbus_write",
                    "description": "Write values to Modbus TCP holding registers or coils on an open device. Discrete inputs and input registers are read-only. Set confirm to true to actually send the write; without it the call is refused. Writes change physical outputs on the device.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "connectionId": {
                                "type": "string",
                                "description": "DBX plugin connection id. The host injects the bound connection; do not supply this argument."
                            },
                            "deviceId": {
                                "type": "string",
                                "description": "Optional workbench device id to target. Defaults to the bound or only open device."
                            },
                            "area": {
                                "type": "string",
                                "description": "Area to write. Only coils and holding registers are writable.",
                                "enum": ["coil", "holding"]
                            },
                            "address": {
                                "type": "integer",
                                "description": "Zero-based protocol address of the first item. The workbench prints the PLC label (holding offset 0 shows as 40001); pass the offset here, not the 4xxxx label.",
                                "minimum": 0,
                                "maximum": 65535
                            },
                            "value": {
                                "description": "Single value. Boolean for coils; number for registers."
                            },
                            "values": {
                                "type": "array",
                                "description": "Multiple values for one write. Booleans for coils; numbers for registers."
                            },
                            "dataType": {
                                "type": "string",
                                "description": "How to encode register values.",
                                "enum": ["uint16", "int16", "uint32", "int32", "float32", "uint64", "int64", "float64"]
                            },
                            "byteOrder": {
                                "type": "string",
                                "enum": ["ABCD", "BADC", "CDAB", "DCBA"]
                            },
                            "wordOrder": { "type": "string", "enum": ["big", "little"] },
                            "unitId": { "type": "integer", "minimum": 0, "maximum": 255 },
                            "raw": {
                                "type": "boolean",
                                "description": "Treat register values as literal 16-bit values (0..65535) instead of encoding them."
                            },
                            "confirm": {
                                "type": "boolean",
                                "description": "Must be true. Confirms that the write should be sent to the device."
                            }
                        },
                        "required": ["area", "address", "confirm"]
                    },
                    "annotations": { "title": "Write Modbus TCP values" }
                },
                {
                    "name": "modbus_list_devices",
                    "description": "List the device definitions known to the Modbus workbench (id, name, host, port, unit id, byte order, word order). Use this to find a device id before reading or writing.",
                    "inputSchema": { "type": "object", "properties": {} },
                    "annotations": { "readOnlyHint": true, "title": "List Modbus devices" }
                },
                {
                    "name": "modbus_create_device",
                    "description": "Create a device definition in the Modbus workbench and probe it. The definition is synced to the workbench so the user sees it on next load. A device with an empty host is kept as a draft and never dialled. Set confirm to true to create it.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "id": {
                                "type": "string",
                                "description": "Stable device id. Use a short lowercase slug, e.g. plc-line-1."
                            },
                            "name": { "type": "string", "description": "Display name." },
                            "host": { "type": "string", "description": "IP address or hostname. Empty keeps an undialled draft." },
                            "port": { "type": "integer", "minimum": 1, "maximum": 65535, "description": "TCP port, default 502." },
                            "unitId": { "type": "integer", "minimum": 0, "maximum": 255 },
                            "timeoutMs": { "type": "integer", "minimum": 200, "maximum": 120000 },
                            "byteOrder": { "type": "string", "enum": ["ABCD", "BADC", "CDAB", "DCBA"] },
                            "wordOrder": { "type": "string", "enum": ["big", "little"] },
                            "connectionId": { "type": "string", "description": "Host-injected connection id; binds the new device as the active one." },
                            "confirm": { "type": "boolean", "description": "Must be true." }
                        },
                        "required": ["id", "confirm"]
                    },
                    "annotations": { "title": "Create a Modbus device" }
                },
                {
                    "name": "modbus_configure_device",
                    "description": "Update an existing device definition (name, host, port, unit id, byte order, word order) and reconnect it if the endpoint or protocol settings changed. Set confirm to true to apply.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "id": { "type": "string", "description": "Id of the device to update." },
                            "name": { "type": "string" },
                            "host": { "type": "string" },
                            "port": { "type": "integer", "minimum": 1, "maximum": 65535 },
                            "unitId": { "type": "integer", "minimum": 0, "maximum": 255 },
                            "timeoutMs": { "type": "integer", "minimum": 200, "maximum": 120000 },
                            "byteOrder": { "type": "string", "enum": ["ABCD", "BADC", "CDAB", "DCBA"] },
                            "wordOrder": { "type": "string", "enum": ["big", "little"] },
                            "confirm": { "type": "boolean", "description": "Must be true." }
                        },
                        "required": ["id", "confirm"]
                    },
                    "annotations": { "title": "Configure a Modbus device" }
                },
            ]
        })
    }

    fn mcp_call(&self, params: &Value) -> Result<Value, PluginError> {
        let tool = params
            .get("tool")
            .and_then(Value::as_str)
            .ok_or_else(|| PluginError::new(-32602, "Missing tool"))?;
        // Check the tool name before the connection. Resolving the connection
        // first makes an unknown tool report "No open plugin connection", which
        // hides the actual mistake. Must stay in step with `mcp/tools`.
        if !MCP_TOOLS.contains(&tool) {
            return Err(PluginError::new(-32602, format!("Unknown tool {tool}")));
        }
        let arguments = params.get("arguments").cloned().unwrap_or_else(|| json!({}));

        // Mutating tools need an explicit in-arguments confirmation in addition
        // to the host's approval prompt. The model cannot trip over a read and
        // end up changing a physical output.
        if MCP_MUTATING_TOOLS.contains(&tool)
            && !arguments.get("confirm").and_then(Value::as_bool).unwrap_or(false)
        {
            return Ok(mcp_error(&format!(
                "{tool} changes state. Re-run with confirm: true after checking the arguments."
            )));
        }

        // The host strips connectionId from the model-visible schema and injects
        // the bound connection; fall back to the lifecycle payload for older hosts.
        let connection_id = arguments
            .get("connectionId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .or_else(|| {
                params
                    .get("lifecycle")
                    .and_then(|lifecycle| lifecycle.get("connection"))
                    .and_then(|connection| connection.get("id"))
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
            });

        // A failing tool has to reach the model as `isError`, not abort the whole
        // call. Wrapping the dispatch in a closure keeps `?` inside the tool body
        // so the error becomes a value here instead of escaping the handler.
        let result = (|| -> Result<Value, PluginError> {
            match tool {
                "modbus_list_devices" => Ok(json!({ "devices": self.list_devices()? })),
                "modbus_create_device" => {
                    let device = DeviceConfig::from_value(&arguments)
                        .map_err(|error| PluginError::new(-32602, error))?;
                    self.put_device(device.clone())?;
                    let opened = self.open_config(&device, connection_id.as_deref())?;
                    Ok(json!({
                        "success": true,
                        "device": device.to_value(),
                        "connected": opened.get("success").and_then(Value::as_bool).unwrap_or(false),
                        "message": opened.get("message").and_then(Value::as_str).unwrap_or("").to_string(),
                    }))
                }
                "modbus_configure_device" => {
                    let id = arguments
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| PluginError::new(-32602, "Missing device id"))?;
                    let mut device = self.get_device(id)?.ok_or_else(|| {
                        PluginError::new(-32602, format!("Unknown device {id}; list devices first"))
                    })?;
                    // Merge only the fields the caller supplied; the rest stay
                    // as the workbench defined them.
                    let mut merged = device.to_value();
                    for key in ["name", "host", "port", "unitId", "timeoutMs", "byteOrder", "wordOrder"] {
                        if let Some(value) = arguments.get(key) {
                            merged[key] = value.clone();
                        }
                    }
                    device = DeviceConfig::from_value(&merged)
                        .map_err(|error| PluginError::new(-32602, error))?;
                    self.put_device(device.clone())?;
                    let opened = self.open_config(&device, connection_id.as_deref())?;
                    Ok(json!({
                        "success": true,
                        "device": device.to_value(),
                        "connected": opened.get("success").and_then(Value::as_bool).unwrap_or(false),
                        "message": opened.get("message").and_then(Value::as_str).unwrap_or("").to_string(),
                    }))
                }
                // Read and write need an actual socket. An explicit deviceId wins;
                // otherwise use the bound device, then the single open device.
                "modbus_read" | "modbus_write" => {
                    let session_id = arguments
                        .get("deviceId")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                        .map(|id| device_key(id))
                        .or_else(|| {
                            connection_id
                                .as_deref()
                                .and_then(|id| self.bound_session_id(id))
                        })
                        .or_else(|| self.only_device_session());
                    let Some(session_id) = session_id else {
                        return Ok(mcp_error(&format!(
                            "No open Modbus device. Create one with modbus_create_device or open a device in the workbench, then retry."
                        )));
                    };
                    let session = self.lookup(&session_id)?;
                    let Session::Modbus(session) = session.as_ref();
                    let defaults = self.modbus_defaults_for(&session_id);
                    if tool == "modbus_read" {
                        Ok(read_task(session, &arguments, &defaults))
                    } else {
                        // The shared write helper accepts one task; the MCP
                        // schema exposes a single write to keep approval readable.
                        Ok(write_task(session, &arguments, &defaults))
                    }
                }
                other => Err(PluginError::new(-32602, format!("Unknown tool {other}"))),
            }
        })();

        Ok(match result {
            Ok(value) => {
                let text =
                    serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string());
                json!({ "content": [{ "type": "text", "text": text }], "isError": false })
            }
            // Tool failures are reported in-band so the model can react instead
            // of the whole call failing.
            Err(error) => mcp_error(&error.message),
        })
    }
}

fn mcp_error(message: &str) -> Value {
    json!({ "content": [{ "type": "text", "text": message }], "isError": true })
}

fn main() -> std::io::Result<()> {
    let plugin = Plugin::new().unwrap_or_else(|error| {
        // stdout is reserved for protocol traffic, so failures go to stderr.
        eprintln!("[{PLUGIN_ID}] {error}");
        std::process::exit(1);
    });
    let metadata = PluginMetadata::new(PLUGIN_ID, PLUGIN_VERSION)
        .with_capability("connections")
        .with_capability("modbus-tcp");
    PluginServer::new(metadata, plugin).serve()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The exact shape DBX builds for a lifecycle request: the provider type is
    /// carried by `plugin_connection_type`, never by `database_type`, which is
    /// hard-coded to "plugin". Regression guard for "Unsupported connection
    /// type \"\"".
    #[test]
    fn provider_comes_from_the_plugin_connection_type() {
        let connection = json!({
            "id": "abc",
            "db_type": "plugin",
            "plugin_id": "io.github.yuzhi.modbus",
            "plugin_connection_provider": "io.github.yuzhi.modbus.modbus",
            "plugin_connection_type": "modbus-tcp",
            "host": "127.0.0.1",
            "port": 502,
            "external_config": { "unit_id": 3, "byte_order": "BADC" },
            "connection_secrets": {},
        });
        assert_eq!(provider_of(&connection), "modbus-tcp");
        assert_eq!(number_field(&connection, "unit_id"), Some(3));
        assert_eq!(text_field(&connection, "byte_order").as_deref(), Some("BADC"));
    }

    #[test]
    fn provider_falls_back_to_the_contribution_id_tail() {
        let connection = json!({
            "plugin_connection_provider": "io.github.yuzhi.modbus.modbus",
        });
        assert_eq!(provider_of(&connection), "modbus");
    }

    #[test]
    fn provider_accepts_legacy_spellings() {
        assert_eq!(provider_of(&json!({ "database_type": "modbus-tcp" })), "modbus-tcp");
        assert_eq!(provider_of(&json!({ "databaseType": "modbus" })), "modbus");
        assert_eq!(provider_of(&json!({ "dbType": "modbus" })), "modbus");
        // Nothing recognisable must stay empty so the caller reports it.
        assert_eq!(provider_of(&json!({ "db_type": "plugin" })), "");
    }

    #[test]
    fn secrets_and_config_are_both_visible() {
        let connection = json!({
            "host": "10.0.0.5",
            "external_config": { "byte_order": "BADC" },
            "connection_secrets": { "password": "s3cret" },
        });
        assert_eq!(text_field(&connection, "host").as_deref(), Some("10.0.0.5"));
        assert_eq!(
            text_field(&connection, "byte_order").as_deref(),
            Some("BADC")
        );
        assert_eq!(text_field(&connection, "password").as_deref(), Some("s3cret"));
    }

    /// The connection form asks for a workspace name only; addresses, slave ids
    /// and display options are chosen per device in the workbench. A snapshot
    /// carrying just those fields must still yield usable defaults, because the
    /// workbench sends the display options with each read instead.
    #[test]
    fn a_minimal_connection_falls_back_to_classic_defaults() {
        let connection = json!({
            "id": "abc",
            "db_type": "plugin",
            "plugin_connection_type": "modbus-tcp",
            "host": "192.168.1.20",
            "port": 502,
            "external_config": { "unit_id": 7, "timeout_ms": 2000 },
        });
        let (byte_order, word_order, unit_id) = modbus_defaults(&connection);
        assert_eq!(byte_order, "ABCD");
        assert_eq!(word_order, "big");
        assert_eq!(unit_id, 7);

        // An empty snapshot must be just as safe, because the workbench may be
        // opened before the connection body has been filled in.
        let (byte_order, word_order, unit_id) = modbus_defaults(&json!({}));
        assert_eq!(byte_order, "ABCD");
        assert_eq!(word_order, "big");
        assert_eq!(unit_id, 1);
    }

    /// The display options the workbench sends per read must reach the decoder
    /// and change what the same two registers decode to.
    #[test]
    fn per_read_display_options_reach_the_decoder() {
        // 0x4200 0x0000 is 32.0 as a big-endian float; word-swapped it is not.
        let registers = vec![0x4200u16, 0x0000];
        let big = decode_registers(&registers, "float32", "ABCD", "big").unwrap();
        let swapped = decode_registers(&registers, "float32", "CDAB", "big").unwrap();
        assert_eq!(big, 32.0);
        assert_ne!(big, swapped, "word swap must change the decoded value");

        // The raw registers themselves are never touched by a display option.
        assert_eq!(registers, vec![0x4200u16, 0x0000]);
    }

    /// Device sessions live in the same registry as the connection DBX opened,
    /// so their ids must never collide with a host connection id.
    #[test]
    fn device_sessions_are_namespaced() {
        let key = device_key("plc-1");
        assert_eq!(key, "device:plc-1");
        assert!(key.starts_with(DEVICE_PREFIX));
        // A host connection id never starts with the prefix, so stripping it is
        // unambiguous when listing devices.
        assert_eq!(key.strip_prefix(DEVICE_PREFIX), Some("plc-1"));
        assert_eq!("8f2c1a".strip_prefix(DEVICE_PREFIX), None);
    }

    /// An AI tool carries the host connection id, but the workbench owns the
    /// Modbus sessions under `device:*`. The binding must bridge the two.
    #[test]
    fn ai_connection_resolves_to_the_bound_workbench_device() {
        let plugin = Plugin::new().unwrap();
        let key = device_key("plc-1");
        plugin
            .store(
                key.clone(),
                Session::Modbus(ModbusSession::new("127.0.0.1", 502, Duration::from_millis(100))),
                None,
            )
            .unwrap();

        assert_eq!(plugin.bound_session_id("host-conn"), None);
        plugin.bind("host-conn".to_string(), "plc-1").unwrap();
        assert_eq!(plugin.bound_session_id("host-conn"), Some(key.clone()));

        // A legacy connection that owns a session directly wins over the alias.
        plugin
            .store(
                "host-conn".to_string(),
                Session::Modbus(ModbusSession::new("127.0.0.1", 503, Duration::from_millis(100))),
                None,
            )
            .unwrap();
        assert_eq!(
            plugin.bound_session_id("host-conn"),
            Some("host-conn".to_string())
        );

        let _ = plugin.drop_session(&key);
        assert_eq!(plugin.only_device_session(), None);
    }

    /// The endpoint reported back to the workbench is re-split into a host and a
    /// port it can put in the device form.
    #[test]
    fn endpoints_split_back_into_host_and_port() {
        assert_eq!(split_endpoint("192.168.1.10:502"), ("192.168.1.10".to_string(), 502));
        assert_eq!(split_endpoint("plc.local:15020"), ("plc.local".to_string(), 15020));
        // IPv6 literals keep their brackets and inner colons.
        assert_eq!(split_endpoint("[::1]:502"), ("[::1]".to_string(), 502));
        // A malformed port falls back to the protocol default rather than
        // producing a device the user cannot fix from the form.
        assert_eq!(split_endpoint("host:not-a-port"), ("host".to_string(), 502));
        assert_eq!(split_endpoint("bare-host"), ("bare-host".to_string(), 502));
    }

    /// A saved connection no longer carries an address, so a connection-level
    /// connect must not dial a placeholder: it has to report that the address
    /// lives on the devices inside the workbench instead.
    #[test]
    fn a_hostless_connection_has_no_endpoint() {
        let hostless = json!({
            "id": "abc",
            "db_type": "plugin",
            "plugin_connection_type": "modbus-tcp",
            "host": "",
            "port": 0,
            "external_config": {},
        });
        assert_eq!(connection_host(&hostless, &json!({})), None);
        // Not `unwrap_err`: the Ok side is a socket session, which is not Debug.
        assert!(matches!(
            modbus_session(&hostless, &json!({})),
            Err(message) if message == NO_HOST_MESSAGE
        ));

        // The host's own runtime endpoint still wins when it resolves one, and a
        // port saved as 0 (no port field) means the protocol default.
        assert_eq!(
            connection_host(&hostless, &json!({ "runtime": { "host": "10.0.0.9" } })),
            Some(("10.0.0.9".to_string(), 502))
        );
        let saved = json!({ "host": "10.0.0.5", "port": 0 });
        assert_eq!(connection_host(&saved, &json!({})), Some(("10.0.0.5".to_string(), 502)));
        let saved = json!({ "host": "10.0.0.5", "port": 1502 });
        assert_eq!(connection_host(&saved, &json!({})), Some(("10.0.0.5".to_string(), 1502)));
    }

    /// `modbus/open` clamps the values it accepts, so a device form typo cannot
    /// ask for a port of zero or a timeout that hangs the plugin.
    #[test]
    fn open_parameters_are_clamped() {
        assert_eq!(0u64.clamp(1, 65_535), 1);
        assert_eq!(70_000u64.clamp(1, 65_535), 65_535);
        assert_eq!(10u64.clamp(200, 120_000), 200);
        assert_eq!(500_000u64.clamp(200, 120_000), 120_000);
        assert_eq!(999u64.min(255), 255);
    }

    #[test]
    fn device_registry_syncs_and_lists_definitions() {
        let plugin = Plugin::new().unwrap();
        let devices = json!([
            { "id": "plc-b", "host": "10.0.0.2", "port": 1502, "unitId": 3 },
            { "id": "plc-a", "name": "Line A", "host": "10.0.0.1" }
        ]);
        let values = devices.as_array().unwrap();
        assert_eq!(plugin.sync_devices(values, true).unwrap(), 2);
        let listed = plugin.list_devices().unwrap();
        // Sorted by id, so the list is stable for the model.
        assert_eq!(listed[0]["id"], "plc-a");
        assert_eq!(listed[0]["port"], 502);
        assert_eq!(listed[0]["unitId"], 1);
        assert_eq!(listed[1]["host"], "10.0.0.2");
        assert_eq!(listed[1]["port"], 1502);

        // A replacement drops devices the UI no longer has.
        assert_eq!(
            plugin
                .sync_devices(&[json!({ "id": "plc-a", "host": "10.0.0.9" })], true)
                .unwrap(),
            1
        );
        assert_eq!(plugin.get_device("plc-b").unwrap(), None);
        assert_eq!(plugin.get_device("plc-a").unwrap().unwrap().host, "10.0.0.9");
    }

    #[test]
    fn a_merge_keeps_devices_an_mcp_client_created() {
        let plugin = Plugin::new().unwrap();
        // An MCP client creates a device while the workbench page is open.
        plugin
            .put_device(
                DeviceConfig::from_value(&json!({
                    "id": "from-ai", "name": "AI device", "host": "10.0.0.50"
                }))
                .unwrap(),
            )
            .unwrap();
        // The workbench then saves an edit to its own device. A full replace
        // would delete `from-ai`; a merge must not.
        assert_eq!(
            plugin
                .sync_devices(
                    &[json!({ "id": "mine", "host": "10.0.0.1" })],
                    false
                )
                .unwrap(),
            2
        );
        assert!(plugin.get_device("from-ai").unwrap().is_some());
        assert!(plugin.get_device("mine").unwrap().is_some());
    }

    #[test]
    fn mcp_tool_names_match_the_dispatch_whitelist() {
        let plugin = Plugin::new().unwrap();
        let tools = plugin.mcp_tools();
        let listed: Vec<&str> = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(listed.len(), MCP_TOOLS.len());
        for name in &listed {
            assert!(MCP_TOOLS.contains(name), "tool {name} is not dispatched");
        }
        for name in MCP_TOOLS {
            assert!(listed.contains(&name), "dispatched tool {name} is not advertised");
        }
        // Read tools are safe to auto-run; mutating ones must require approval.
        for tool in tools["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            let read_only = tool["annotations"]["readOnlyHint"].as_bool().unwrap_or(false);
            assert_eq!(
                read_only,
                !MCP_MUTATING_TOOLS.contains(&name),
                "wrong readOnlyHint on {name}"
            );
        }
    }

    #[test]
    fn mutating_mcp_tools_require_confirmation() {
        let plugin = Plugin::new().unwrap();
        for tool in MCP_MUTATING_TOOLS {
            let response = plugin
                .mcp_call(&json!({ "tool": tool, "arguments": {} }))
                .unwrap();
            assert_eq!(response["isError"], true);
            assert!(response["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("confirm: true"));
        }
        // A read tool with no arguments reaches connection resolution instead.
        let response = plugin
            .mcp_call(&json!({ "tool": "modbus_list_devices", "arguments": {} }))
            .unwrap();
        assert_eq!(response["isError"], false);
    }
}

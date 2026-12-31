use std::path::PathBuf;

use serde::Serialize;
use tracing::{debug, warn};
use zbus::{OwnedObjectPath, OwnedVariant};

/// Health status of an individual system subsystem check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CheckStatus {
    Available,
    Warning,
    Unavailable,
}

impl CheckStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::Available => "Available",
            Self::Warning => "Limited",
            Self::Unavailable => "Unavailable",
        }
    }

    pub fn icon_name(self) -> &'static str {
        match self {
            Self::Available => "emblem-ok-symbolic",
            Self::Warning => "dialog-warning-symbolic",
            Self::Unavailable => "dialog-error-symbolic",
        }
    }
}

/// Result of a single diagnostic probe.
#[derive(Debug, Clone, Serialize)]
pub struct DiagnosticItem {
    pub name: String,
    pub status: CheckStatus,
    pub summary: String,
    pub detail: String,
}

/// Aggregated report from all real system diagnostic checks.
#[derive(Debug, Clone, Serialize)]
pub struct DiagnosticsReport {
    pub items: Vec<DiagnosticItem>,
    pub wayland_session: bool,
}

impl DiagnosticsReport {
    /// Run all system diagnostics asynchronously without blocking the UI thread.
    pub async fn run_all() -> Self {
        let wayland_session = std::env::var("XDG_SESSION_TYPE")
            .map(|v| v.eq_ignore_ascii_case("wayland"))
            .unwrap_or(false);

        let (nm_items, wpa_item, portal_item, pipewire_item, gst_items) = tokio::join!(
            check_network_manager(),
            check_wpa_supplicant(),
            check_xdg_desktop_portal(wayland_session),
            check_pipewire(),
            tokio::task::spawn_blocking(check_gstreamer),
        );

        let mut items = Vec::new();
        items.extend(nm_items);
        items.push(wpa_item);
        items.push(portal_item);
        items.push(pipewire_item);
        match gst_items {
            Ok(list) => items.extend(list),
            Err(e) => items.push(DiagnosticItem {
                name: "GStreamer".to_string(),
                status: CheckStatus::Unavailable,
                summary: "Diagnostic task failed".to_string(),
                detail: e.to_string(),
            }),
        }

        Self {
            items,
            wayland_session,
        }
    }
}

async fn dbus_name_has_owner(conn: &zbus::Connection, name: &str) -> Result<bool, zbus::Error> {
    let reply = conn
        .call_method(
            Some("org.freedesktop.DBus"),
            "/org/freedesktop/DBus",
            Some("org.freedesktop.DBus"),
            "NameHasOwner",
            &(name,),
        )
        .await?;
    reply.body().deserialize::<bool>()
}

async fn check_network_manager() -> Vec<DiagnosticItem> {
    let mut results = Vec::new();
    let conn = match zbus::Connection::system().await {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "failed to connect to system D-Bus");
            results.push(DiagnosticItem {
                name: "NetworkManager".to_string(),
                status: CheckStatus::Unavailable,
                summary: "System D-Bus unreachable".to_string(),
                detail: e.to_string(),
            });
            results.push(DiagnosticItem {
                name: "Wi-Fi Direct (P2P)".to_string(),
                status: CheckStatus::Unavailable,
                summary: "Cannot probe without NetworkManager".to_string(),
                detail: "System D-Bus connection failed.".to_string(),
            });
            return results;
        }
    };

    let has_nm = dbus_name_has_owner(&conn, "org.freedesktop.NetworkManager")
        .await
        .unwrap_or(false);
    if !has_nm {
        results.push(DiagnosticItem {
            name: "NetworkManager".to_string(),
            status: CheckStatus::Unavailable,
            summary: "Service not running".to_string(),
            detail: "org.freedesktop.NetworkManager is not active on the system bus.".to_string(),
        });
        results.push(DiagnosticItem {
            name: "Wi-Fi Direct (P2P)".to_string(),
            status: CheckStatus::Unavailable,
            summary: "NetworkManager required".to_string(),
            detail: "Cannot inspect Wi-Fi P2P interfaces while NetworkManager is unavailable."
                .to_string(),
        });
        return results;
    }

    // Check WirelessEnabled property
    let wireless_enabled: bool = match conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            "/org/freedesktop/NetworkManager",
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &("org.freedesktop.NetworkManager", "WirelessEnabled"),
        )
        .await
    {
        Ok(msg) => msg
            .body()
            .deserialize::<OwnedVariant>()
            .ok()
            .and_then(|v| bool::try_from(v).ok())
            .unwrap_or(false),
        Err(_) => false,
    };

    // Enumerate NetworkManager devices to find Wi-Fi (type 2) and WifiP2P (type 30)
    let device_paths: Vec<OwnedObjectPath> = match conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            "/org/freedesktop/NetworkManager",
            Some("org.freedesktop.NetworkManager"),
            "GetDevices",
            &(),
        )
        .await
    {
        Ok(msg) => msg.body().deserialize().unwrap_or_default(),
        Err(_) => Vec::new(),
    };

    let mut wifi_ifaces = Vec::new();
    let mut p2p_ifaces = Vec::new();

    for path in device_paths {
        let dev_type = get_nm_u32_prop(&conn, path.as_str(), "DeviceType").await;
        let iface = get_nm_string_prop(&conn, path.as_str(), "Interface")
            .await
            .unwrap_or_else(|| path.to_string());
        match dev_type {
            Some(2) => wifi_ifaces.push(iface), // NM_DEVICE_TYPE_WIFI
            Some(30) => p2p_ifaces.push(iface), // NM_DEVICE_TYPE_WIFI_P2P
            _ => {}
        }
    }

    debug!(?wifi_ifaces, ?p2p_ifaces, wireless_enabled, "NM probe");

    results.push(DiagnosticItem {
        name: "NetworkManager".to_string(),
        status: if wireless_enabled {
            CheckStatus::Available
        } else {
            CheckStatus::Warning
        },
        summary: if wireless_enabled {
            format!("Active ({} Wi-Fi interface(s))", wifi_ifaces.len())
        } else {
            "Active, but Wi-Fi is disabled".to_string()
        },
        detail: if wifi_ifaces.is_empty() {
            "No managed Wi-Fi devices reported by NetworkManager.".to_string()
        } else {
            format!("Managed Wi-Fi interface(s): {}", wifi_ifaces.join(", "))
        },
    });

    let p2p_status = if !p2p_ifaces.is_empty() && wireless_enabled {
        CheckStatus::Available
    } else if !p2p_ifaces.is_empty() {
        CheckStatus::Warning
    } else {
        CheckStatus::Unavailable
    };

    let p2p_summary = if !p2p_ifaces.is_empty() && wireless_enabled {
        format!("Supported ({})", p2p_ifaces.join(", "))
    } else if !p2p_ifaces.is_empty() {
        "P2P device present, but Wi-Fi is disabled".to_string()
    } else {
        "No Wi-Fi P2P device found".to_string()
    };

    results.push(DiagnosticItem {
        name: "Wi-Fi Direct (P2P)".to_string(),
        status: p2p_status,
        summary: p2p_summary,
        detail: if p2p_ifaces.is_empty() {
            "NetworkManager did not report any NM_DEVICE_TYPE_WIFI_P2P (type 30) device."
                .to_string()
        } else {
            format!(
                "NetworkManager P2P interface(s): {}. Ready for Phase 2 peer discovery.",
                p2p_ifaces.join(", ")
            )
        },
    });

    results
}

async fn get_nm_u32_prop(conn: &zbus::Connection, path: &str, prop: &str) -> Option<u32> {
    let msg = conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &("org.freedesktop.NetworkManager.Device", prop),
        )
        .await
        .ok()?;
    let val = msg.body().deserialize::<OwnedVariant>().ok()?;
    u32::try_from(val).ok()
}

async fn get_nm_string_prop(conn: &zbus::Connection, path: &str, prop: &str) -> Option<String> {
    let msg = conn
        .call_method(
            Some("org.freedesktop.NetworkManager"),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &("org.freedesktop.NetworkManager.Device", prop),
        )
        .await
        .ok()?;
    let val = msg.body().deserialize::<OwnedVariant>().ok()?;
    String::try_from(val).ok()
}

async fn check_wpa_supplicant() -> DiagnosticItem {
    let conn = match zbus::Connection::system().await {
        Ok(c) => c,
        Err(e) => {
            return DiagnosticItem {
                name: "wpa_supplicant".to_string(),
                status: CheckStatus::Unavailable,
                summary: "System D-Bus unreachable".to_string(),
                detail: e.to_string(),
            };
        }
    };

    let active = dbus_name_has_owner(&conn, "fi.w1.wpa_supplicant1")
        .await
        .unwrap_or(false);
    if active {
        DiagnosticItem {
            name: "wpa_supplicant".to_string(),
            status: CheckStatus::Available,
            summary: "Active on system D-Bus".to_string(),
            detail: "fi.w1.wpa_supplicant1 is running and reachable for P2P/WFD control."
                .to_string(),
        }
    } else {
        DiagnosticItem {
            name: "wpa_supplicant".to_string(),
            status: CheckStatus::Unavailable,
            summary: "Service not active".to_string(),
            detail: "fi.w1.wpa_supplicant1 was not found on the system D-Bus.".to_string(),
        }
    }
}

async fn check_xdg_desktop_portal(wayland_session: bool) -> DiagnosticItem {
    let conn = match zbus::Connection::session().await {
        Ok(c) => c,
        Err(e) => {
            return DiagnosticItem {
                name: "xdg-desktop-portal".to_string(),
                status: CheckStatus::Unavailable,
                summary: "Session D-Bus unreachable".to_string(),
                detail: e.to_string(),
            };
        }
    };

    let active = dbus_name_has_owner(&conn, "org.freedesktop.portal.Desktop")
        .await
        .unwrap_or(false);
    if !active {
        return DiagnosticItem {
            name: "xdg-desktop-portal".to_string(),
            status: CheckStatus::Unavailable,
            summary: "Portal service not running".to_string(),
            detail: "org.freedesktop.portal.Desktop is not active on the session bus.".to_string(),
        };
    }

    // Verify ScreenCast portal interface version property
    let version = match conn
        .call_method(
            Some("org.freedesktop.portal.Desktop"),
            "/org/freedesktop/portal/desktop",
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &("org.freedesktop.portal.ScreenCast", "version"),
        )
        .await
    {
        Ok(msg) => msg
            .body()
            .deserialize::<OwnedVariant>()
            .ok()
            .and_then(|v| u32::try_from(v).ok()),
        Err(_) => None,
    };

    match version {
        Some(v) => DiagnosticItem {
            name: "xdg-desktop-portal".to_string(),
            status: CheckStatus::Available,
            summary: format!(
                "ScreenCast portal v{v} ({})",
                if wayland_session { "Wayland" } else { "non-Wayland" }
            ),
            detail: "org.freedesktop.portal.ScreenCast is ready for Wayland screen capture."
                .to_string(),
        },
        None => DiagnosticItem {
            name: "xdg-desktop-portal".to_string(),
            status: CheckStatus::Warning,
            summary: "Portal active, ScreenCast interface missing".to_string(),
            detail: "org.freedesktop.portal.Desktop is running, but org.freedesktop.portal.ScreenCast did not respond."
                .to_string(),
        },
    }
}

async fn check_pipewire() -> DiagnosticItem {
    let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
    let socket_exists = runtime_dir
        .as_ref()
        .map(|d| d.join("pipewire-0").exists())
        .unwrap_or(false);

    if socket_exists {
        DiagnosticItem {
            name: "PipeWire".to_string(),
            status: CheckStatus::Available,
            summary: "Daemon socket active".to_string(),
            detail: "PipeWire runtime socket (pipewire-0) is present in XDG_RUNTIME_DIR."
                .to_string(),
        }
    } else {
        DiagnosticItem {
            name: "PipeWire".to_string(),
            status: CheckStatus::Unavailable,
            summary: "PipeWire socket not found".to_string(),
            detail: "Expected $XDG_RUNTIME_DIR/pipewire-0 to exist for Wayland screen frames."
                .to_string(),
        }
    }
}

fn check_gstreamer() -> Vec<DiagnosticItem> {
    if let Err(e) = gstreamer::init() {
        return vec![DiagnosticItem {
            name: "GStreamer".to_string(),
            status: CheckStatus::Unavailable,
            summary: "Initialization failed".to_string(),
            detail: e.to_string(),
        }];
    }

    let has_factory = |name: &str| gstreamer::ElementFactory::find(name).is_some();

    let mut items = Vec::new();

    // Capture & muxing plugins
    let pipewiresrc = has_factory("pipewiresrc");
    let pulsesrc = has_factory("pulsesrc");
    let mpegtsmux = has_factory("mpegtsmux");
    let rtpmp2tpay = has_factory("rtpmp2tpay");

    let core_ok = pipewiresrc && mpegtsmux && rtpmp2tpay;
    items.push(DiagnosticItem {
        name: "GStreamer Core & Capture".to_string(),
        status: if core_ok && pulsesrc {
            CheckStatus::Available
        } else if core_ok {
            CheckStatus::Warning
        } else {
            CheckStatus::Unavailable
        },
        summary: if core_ok {
            format!(
                "v{}.{}.{} ready (audio capture: {})",
                gstreamer::version().0,
                gstreamer::version().1,
                gstreamer::version().2,
                if pulsesrc { "yes" } else { "missing pulsesrc" }
            )
        } else {
            "Missing required GStreamer plugins".to_string()
        },
        detail: format!(
            "pipewiresrc={}, pulsesrc={}, mpegtsmux={}, rtpmp2tpay={}",
            pipewiresrc, pulsesrc, mpegtsmux, rtpmp2tpay
        ),
    });

    // H.264 encoders
    let vaapi = has_factory("vah264enc") || has_factory("vaapih264enc");
    let x264 = has_factory("x264enc");
    let openh264 = has_factory("openh264enc");

    let enc_status = if vaapi || x264 || openh264 {
        CheckStatus::Available
    } else {
        CheckStatus::Unavailable
    };

    let mut available_encs = Vec::new();
    if has_factory("vah264enc") {
        available_encs.push("vah264enc (HW)");
    }
    if has_factory("vaapih264enc") {
        available_encs.push("vaapih264enc (HW)");
    }
    if x264 {
        available_encs.push("x264enc (SW)");
    }
    if openh264 {
        available_encs.push("openh264enc (SW)");
    }

    items.push(DiagnosticItem {
        name: "H.264 Video Encoders".to_string(),
        status: enc_status,
        summary: if available_encs.is_empty() {
            "No H.264 encoder plugin found".to_string()
        } else {
            available_encs.join(", ")
        },
        detail: if vaapi {
            "Hardware VA-API H.264 encoding is available.".to_string()
        } else if x264 || openh264 {
            "Software H.264 encoding available; install VA-API GStreamer plugins for hardware acceleration."
                .to_string()
        } else {
            "Install gstreamer1.0-plugins-ugly (x264enc), openh264, or VA-API plugins."
                .to_string()
        },
    });

    items
}

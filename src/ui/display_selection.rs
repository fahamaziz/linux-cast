use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use gtk4::glib;
use gtk4::prelude::*;
use libadwaita as adw;
use libadwaita::prelude::*;
use tokio::runtime::Runtime;
use tracing::{error, info};

use crate::application_state::{AppState, ApplicationStateMachine, StateEvent};
use crate::config::AppConfig;
use crate::discovery::{DiscoveredPeer, DiscoveryEvent, DiscoveryManager, DiscoveryStatus};
use crate::session::{CastingSession, CastingStatus, ShutdownReason};

/// Display discovery and Wi-Fi Direct connection view.
#[derive(Clone)]
pub struct DisplaySelectionView {
    pub root: gtk4::Box,
    runtime: Arc<Runtime>,
    discovery_manager: Arc<DiscoveryManager>,
    casting_session: Arc<CastingSession>,
    config: Rc<RefCell<AppConfig>>,
    state_machine: Rc<RefCell<ApplicationStateMachine>>,
    status_label: gtk4::Label,
    discover_button: gtk4::Button,
    disconnect_button: gtk4::Button,
    spinner: gtk4::Spinner,
    content_stack: gtk4::Stack,
    peer_list: gtk4::ListBox,
    is_searching: Rc<RefCell<bool>>,
    is_connected_or_busy: Rc<RefCell<bool>>,
    latest_peers: Rc<RefCell<Vec<DiscoveredPeer>>>,
    on_toast: Rc<dyn Fn(&str)>,
}

impl DisplaySelectionView {
    pub fn new(
        runtime: Arc<Runtime>,
        discovery_manager: Arc<DiscoveryManager>,
        casting_session: Arc<CastingSession>,
        config: Rc<RefCell<AppConfig>>,
        state_machine: Rc<RefCell<ApplicationStateMachine>>,
        auto_discover: bool,
        on_toast: Rc<dyn Fn(&str)>,
    ) -> Self {
        let root = gtk4::Box::new(gtk4::Orientation::Vertical, 0);
        root.set_vexpand(true);

        // Connection / discovery status card
        let status_box = gtk4::Box::new(gtk4::Orientation::Horizontal, 12);
        status_box.set_margin_top(12);
        status_box.set_margin_bottom(12);
        status_box.set_margin_start(18);
        status_box.set_margin_end(18);
        status_box.add_css_class("card");

        let spinner = gtk4::Spinner::new();
        spinner.set_visible(false);

        let status_label = gtk4::Label::new(Some(&state_machine.borrow().state().status_text()));
        status_label.set_halign(gtk4::Align::Start);
        status_label.set_hexpand(true);
        status_label.set_wrap(true);

        let disconnect_button = gtk4::Button::with_label("Disconnect");
        disconnect_button.add_css_class("destructive-action");
        disconnect_button.add_css_class("pill");
        disconnect_button.set_visible(false);

        let discover_button = gtk4::Button::with_label("Discover Displays");
        discover_button.add_css_class("suggested-action");
        discover_button.add_css_class("pill");

        status_box.append(&spinner);
        status_box.append(&status_label);
        status_box.append(&disconnect_button);
        status_box.append(&discover_button);

        // Stack switching between genuine empty state and discovered peer list
        let content_stack = gtk4::Stack::new();
        content_stack.set_vexpand(true);

        let empty_page = adw::StatusPage::builder()
            .icon_name("video-display-symbolic")
            .title("No Wireless Displays Found")
            .description(
                "Click Discover Displays to scan for nearby Wi-Fi Direct and Miracast receivers.\n\
                 Make sure your TV or wireless display is powered on and in standby/pairing mode.",
            )
            .vexpand(true)
            .build();

        let peer_list = gtk4::ListBox::new();
        peer_list.set_selection_mode(gtk4::SelectionMode::None);
        peer_list.add_css_class("boxed-list");
        peer_list.set_margin_top(6);
        peer_list.set_margin_bottom(18);
        peer_list.set_margin_start(18);
        peer_list.set_margin_end(18);

        let scrolled = gtk4::ScrolledWindow::builder()
            .hscrollbar_policy(gtk4::PolicyType::Never)
            .vexpand(true)
            .child(&peer_list)
            .build();

        content_stack.add_named(&empty_page, Some("empty"));
        content_stack.add_named(&scrolled, Some("list"));
        content_stack.set_visible_child_name("empty");

        root.append(&status_box);
        root.append(&content_stack);

        let view = Self {
            root,
            runtime,
            discovery_manager,
            casting_session,
            config,
            state_machine,
            status_label,
            discover_button,
            disconnect_button,
            spinner,
            content_stack,
            peer_list,
            is_searching: Rc::new(RefCell::new(false)),
            is_connected_or_busy: Rc::new(RefCell::new(false)),
            latest_peers: Rc::new(RefCell::new(Vec::new())),
            on_toast,
        };

        let view_for_btn = view.clone();
        view.discover_button.connect_clicked(move |_| {
            if *view_for_btn.is_searching.borrow() {
                view_for_btn.stop_discovery();
            } else {
                view_for_btn.start_discovery();
            }
        });

        let view_for_disc = view.clone();
        view.disconnect_button.connect_clicked(move |_| {
            view_for_disc.disconnect_peer();
        });

        if auto_discover {
            view.start_discovery();
        }

        view
    }

    pub fn start_discovery(&self) {
        if *self.is_searching.borrow() {
            return;
        }

        {
            let mut sm = self.state_machine.borrow_mut();
            if let Err(e) = sm.transition(StateEvent::StartDiscovery) {
                (self.on_toast)(&format!("Cannot start discovery: {e}"));
                return;
            }
            self.sync_status_text(&sm.state().status_text(), true);
        }

        *self.is_searching.borrow_mut() = true;
        self.discover_button.set_label("Stop Discovery");
        self.discover_button.remove_css_class("suggested-action");
        self.discover_button.add_css_class("destructive-action");
        self.update_peer_list(&[]);

        let (tx, rx) = async_channel::unbounded::<DiscoveryEvent>();
        let mgr = self.discovery_manager.clone();
        let tx_clone = tx.clone();

        self.runtime.spawn(async move {
            if let Err(e) = mgr.start(tx_clone.clone()).await {
                error!(error = %e, "failed to start Wi-Fi Direct discovery");
                let _ = tx_clone.send(DiscoveryEvent::Error(e.to_string())).await;
            }
        });

        let view = self.clone();
        glib::MainContext::default().spawn_local(async move {
            let mut latest_count: usize = 0;

            while let Ok(event) = rx.recv().await {
                match event {
                    DiscoveryEvent::StatusChanged(DiscoveryStatus::Searching) => {
                        info!("UI received DiscoveryStatus::Searching");
                    }
                    DiscoveryEvent::PeersUpdated(peers) => {
                        latest_count = peers.len();
                        view.update_peer_list(&peers);
                    }
                    DiscoveryEvent::Error(err) => {
                        *view.is_searching.borrow_mut() = false;
                        view.reset_discover_button();
                        let mut sm = view.state_machine.borrow_mut();
                        let _ = sm.transition(StateEvent::Fail {
                            reason: err.clone(),
                        });
                        if !*view.is_connected_or_busy.borrow() {
                            view.sync_status_text(&sm.state().status_text(), false);
                        }
                        (view.on_toast)(&err);
                        break;
                    }
                    DiscoveryEvent::StatusChanged(DiscoveryStatus::Stopped) => {
                        *view.is_searching.borrow_mut() = false;
                        view.reset_discover_button();
                        let mut sm = view.state_machine.borrow_mut();
                        if matches!(sm.state(), AppState::Discovering) {
                            let _ = sm.transition(StateEvent::DiscoveryCompleted {
                                count: latest_count,
                            });
                        }
                        if !*view.is_connected_or_busy.borrow() {
                            view.sync_status_text(&sm.state().status_text(), false);
                        }
                        break;
                    }
                    DiscoveryEvent::StatusChanged(DiscoveryStatus::Failed(reason)) => {
                        *view.is_searching.borrow_mut() = false;
                        view.reset_discover_button();
                        let mut sm = view.state_machine.borrow_mut();
                        let _ = sm.transition(StateEvent::Fail {
                            reason: reason.clone(),
                        });
                        if !*view.is_connected_or_busy.borrow() {
                            view.sync_status_text(&sm.state().status_text(), false);
                        }
                        (view.on_toast)(&reason);
                        break;
                    }
                    DiscoveryEvent::StatusChanged(DiscoveryStatus::Idle) => {}
                }
            }
        });
    }

    pub fn stop_discovery(&self) {
        self.discover_button.set_sensitive(false);
        let mgr = self.discovery_manager.clone();
        let view = self.clone();

        let (done_tx, done_rx) = async_channel::bounded::<Result<(), String>>(1);
        self.runtime.spawn(async move {
            let res = mgr.stop().await.map_err(|e| e.to_string());
            let _ = done_tx.send(res).await;
        });

        glib::MainContext::default().spawn_local(async move {
            if let Ok(Err(e)) = done_rx.recv().await {
                (view.on_toast)(&format!("Failed to stop discovery: {e}"));
            }
            view.discover_button.set_sensitive(true);
        });
    }

    pub fn connect_to_peer(&self, peer: DiscoveredPeer) {
        if *self.is_connected_or_busy.borrow() {
            (self.on_toast)("A Miracast casting session is already active or in progress.");
            return;
        }

        *self.is_connected_or_busy.borrow_mut() = true;
        self.disconnect_button.set_visible(true);
        self.refresh_peer_buttons();

        let (tx, rx) = async_channel::unbounded::<CastingStatus>();
        let session = self.casting_session.clone();
        let cfg = self.config.borrow().clone();

        self.runtime.spawn(async move {
            if let Err(e) = session.start(peer, cfg, tx).await {
                error!(error = %e, "failed to start CastingSession");
            }
        });

        let view = self.clone();
        glib::MainContext::default().spawn_local(async move {
            while let Ok(status) = rx.recv().await {
                let spinning = matches!(
                    status,
                    CastingStatus::ConnectingWifiDirect { .. }
                        | CastingStatus::WifiDirectConnected { .. }
                        | CastingStatus::RtspNegotiating { .. }
                        | CastingStatus::AwaitingScreenPermission
                        | CastingStatus::ScreenCaptureActive { .. }
                        | CastingStatus::EncoderReady { .. }
                        | CastingStatus::Disconnecting { .. }
                );
                let active = status.is_active();
                *view.is_connected_or_busy.borrow_mut() = active;
                view.disconnect_button.set_visible(active);
                view.sync_status_text(&status.label(), spinning);
                view.refresh_peer_buttons();

                if let CastingStatus::Failed { reason } = &status {
                    (view.on_toast)(reason);
                    break;
                }
                if matches!(status, CastingStatus::Idle) {
                    break;
                }
            }
        });
    }

    pub fn disconnect_peer(&self) {
        self.disconnect_button.set_sensitive(false);
        let session = self.casting_session.clone();
        let view = self.clone();

        let (done_tx, done_rx) = async_channel::bounded::<()>(1);
        self.runtime.spawn(async move {
            session.stop(ShutdownReason::UserRequestedDisconnect).await;
            let _ = done_tx.send(()).await;
        });

        glib::MainContext::default().spawn_local(async move {
            let _ = done_rx.recv().await;
            *view.is_connected_or_busy.borrow_mut() = false;
            view.disconnect_button.set_sensitive(true);
            view.disconnect_button.set_visible(false);
            view.sync_status_text("Disconnected from wireless display", false);
            view.refresh_peer_buttons();
        });
    }

    fn reset_discover_button(&self) {
        self.discover_button.set_label("Discover Displays");
        self.discover_button.remove_css_class("destructive-action");
        self.discover_button.add_css_class("suggested-action");
        self.discover_button.set_sensitive(true);
    }

    fn sync_status_text(&self, text: &str, spinning: bool) {
        self.status_label.set_text(text);
        self.spinner.set_visible(spinning);
        if spinning {
            self.spinner.start();
        } else {
            self.spinner.stop();
        }
    }

    fn refresh_peer_buttons(&self) {
        let peers = self.latest_peers.borrow().clone();
        self.update_peer_list(&peers);
    }

    fn update_peer_list(&self, peers: &[DiscoveredPeer]) {
        *self.latest_peers.borrow_mut() = peers.to_vec();

        while let Some(child) = self.peer_list.first_child() {
            self.peer_list.remove(&child);
        }

        if peers.is_empty() {
            self.content_stack.set_visible_child_name("empty");
            return;
        }

        let busy = *self.is_connected_or_busy.borrow();

        for peer in peers {
            let title = glib::markup_escape_text(&peer.name);
            let subtitle_text = format_peer_subtitle(peer);
            let subtitle = glib::markup_escape_text(&subtitle_text);

            let row = adw::ActionRow::builder()
                .title(title.as_str())
                .subtitle(subtitle.as_str())
                .build();

            let icon_name = if peer.has_wfd_support() {
                "video-display-symbolic"
            } else {
                "network-wireless-symbolic"
            };
            row.add_prefix(&gtk4::Image::from_icon_name(icon_name));

            if let Some(strength) = peer.signal_strength {
                let sig = gtk4::Label::new(Some(&format!("{strength}%")));
                sig.add_css_class("dim-label");
                row.add_suffix(&sig);
            }

            let connect_btn = gtk4::Button::with_label("Connect");
            connect_btn.set_valign(gtk4::Align::Center);
            connect_btn.add_css_class("suggested-action");

            let can_connect = peer.hw_address.is_some() && !busy;
            connect_btn.set_sensitive(can_connect);
            if peer.hw_address.is_none() {
                connect_btn.set_tooltip_text(Some("Peer has not exposed a hardware MAC address"));
            } else if busy {
                connect_btn.set_tooltip_text(Some("Connection already active or in progress"));
            } else {
                connect_btn.set_tooltip_text(Some("Connect via Wi-Fi Direct"));
            }

            let view_for_connect = self.clone();
            let peer_clone = peer.clone();
            connect_btn.connect_clicked(move |_| {
                view_for_connect.connect_to_peer(peer_clone.clone());
            });

            row.add_suffix(&connect_btn);
            self.peer_list.append(&row);
        }

        self.content_stack.set_visible_child_name("list");
    }
}

fn format_peer_subtitle(peer: &DiscoveredPeer) -> String {
    let mut parts = Vec::new();

    if let Some(mac) = &peer.hw_address {
        parts.push(mac.clone());
    }
    if let Some(mfg) = &peer.manufacturer {
        if let Some(model) = &peer.model {
            parts.push(format!("{mfg} {model}"));
        } else {
            parts.push(mfg.clone());
        }
    }
    if let Some(wfd) = &peer.wfd_info {
        parts.push(format!("{} (port {})", wfd.role.label(), wfd.control_port));
    } else if peer.has_wfd_support() {
        parts.push("WFD IEs advertised".to_string());
    } else {
        parts.push("Wi-Fi Direct peer (no WFD IE)".to_string());
    }
    parts.push(peer.connection_state.label().to_string());

    parts.join(" · ")
}

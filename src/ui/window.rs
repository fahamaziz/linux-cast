use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use gtk4::glib;
use gtk4::prelude::*;
use libadwaita as adw;
use tokio::runtime::Runtime;
use tracing::warn;

use crate::application_state::ApplicationStateMachine;
use crate::config::AppConfig;
use crate::discovery::{DiscoveryManager, NmWifiP2pProvider};
use crate::network::{NmP2pConnectionManager, WfdRtspServer};
use crate::session::CastingSession;
use crate::ui::diagnostics_view::DiagnosticsView;
use crate::ui::display_selection::DisplaySelectionView;
use crate::ui::settings::SettingsView;

/// Main application window with GNOME headerbar, ViewSwitcher, and ToastOverlay.
pub struct MainWindow {
    window: adw::ApplicationWindow,
}

impl MainWindow {
    pub fn new(app: &adw::Application, runtime: Arc<Runtime>) -> Self {
        let config = match AppConfig::load() {
            Ok(c) => c,
            Err(e) => {
                warn!(error = %e, "failed to load config; falling back to defaults");
                AppConfig::default()
            }
        };
        let auto_discover = config.auto_discover_on_startup;
        let config = Rc::new(RefCell::new(config));
        let state_machine = Rc::new(RefCell::new(ApplicationStateMachine::new()));

        let discovery_manager = Arc::new(DiscoveryManager::new(Arc::new(NmWifiP2pProvider::new())));
        let connection_manager = Arc::new(NmP2pConnectionManager::new());
        let rtsp_server = Arc::new(WfdRtspServer::new());
        let casting_session = Arc::new(CastingSession::new(
            discovery_manager.clone(),
            connection_manager,
            rtsp_server,
        ));

        let toast_overlay = adw::ToastOverlay::new();
        let toast_overlay_ref = toast_overlay.clone();
        let on_toast: Rc<dyn Fn(&str)> = Rc::new(move |msg: &str| {
            let toast = adw::Toast::new(msg);
            toast_overlay_ref.add_toast(toast);
        });

        let stack = adw::ViewStack::new();

        let displays_view = DisplaySelectionView::new(
            runtime.clone(),
            discovery_manager.clone(),
            casting_session.clone(),
            config.clone(),
            state_machine,
            auto_discover,
            on_toast.clone(),
        );
        let diagnostics_view = DiagnosticsView::new(runtime.clone());
        let settings_view = SettingsView::new(config, on_toast);

        let displays_page = stack.add_titled(&displays_view.root, Some("displays"), "Displays");
        displays_page.set_icon_name(Some("video-display-symbolic"));

        let diag_page =
            stack.add_titled(&diagnostics_view.root, Some("diagnostics"), "Diagnostics");
        diag_page.set_icon_name(Some("utilities-system-monitor-symbolic"));

        let settings_page = stack.add_titled(&settings_view.root, Some("settings"), "Settings");
        settings_page.set_icon_name(Some("preferences-system-symbolic"));

        let switcher = adw::ViewSwitcher::builder()
            .stack(&stack)
            .policy(adw::ViewSwitcherPolicy::Wide)
            .build();

        let header = adw::HeaderBar::new();
        header.set_title_widget(Some(&switcher));

        let toolbar_view = adw::ToolbarView::new();
        toolbar_view.add_top_bar(&header);
        toolbar_view.set_content(Some(&stack));

        toast_overlay.set_child(Some(&toolbar_view));

        let window = adw::ApplicationWindow::builder()
            .application(app)
            .title("LinuxCast")
            .default_width(760)
            .default_height(560)
            .content(&toast_overlay)
            .build();

        // Ensure CastingSession and discovery are torn down cleanly on window close
        let rt_close = runtime;
        let mgr_close = discovery_manager;
        let session_close = casting_session;
        window.connect_close_request(move |_| {
            rt_close.block_on(async {
                session_close.shutdown().await;
                mgr_close.shutdown().await;
            });
            glib::Propagation::Proceed
        });

        Self { window }
    }

    pub fn present(&self) {
        self.window.present();
    }
}

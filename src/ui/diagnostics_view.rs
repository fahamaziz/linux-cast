use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use gtk4::glib;
use gtk4::prelude::*;
use libadwaita as adw;
use libadwaita::prelude::*;
use tokio::runtime::Runtime;
use tracing::info;

use crate::diagnostics::{CheckStatus, DiagnosticsReport};

/// Diagnostics page displaying live NetworkManager, wpa_supplicant, Wi-Fi P2P, PipeWire,
/// xdg-desktop-portal, and GStreamer checks.
#[derive(Clone)]
pub struct DiagnosticsView {
    pub root: adw::PreferencesPage,
    group: Rc<RefCell<adw::PreferencesGroup>>,
    rows: Rc<RefCell<Vec<adw::ActionRow>>>,
    refresh_button: gtk4::Button,
    runtime: Arc<Runtime>,
}

impl DiagnosticsView {
    pub fn new(runtime: Arc<Runtime>) -> Self {
        let page = adw::PreferencesPage::builder()
            .title("Diagnostics")
            .icon_name("utilities-system-monitor-symbolic")
            .build();

        let refresh_button = gtk4::Button::with_label("Re-run Checks");
        refresh_button.add_css_class("flat");

        let group = adw::PreferencesGroup::builder()
            .title("System &amp; Protocol Readiness")
            .description("Live checks of Linux desktop, Wi-Fi Direct, and media dependencies")
            .header_suffix(&refresh_button)
            .build();

        page.add(&group);

        let view = Self {
            root: page,
            group: Rc::new(RefCell::new(group)),
            rows: Rc::new(RefCell::new(Vec::new())),
            refresh_button: refresh_button.clone(),
            runtime,
        };

        let view_clone = view.clone();
        refresh_button.connect_clicked(move |_| {
            view_clone.run_checks();
        });

        view.run_checks();
        view
    }

    pub fn run_checks(&self) {
        self.refresh_button.set_sensitive(false);
        self.refresh_button.set_label("Checking…");

        let (tx, rx) = async_channel::bounded::<DiagnosticsReport>(1);
        self.runtime.spawn(async move {
            let report = DiagnosticsReport::run_all().await;
            let _ = tx.send(report).await;
        });

        let view = self.clone();
        glib::MainContext::default().spawn_local(async move {
            if let Ok(report) = rx.recv().await {
                view.apply_report(report);
            }
            view.refresh_button.set_sensitive(true);
            view.refresh_button.set_label("Re-run Checks");
        });
    }

    fn apply_report(&self, report: DiagnosticsReport) {
        info!(
            count = report.items.len(),
            wayland = report.wayland_session,
            "updated diagnostics view"
        );

        let group = self.group.borrow();
        let mut rows = self.rows.borrow_mut();
        for old_row in rows.drain(..) {
            group.remove(&old_row);
        }

        for item in report.items {
            let title = glib::markup_escape_text(&item.name);
            let subtitle = glib::markup_escape_text(&format!("{} — {}", item.summary, item.detail));
            let row = adw::ActionRow::builder()
                .title(title.as_str())
                .subtitle(subtitle.as_str())
                .build();

            let icon = gtk4::Image::from_icon_name(item.status.icon_name());
            match item.status {
                CheckStatus::Available => icon.add_css_class("success"),
                CheckStatus::Warning => icon.add_css_class("warning"),
                CheckStatus::Unavailable => icon.add_css_class("error"),
            }
            row.add_prefix(&icon);

            let badge = gtk4::Label::new(Some(item.status.label()));
            badge.add_css_class("dim-label");
            row.add_suffix(&badge);

            group.add(&row);
            rows.push(row);
        }
    }
}

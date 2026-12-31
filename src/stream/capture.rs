use std::os::fd::OwnedFd;

use ashpd::desktop::screencast::{
    CursorMode, OpenPipeWireRemoteOptions, Screencast, SelectSourcesOptions, SourceType,
    StartCastOptions,
};
use ashpd::desktop::{PersistMode, ResponseError};
use ashpd::Error as AshpdError;
use tracing::{info, warn};

use crate::error::{AppError, AppResult};

/// Active Wayland ScreenCast portal session holding the PipeWire FD, node ID, and portal handle.
pub struct PortalCaptureSession {
    pub pipewire_fd: OwnedFd,
    pub node_id: u32,
    pub size: Option<(i32, i32)>,
    session: ashpd::desktop::Session<Screencast>,
}

impl PortalCaptureSession {
    /// Close the xdg-desktop-portal ScreenCast session cleanly, releasing compositor capture.
    pub async fn close(self) {
        info!(node_id = self.node_id, "closing ScreenCast portal session");
        if let Err(e) = self.session.close().await {
            warn!(error = %e, "failed to close ScreenCast portal session cleanly");
        }
    }
}

/// Requests Wayland screen-capture permission via `org.freedesktop.portal.ScreenCast`.
pub struct ScreenCastHandle;

impl ScreenCastHandle {
    /// Prompt the user via GNOME's xdg-desktop-portal for a monitor/window stream and open
    /// the PipeWire remote FD.
    pub async fn request_capture() -> AppResult<PortalCaptureSession> {
        info!("creating xdg-desktop-portal ScreenCast session");
        let proxy = Screencast::new()
            .await
            .map_err(|e| map_ashpd_error("connecting to ScreenCast portal", e))?;

        let session = proxy
            .create_session(Default::default())
            .await
            .map_err(|e| map_ashpd_error("creating ScreenCast session", e))?;

        let select_opts = SelectSourcesOptions::default()
            .set_sources(SourceType::MONITOR | SourceType::WINDOW)
            .set_multiple(false)
            .set_cursor_mode(CursorMode::EMBEDDED)
            .set_persist_mode(PersistMode::DoNot);

        proxy
            .select_sources(&session, select_opts)
            .await
            .map_err(|e| map_ashpd_error("selecting ScreenCast sources", e))?;

        info!("waiting for user screen-sharing permission in GNOME portal");
        let response = proxy
            .start(&session, None, StartCastOptions::default())
            .await
            .map_err(|e| map_ashpd_error("starting ScreenCast portal prompt", e))?
            .response()
            .map_err(|e| map_ashpd_error("receiving ScreenCast portal response", e))?;

        let stream = response.streams().first().ok_or_else(|| {
            AppError::CaptureFailed("portal returned no PipeWire streams".to_string())
        })?;

        let node_id = stream.pipe_wire_node_id();
        let size = stream.size();

        let pipewire_fd = proxy
            .open_pipe_wire_remote(&session, OpenPipeWireRemoteOptions::default())
            .await
            .map_err(|e| map_ashpd_error("opening PipeWire remote FD", e))?;

        info!(
            node_id,
            ?size,
            "ScreenCast portal permission granted; PipeWire stream ready"
        );

        Ok(PortalCaptureSession {
            pipewire_fd,
            node_id,
            size,
            session,
        })
    }
}

fn map_ashpd_error(ctx: &str, err: AshpdError) -> AppError {
    match err {
        AshpdError::Response(ResponseError::Cancelled) => {
            warn!(context = ctx, "user cancelled screen-capture permission");
            AppError::PermissionDenied
        }
        other => AppError::CaptureFailed(format!("{ctx}: {other}")),
    }
}

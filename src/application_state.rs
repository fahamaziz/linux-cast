use std::fmt;

use crate::error::{AppError, AppResult};

/// All UI and connection states for the application lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppState {
    Idle,
    Discovering,
    DisplaysFound { count: usize },
    Connecting { display_name: String },
    Negotiating { display_name: String },
    WaitingForPermission { display_name: String },
    Streaming { display_name: String },
    Disconnecting { display_name: String },
    Failed { reason: String },
}

impl Default for AppState {
    fn default() -> Self {
        Self::Idle
    }
}

impl fmt::Display for AppState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Idle => write!(f, "Idle"),
            Self::Discovering => write!(f, "Discovering"),
            Self::DisplaysFound { count } => write!(f, "DisplaysFound({count})"),
            Self::Connecting { display_name } => write!(f, "Connecting({display_name})"),
            Self::Negotiating { display_name } => write!(f, "Negotiating({display_name})"),
            Self::WaitingForPermission { display_name } => {
                write!(f, "WaitingForPermission({display_name})")
            }
            Self::Streaming { display_name } => write!(f, "Streaming({display_name})"),
            Self::Disconnecting { display_name } => write!(f, "Disconnecting({display_name})"),
            Self::Failed { reason } => write!(f, "Failed({reason})"),
        }
    }
}

impl AppState {
    /// Human-readable status text for the main window status bar/banner.
    pub fn status_text(&self) -> String {
        match self {
            Self::Idle => "Ready — click Discover to scan for wireless displays".to_string(),
            Self::Discovering => "Scanning for nearby Miracast receivers…".to_string(),
            Self::DisplaysFound { count } => {
                format!("Found {count} compatible wireless display(s)")
            }
            Self::Connecting { display_name } => {
                format!("Connecting to {display_name} via Wi-Fi Direct…")
            }
            Self::Negotiating { display_name } => {
                format!("Negotiating Miracast session with {display_name}…")
            }
            Self::WaitingForPermission { display_name } => {
                format!("Waiting for screen-capture permission for {display_name}…")
            }
            Self::Streaming { display_name } => {
                format!("Streaming desktop to {display_name}")
            }
            Self::Disconnecting { display_name } => {
                format!("Disconnecting from {display_name}…")
            }
            Self::Failed { reason } => format!("Connection failed: {reason}"),
        }
    }

    pub fn is_busy(&self) -> bool {
        matches!(
            self,
            Self::Discovering
                | Self::Connecting { .. }
                | Self::Negotiating { .. }
                | Self::WaitingForPermission { .. }
                | Self::Disconnecting { .. }
        )
    }
}

/// Events that drive validated transitions in [`ApplicationStateMachine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateEvent {
    StartDiscovery,
    DiscoveryCompleted { count: usize },
    BeginConnect { display_name: String },
    BeginNegotiation,
    RequestScreenPermission,
    StartStreaming,
    BeginDisconnect,
    Disconnected,
    Fail { reason: String },
    Reset,
}

impl fmt::Display for StateEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StartDiscovery => write!(f, "StartDiscovery"),
            Self::DiscoveryCompleted { count } => write!(f, "DiscoveryCompleted({count})"),
            Self::BeginConnect { display_name } => write!(f, "BeginConnect({display_name})"),
            Self::BeginNegotiation => write!(f, "BeginNegotiation"),
            Self::RequestScreenPermission => write!(f, "RequestScreenPermission"),
            Self::StartStreaming => write!(f, "StartStreaming"),
            Self::BeginDisconnect => write!(f, "BeginDisconnect"),
            Self::Disconnected => write!(f, "Disconnected"),
            Self::Fail { reason } => write!(f, "Fail({reason})"),
            Self::Reset => write!(f, "Reset"),
        }
    }
}

/// Deterministic state machine ensuring UI and backend states remain consistent.
#[derive(Debug, Default)]
pub struct ApplicationStateMachine {
    state: AppState,
}

impl ApplicationStateMachine {
    pub fn new() -> Self {
        Self {
            state: AppState::Idle,
        }
    }

    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Attempt to apply `event`, returning the new state or [`AppError::InvalidStateTransition`].
    pub fn transition(&mut self, event: StateEvent) -> AppResult<&AppState> {
        let next = match (&self.state, &event) {
            // Discovery can start from Idle, DisplaysFound, or Failed
            (
                AppState::Idle | AppState::DisplaysFound { .. } | AppState::Failed { .. },
                StateEvent::StartDiscovery,
            ) => AppState::Discovering,

            // Discovery completion
            (AppState::Discovering, StateEvent::DiscoveryCompleted { count: 0 }) => AppState::Idle,
            (AppState::Discovering, StateEvent::DiscoveryCompleted { count }) => {
                AppState::DisplaysFound { count: *count }
            }

            // Connection flow
            (AppState::DisplaysFound { .. }, StateEvent::BeginConnect { display_name }) => {
                AppState::Connecting {
                    display_name: display_name.clone(),
                }
            }
            (AppState::Connecting { display_name }, StateEvent::BeginNegotiation) => {
                AppState::Negotiating {
                    display_name: display_name.clone(),
                }
            }
            (AppState::Negotiating { display_name }, StateEvent::RequestScreenPermission) => {
                AppState::WaitingForPermission {
                    display_name: display_name.clone(),
                }
            }
            (AppState::WaitingForPermission { display_name }, StateEvent::StartStreaming) => {
                AppState::Streaming {
                    display_name: display_name.clone(),
                }
            }

            // Clean disconnection from any active session state
            (
                AppState::Connecting { display_name }
                | AppState::Negotiating { display_name }
                | AppState::WaitingForPermission { display_name }
                | AppState::Streaming { display_name },
                StateEvent::BeginDisconnect,
            ) => AppState::Disconnecting {
                display_name: display_name.clone(),
            },
            (AppState::Disconnecting { .. }, StateEvent::Disconnected) => AppState::Idle,

            // Failure can occur from any non-Idle state (or even Idle if a subsystem check fails)
            (_, StateEvent::Fail { reason }) => AppState::Failed {
                reason: reason.clone(),
            },

            // Explicit reset to Idle
            (AppState::Failed { .. } | AppState::DisplaysFound { .. }, StateEvent::Reset) => {
                AppState::Idle
            }

            _ => {
                return Err(AppError::InvalidStateTransition {
                    from: self.state.to_string(),
                    event: event.to_string(),
                });
            }
        };

        self.state = next;
        Ok(&self.state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_happy_path_transitions() {
        let mut sm = ApplicationStateMachine::new();
        assert_eq!(sm.state(), &AppState::Idle);

        sm.transition(StateEvent::StartDiscovery).unwrap();
        assert_eq!(sm.state(), &AppState::Discovering);

        sm.transition(StateEvent::DiscoveryCompleted { count: 2 })
            .unwrap();
        assert_eq!(sm.state(), &AppState::DisplaysFound { count: 2 });

        sm.transition(StateEvent::BeginConnect {
            display_name: "Living Room TV".into(),
        })
        .unwrap();
        assert!(sm.state().is_busy());

        sm.transition(StateEvent::BeginNegotiation).unwrap();
        sm.transition(StateEvent::RequestScreenPermission).unwrap();
        sm.transition(StateEvent::StartStreaming).unwrap();
        assert_eq!(
            sm.state(),
            &AppState::Streaming {
                display_name: "Living Room TV".into()
            }
        );
        assert!(!sm.state().is_busy());

        sm.transition(StateEvent::BeginDisconnect).unwrap();
        sm.transition(StateEvent::Disconnected).unwrap();
        assert_eq!(sm.state(), &AppState::Idle);
    }

    #[test]
    fn zero_displays_returns_to_idle() {
        let mut sm = ApplicationStateMachine::new();
        sm.transition(StateEvent::StartDiscovery).unwrap();
        sm.transition(StateEvent::DiscoveryCompleted { count: 0 })
            .unwrap();
        assert_eq!(sm.state(), &AppState::Idle);
    }

    #[test]
    fn invalid_transition_is_rejected() {
        let mut sm = ApplicationStateMachine::new();
        let err = sm.transition(StateEvent::StartStreaming).unwrap_err();
        assert!(matches!(err, AppError::InvalidStateTransition { .. }));
        assert_eq!(sm.state(), &AppState::Idle);
    }

    #[test]
    fn failure_and_reset() {
        let mut sm = ApplicationStateMachine::new();
        sm.transition(StateEvent::StartDiscovery).unwrap();
        sm.transition(StateEvent::Fail {
            reason: "Wi-Fi disabled".into(),
        })
        .unwrap();
        assert!(matches!(sm.state(), AppState::Failed { .. }));

        sm.transition(StateEvent::Reset).unwrap();
        assert_eq!(sm.state(), &AppState::Idle);
    }
}

//! Formicarium browser client.
//!
//! A Bevy `App`/ECS schedule compiled to WebAssembly drives the authoritative
//! session protocol and projects the F1 Atlas into accessible DOM/SVG using
//! `web-sys`. No Bevy renderer/wgpu backend is linked in this iteration.

mod content;
mod dom;
mod protocol;
mod state;

use std::cell::RefCell;
use std::rc::Rc;

use bevy::app::AppExit;
use bevy::ecs::system::{NonSend, NonSendMut};
use bevy::prelude::*;
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;

use crate::content::{owner_short, player_label, region_name};
use crate::dom::{BrowserBridge, SocketEvent, UiAction, now_ms};
use crate::protocol::ClientMessage;
use crate::state::{
    ClientState, Connection, PendingClaim, PendingTransfer, PendingUpgrade, UiError,
};

fn pump_socket(mut state: ResMut<ClientState>, mut bridge: NonSendMut<BrowserBridge>) {
    let events = bridge.take_events();
    for event in events {
        match event {
            SocketEvent::Message(message) => {
                state.apply_message(message);
            }
            SocketEvent::ParseError(message) => {
                state.last_error = Some(UiError::new("STREAM_ERROR".to_string(), message, None));
                state.dirty = true;
            }
            SocketEvent::Error | SocketEvent::Closed => {
                if state.connection != Connection::Reconnecting {
                    state.connection = Connection::Reconnecting;
                    state.dirty = true;
                }
                bridge.close_socket();
                state.next_connect_at_ms = now_ms() + 1000.0;
            }
        }
    }
}

fn manage_connection(mut state: ResMut<ClientState>, mut bridge: NonSendMut<BrowserBridge>) {
    if state.connection == Connection::Live {
        return;
    }
    let now = now_ms();
    if !bridge.has_socket() && now >= state.next_connect_at_ms {
        match bridge.open_socket() {
            Ok(()) => {
                state.next_connect_at_ms = f64::INFINITY;
            }
            Err(_) => {
                state.next_connect_at_ms = now + 1000.0;
                state.dirty = true;
            }
        }
    }
}

fn handle_actions(mut state: ResMut<ClientState>, mut bridge: NonSendMut<BrowserBridge>) {
    let actions = bridge.take_actions();
    for action in actions {
        match action {
            UiAction::Select(id) => {
                if state.region(id).is_some() {
                    state.selected = Some(id);
                    if state.last_error.is_some() {
                        state.last_error = None;
                    }
                    state.dirty = true;
                }
            }
            UiAction::DismissError => {
                state.last_error = None;
                state.dirty = true;
            }
            UiAction::RetryNow => {
                bridge.close_socket();
                state.connection = if state.has_snapshot {
                    Connection::Reconnecting
                } else {
                    Connection::Connecting
                };
                state.next_connect_at_ms = 0.0;
                state.dirty = true;
            }
            UiAction::Expand(id) => {
                expand_region(&mut state, &mut bridge, id);
            }
            UiAction::ProposeTransfer { to, amount } => {
                propose_transfer(&mut state, &mut bridge, to, amount);
            }
            UiAction::AcceptProposal(id) => {
                proposal_action(&mut state, &mut bridge, id, ProposalAction::Accept);
            }
            UiAction::RejectProposal(id) => {
                proposal_action(&mut state, &mut bridge, id, ProposalAction::Reject);
            }
            UiAction::WithdrawProposal(id) => {
                proposal_action(&mut state, &mut bridge, id, ProposalAction::Withdraw);
            }
            UiAction::Upgrade => {
                upgrade_realm(&mut state, &mut bridge);
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ProposalAction {
    Accept,
    Reject,
    Withdraw,
}

fn next_request_id(state: &mut ClientState, prefix: &str) -> String {
    state.request_counter = state.request_counter.saturating_add(1);
    format!("{prefix}-{}", state.request_counter)
}

fn local_error(state: &mut ClientState, code: &str, message: impl Into<String>) {
    state.last_error = Some(UiError::new(code.to_string(), message.into(), None));
    state.dirty = true;
}

fn require_player(state: &mut ClientState, action: &str) -> bool {
    if state.player().is_some() {
        return true;
    }
    local_error(
        state,
        "forbidden",
        format!("Expectadores não podem {action}."),
    );
    false
}

fn require_live(state: &mut ClientState) -> bool {
    if state.connection == Connection::Live {
        return true;
    }
    local_error(
        state,
        "offline",
        "Sem conexão com o servidor; tenta novamente quando reconectar.",
    );
    false
}

fn send_or_fail(
    state: &mut ClientState,
    bridge: &mut BrowserBridge,
    message: &ClientMessage,
    request_id: &str,
) -> bool {
    match bridge.send(message) {
        Ok(()) => true,
        Err(error) => {
            state.last_error = Some(UiError::new(
                "offline".to_string(),
                error,
                Some(request_id.to_string()),
            ));
            state.connection = Connection::Reconnecting;
            state.dirty = true;
            bridge.close_socket();
            state.next_connect_at_ms = now_ms() + 1000.0;
            false
        }
    }
}

fn expand_region(state: &mut ClientState, bridge: &mut BrowserBridge, id: u32) {
    if !require_player(state, "enviar comandos de expansão") {
        return;
    }
    if state.pending_claim.is_some() {
        // The UI disables the button while a claim is pending; a queued
        // double-click before the next render is simply ignored.
        return;
    }
    let Some(region) = state.region(id).cloned() else {
        local_error(
            state,
            "invalid_region",
            format!("A província {id} não existe no mapa atual."),
        );
        return;
    };
    if !state.is_legal(id) {
        let (code, message) = if region.owner.is_some() {
            (
                "conflict",
                format!(
                    "A província {} já pertence a {}.",
                    region_name(id),
                    owner_short(region.owner)
                ),
            )
        } else {
            (
                "not_adjacent",
                format!(
                    "A província {} não é vizinha de nenhum território teu.",
                    region_name(id)
                ),
            )
        };
        local_error(state, code, message);
        return;
    }
    if let Some(stockpile) = state.stockpile
        && stockpile < region.resource as i64
    {
        local_error(
            state,
            "insufficient_resources",
            format!(
                "Custo {} acima do tesouro atual ({stockpile}).",
                region.resource
            ),
        );
        return;
    }
    if !require_live(state) {
        return;
    }
    let request_id = next_request_id(state, "claim");
    let message = ClientMessage::claim(request_id.clone(), id);
    if !send_or_fail(state, bridge, &message, &request_id) {
        return;
    }
    state.pending_claim = Some(PendingClaim {
        request_id,
        region: id,
    });
    state.last_error = None;
    state.last_event = Some(format!(
        "Comando enviado: expandir para {}.",
        region_name(id)
    ));
    state.dirty = true;
}

fn propose_transfer(state: &mut ClientState, bridge: &mut BrowserBridge, to: u32, amount: i64) {
    if !require_player(state, "propor transferências") {
        return;
    }
    if state.pending_transfer.is_some() {
        return;
    }
    if !require_live(state) {
        return;
    }
    let request_id = next_request_id(state, "propose");
    let message = ClientMessage::propose_transfer(request_id.clone(), to, amount);
    if !send_or_fail(state, bridge, &message, &request_id) {
        return;
    }
    state.pending_transfer = Some(PendingTransfer::Propose {
        request_id,
        to,
        amount,
    });
    state.last_error = None;
    state.last_event = Some(format!(
        "Proposta enviada: {} para {}.",
        amount,
        player_label(to)
    ));
    state.dirty = true;
}

fn proposal_action(
    state: &mut ClientState,
    bridge: &mut BrowserBridge,
    proposal_id: u64,
    action: ProposalAction,
) {
    let verb = match action {
        ProposalAction::Accept => "aceitar propostas",
        ProposalAction::Reject => "recusar propostas",
        ProposalAction::Withdraw => "retirar propostas",
    };
    if !require_player(state, verb) {
        return;
    }
    if state.pending_transfer.is_some() {
        return;
    }
    if !require_live(state) {
        return;
    }
    let (prefix, label, pending_label) = match action {
        ProposalAction::Accept => ("accept", "Aceitação", "aceitar"),
        ProposalAction::Reject => ("reject", "Recusa", "recusar"),
        ProposalAction::Withdraw => ("withdraw", "Retirada", "retirar"),
    };
    let request_id = next_request_id(state, prefix);
    let message = match action {
        ProposalAction::Accept => ClientMessage::accept_proposal(request_id.clone(), proposal_id),
        ProposalAction::Reject | ProposalAction::Withdraw => {
            ClientMessage::reject_proposal(request_id.clone(), proposal_id)
        }
    };
    if !send_or_fail(state, bridge, &message, &request_id) {
        return;
    }
    state.pending_transfer = Some(match action {
        ProposalAction::Accept => PendingTransfer::Accept {
            request_id,
            proposal_id,
        },
        ProposalAction::Reject | ProposalAction::Withdraw => PendingTransfer::Reject {
            request_id,
            proposal_id,
        },
    });
    state.last_error = None;
    state.last_event = Some(format!(
        "{label} enviada para a proposta #{proposal_id} ({pending_label})."
    ));
    state.dirty = true;
}

fn upgrade_realm(state: &mut ClientState, bridge: &mut BrowserBridge) {
    if !require_player(state, "melhorar o reino") {
        return;
    }
    if state.pending_upgrade.is_some() {
        return;
    }
    if !require_live(state) {
        return;
    }
    let request_id = next_request_id(state, "upgrade");
    let message = ClientMessage::upgrade(request_id.clone());
    if !send_or_fail(state, bridge, &message, &request_id) {
        return;
    }
    state.pending_upgrade = Some(PendingUpgrade { request_id });
    state.last_error = None;
    state.last_event = Some("Melhoria do reino enviada (10 madeira).".to_string());
    state.dirty = true;
}

fn render_ui(mut state: ResMut<ClientState>, bridge: NonSend<BrowserBridge>) {
    if !state.dirty {
        return;
    }
    bridge.render(&state);
    state.dirty = false;
}

fn run_browser_app(mut app: App) -> AppExit {
    app.update();
    let app = Rc::new(RefCell::new(app));
    let frame = Rc::new(RefCell::new(None::<Closure<dyn FnMut()>>));
    let frame_clone = Rc::clone(&frame);
    *frame.borrow_mut() = Some(Closure::<dyn FnMut()>::new(move || {
        app.borrow_mut().update();
        if let Some(window) = web_sys::window()
            && let Some(callback) = frame_clone.borrow().as_ref()
        {
            let _ = window.request_animation_frame(callback.as_ref().unchecked_ref());
        }
    }));
    if let Some(window) = web_sys::window()
        && let Some(callback) = frame.borrow().as_ref()
    {
        let _ = window.request_animation_frame(callback.as_ref().unchecked_ref());
    }
    // Keep the requestAnimationFrame closure alive for the lifetime of the page.
    std::mem::forget(frame);
    AppExit::Success
}

#[wasm_bindgen(start)]
pub fn start() -> Result<(), JsValue> {
    console_error_panic_hook::set_once();
    let window = web_sys::window().ok_or_else(|| JsValue::from_str("no browser window"))?;
    let document = window
        .document()
        .ok_or_else(|| JsValue::from_str("no browser document"))?;
    let (role, ws_url, protocols) = dom::read_config(&window)?;
    let bridge = BrowserBridge::new(window, document, ws_url, protocols)?;
    let state = ClientState::new(role);
    let mut app = App::new();
    app.insert_resource(state);
    app.insert_non_send(bridge);
    app.add_systems(
        Update,
        (pump_socket, manage_connection, handle_actions, render_ui).chain(),
    );
    app.set_runner(run_browser_app);
    app.run();
    Ok(())
}

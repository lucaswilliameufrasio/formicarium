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

use crate::content::{owner_short, region_name};
use crate::dom::{BrowserBridge, SocketEvent, UiAction, now_ms};
use crate::protocol::ClientMessage;
use crate::state::{ClientState, Connection, PendingClaim, UiError};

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
        }
    }
}

fn expand_region(state: &mut ClientState, bridge: &mut BrowserBridge, id: u32) {
    let Some(_player) = state.player() else {
        state.last_error = Some(UiError::new(
            "forbidden".to_string(),
            "Expectadores não podem enviar comandos de expansão.".to_string(),
            None,
        ));
        state.dirty = true;
        return;
    };
    if state.pending_claim.is_some() {
        // The UI disables the button while a claim is pending; a queued
        // double-click before the next render is simply ignored.
        return;
    }
    let Some(region) = state.region(id).cloned() else {
        state.last_error = Some(UiError::new(
            "invalid_region".to_string(),
            format!("A província {id} não existe no mapa atual."),
            None,
        ));
        state.dirty = true;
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
        state.last_error = Some(UiError::new(code.to_string(), message, None));
        state.dirty = true;
        return;
    }
    if let Some(stockpile) = state.stockpile
        && stockpile < region.resource as i64
    {
        state.last_error = Some(UiError::new(
            "insufficient_resources".to_string(),
            format!(
                "Custo {} acima do tesouro atual ({stockpile}).",
                region.resource
            ),
            None,
        ));
        state.dirty = true;
        return;
    }
    if state.connection != Connection::Live {
        state.last_error = Some(UiError::new(
            "offline".to_string(),
            "Sem conexão com o servidor; tenta novamente quando reconectar.".to_string(),
            None,
        ));
        state.dirty = true;
        return;
    }
    state.request_counter = state.request_counter.saturating_add(1);
    let request_id = format!("claim-{}", state.request_counter);
    let message = ClientMessage::claim(request_id.clone(), id);
    match bridge.send(&message) {
        Ok(()) => {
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
        Err(error) => {
            state.last_error = Some(UiError::new("offline".to_string(), error, Some(request_id)));
            state.connection = Connection::Reconnecting;
            state.dirty = true;
            bridge.close_socket();
            state.next_connect_at_ms = now_ms() + 1000.0;
        }
    }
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
    let (role, ws_url) = dom::read_config(&window)?;
    let bridge = BrowserBridge::new(window, document, ws_url.clone())?;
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

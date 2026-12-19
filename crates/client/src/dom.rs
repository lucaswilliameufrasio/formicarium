//! DOM/SVG projection and WebSocket bridge for the Bevy client.

use std::cell::RefCell;
use std::collections::{BTreeSet, VecDeque};
use std::rc::Rc;

use js_sys::{Array, Date};
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;
use web_sys::{
    CloseEvent, Document, Element, Event, HtmlElement, HtmlInputElement, HtmlSelectElement,
    KeyboardEvent, MessageEvent, UrlSearchParams, WebSocket, Window,
};

use crate::content::{
    owner_color, owner_label, owner_short, player_label, region_name, region_terrain, role_label,
    terrain_label,
};
use crate::protocol::{ClientMessage, ServerMessage};
use crate::state::{ClientRole, ClientState, Connection, PendingTransfer};

#[derive(Debug)]
pub enum SocketEvent {
    Message(ServerMessage),
    ParseError(String),
    Error,
    Closed,
}

#[derive(Debug)]
pub enum UiAction {
    Select(u32),
    Expand(u32),
    ProposeTransfer { to: u32, amount: i64 },
    AcceptProposal(u64),
    RejectProposal(u64),
    WithdrawProposal(u64),
    Upgrade,
    DismissError,
    RetryNow,
}

pub fn now_ms() -> f64 {
    Date::now()
}

fn js_err(message: impl Into<String>) -> JsValue {
    JsValue::from_str(&message.into())
}

fn element(document: &Document, id: &str) -> Result<Element, JsValue> {
    document
        .get_element_by_id(id)
        .ok_or_else(|| js_err(format!("element #{id} not found")))
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn stored_token(window: &Window, room: &str) -> Option<String> {
    let storage = window.session_storage().ok().flatten()?;
    let key = format!("atlas.token.{room}");
    storage
        .get_item(&key)
        .ok()
        .flatten()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Returns the initial role plus the WebSocket URL and optional subprotocols.
/// Session tokens live in `sessionStorage` per room (`atlas.token.<room>`)
/// and are sent as `["atlas", token]`; explicit demo links use query params.
pub fn read_config(window: &Window) -> Result<(ClientRole, String, Option<Vec<String>>), JsValue> {
    let location = window.location();
    let search = location.search()?;
    let params = UrlSearchParams::new_with_str(&search)?;
    let room = params
        .get("room")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "default".to_string());
    let role_param = params.get("role").unwrap_or_else(|| "player".to_string());
    let role = if role_param == "spectator" {
        ClientRole::Spectator
    } else {
        let id = params
            .get("id")
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|id| *id > 0)
            .unwrap_or(1);
        ClientRole::Player(id)
    };
    let hostname = location.hostname()?;
    let server = params
        .get("server")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| format!("{hostname}:8080"));
    let scheme = if location.protocol()? == "https:" {
        "wss"
    } else {
        "ws"
    };
    let demo_requested = params.has("demo") && params.get("demo").as_deref() != Some("0");
    let token = if demo_requested {
        None
    } else {
        stored_token(window, &room)
    };
    let encoded_room = String::from(js_sys::encode_uri_component(&room));
    let (ws_url, protocols) = if let Some(token) = token {
        (
            format!("{scheme}://{server}/ws?room={encoded_room}"),
            Some(vec!["atlas".to_string(), token]),
        )
    } else {
        let ws_url = match role {
            ClientRole::Player(id) => {
                format!("{scheme}://{server}/ws?room={encoded_room}&role=player&id={id}")
            }
            ClientRole::Spectator => {
                format!("{scheme}://{server}/ws?room={encoded_room}&role=spectator")
            }
        };
        (ws_url, None)
    };
    Ok((role, ws_url, protocols))
}

fn read_transfer_form(container: &Element) -> (u32, i64) {
    let to = container
        .query_selector("#transfer-to")
        .ok()
        .flatten()
        .and_then(|element| element.dyn_into::<HtmlSelectElement>().ok())
        .and_then(|select| select.value().parse::<u32>().ok())
        .unwrap_or(0);
    let amount = container
        .query_selector("#transfer-amount")
        .ok()
        .flatten()
        .and_then(|element| element.dyn_into::<HtmlInputElement>().ok())
        .and_then(|input| input.value().parse::<i64>().ok())
        .unwrap_or(0);
    (to, amount)
}

pub struct BrowserBridge {
    window: Window,
    map_host: Element,
    inspector: Element,
    economy_body: Element,
    transfers_body: Element,
    ledger: Element,
    resources: Element,
    status_pill: Element,
    role_chip: Element,
    banner: Element,
    version_chip: Element,
    map_foot: Element,
    event_note: Element,
    region_chip: Element,
    ledger_role: Element,
    ws: Option<WebSocket>,
    protocols: Option<Vec<String>>,
    onmessage: Option<Closure<dyn FnMut(MessageEvent)>>,
    onerror: Option<Closure<dyn FnMut(Event)>>,
    onclose: Option<Closure<dyn FnMut(CloseEvent)>>,
    _map_click: Closure<dyn FnMut(Event)>,
    _map_key: Closure<dyn FnMut(KeyboardEvent)>,
    _inspector_click: Closure<dyn FnMut(Event)>,
    _economy_click: Closure<dyn FnMut(Event)>,
    _transfers_click: Closure<dyn FnMut(Event)>,
    _transfers_submit: Closure<dyn FnMut(Event)>,
    _banner_click: Closure<dyn FnMut(Event)>,
    events: Rc<RefCell<VecDeque<SocketEvent>>>,
    actions: Rc<RefCell<VecDeque<UiAction>>>,
    ws_url: String,
}

impl BrowserBridge {
    pub fn new(
        window: Window,
        document: Document,
        ws_url: String,
        protocols: Option<Vec<String>>,
    ) -> Result<Self, JsValue> {
        let map_host = element(&document, "map-host")?;
        let inspector = element(&document, "inspector")?;
        let economy_body = element(&document, "economy-body")?;
        let transfers_body = element(&document, "transfers-body")?;
        let ledger = element(&document, "ledger")?;
        let resources = element(&document, "resources")?;
        let status_pill = element(&document, "status-pill")?;
        let role_chip = element(&document, "role-chip")?;
        let banner = element(&document, "banner")?;
        let version_chip = element(&document, "version-chip")?;
        let map_foot = element(&document, "map-foot")?;
        let event_note = element(&document, "event-note")?;
        let region_chip = element(&document, "region-chip")?;
        let ledger_role = element(&document, "ledger-role")?;

        let events = Rc::new(RefCell::new(VecDeque::new()));
        let actions = Rc::new(RefCell::new(VecDeque::new()));

        let map_actions = Rc::clone(&actions);
        let map_click = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            if let Some(target) = event
                .target()
                .and_then(|target| target.dyn_into::<Element>().ok())
                && let Ok(Some(region)) = target.closest(".region")
                && let Some(id) = region
                    .get_attribute("data-id")
                    .and_then(|value| value.parse::<u32>().ok())
            {
                map_actions.borrow_mut().push_back(UiAction::Select(id));
            }
        });
        map_host.add_event_listener_with_callback("click", map_click.as_ref().unchecked_ref())?;

        let key_actions = Rc::clone(&actions);
        let map_key = Closure::<dyn FnMut(KeyboardEvent)>::new(move |event: KeyboardEvent| {
            if (event.key() == "Enter" || event.key() == " ")
                && let Some(target) = event
                    .target()
                    .and_then(|target| target.dyn_into::<Element>().ok())
                && let Ok(Some(region)) = target.closest(".region")
                && let Some(id) = region
                    .get_attribute("data-id")
                    .and_then(|value| value.parse::<u32>().ok())
            {
                event.prevent_default();
                key_actions.borrow_mut().push_back(UiAction::Select(id));
            }
        });
        map_host.add_event_listener_with_callback("keydown", map_key.as_ref().unchecked_ref())?;

        let inspector_actions = Rc::clone(&actions);
        let inspector_click = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            let Some(target) = event
                .target()
                .and_then(|target| target.dyn_into::<Element>().ok())
            else {
                return;
            };
            let Ok(Some(action_el)) = target.closest("[data-action]") else {
                return;
            };
            let Some(action) = action_el.get_attribute("data-action") else {
                return;
            };
            let id = action_el
                .get_attribute("data-id")
                .and_then(|value| value.parse::<u32>().ok());
            match action.as_str() {
                "select" => {
                    if let Some(id) = id {
                        inspector_actions
                            .borrow_mut()
                            .push_back(UiAction::Select(id));
                    }
                }
                "expand" => {
                    if let Some(id) = id {
                        inspector_actions
                            .borrow_mut()
                            .push_back(UiAction::Expand(id));
                    }
                }
                "dismiss" => inspector_actions
                    .borrow_mut()
                    .push_back(UiAction::DismissError),
                _ => {}
            }
        });
        inspector
            .add_event_listener_with_callback("click", inspector_click.as_ref().unchecked_ref())?;

        let economy_actions = Rc::clone(&actions);
        let economy_click = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            let Some(target) = event
                .target()
                .and_then(|target| target.dyn_into::<Element>().ok())
            else {
                return;
            };
            if let Ok(Some(action_el)) = target.closest("[data-action]")
                && action_el.get_attribute("data-action").as_deref() == Some("upgrade")
            {
                economy_actions.borrow_mut().push_back(UiAction::Upgrade);
            }
        });
        economy_body
            .add_event_listener_with_callback("click", economy_click.as_ref().unchecked_ref())?;

        let transfers_actions = Rc::clone(&actions);
        let transfers_panel = transfers_body.clone();
        let transfers_click = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            let Some(target) = event
                .target()
                .and_then(|target| target.dyn_into::<Element>().ok())
            else {
                return;
            };
            let Ok(Some(action_el)) = target.closest("[data-action]") else {
                return;
            };
            let action = action_el.get_attribute("data-action").unwrap_or_default();
            let proposal_id = action_el
                .get_attribute("data-proposal-id")
                .and_then(|value| value.parse::<u64>().ok());
            match action.as_str() {
                "propose" => {
                    event.prevent_default();
                    let (to, amount) = read_transfer_form(&transfers_panel);
                    transfers_actions
                        .borrow_mut()
                        .push_back(UiAction::ProposeTransfer { to, amount });
                }
                "accept" => {
                    if let Some(id) = proposal_id {
                        transfers_actions
                            .borrow_mut()
                            .push_back(UiAction::AcceptProposal(id));
                    }
                }
                "reject" => {
                    if let Some(id) = proposal_id {
                        transfers_actions
                            .borrow_mut()
                            .push_back(UiAction::RejectProposal(id));
                    }
                }
                "withdraw" => {
                    if let Some(id) = proposal_id {
                        transfers_actions
                            .borrow_mut()
                            .push_back(UiAction::WithdrawProposal(id));
                    }
                }
                _ => {}
            }
        });
        transfers_body
            .add_event_listener_with_callback("click", transfers_click.as_ref().unchecked_ref())?;

        let transfers_submit_actions = Rc::clone(&actions);
        let transfers_submit_panel = transfers_body.clone();
        let transfers_submit = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            event.prevent_default();
            let (to, amount) = read_transfer_form(&transfers_submit_panel);
            transfers_submit_actions
                .borrow_mut()
                .push_back(UiAction::ProposeTransfer { to, amount });
        });
        transfers_body.add_event_listener_with_callback(
            "submit",
            transfers_submit.as_ref().unchecked_ref(),
        )?;

        let banner_actions = Rc::clone(&actions);
        let banner_click = Closure::<dyn FnMut(Event)>::new(move |event: Event| {
            if let Some(target) = event
                .target()
                .and_then(|target| target.dyn_into::<Element>().ok())
                && let Ok(Some(_)) = target.closest("[data-action=\"retry\"]")
            {
                banner_actions.borrow_mut().push_back(UiAction::RetryNow);
            }
        });
        banner.add_event_listener_with_callback("click", banner_click.as_ref().unchecked_ref())?;

        Ok(Self {
            window,
            map_host,
            inspector,
            economy_body,
            transfers_body,
            ledger,
            resources,
            status_pill,
            role_chip,
            banner,
            version_chip,
            map_foot,
            event_note,
            region_chip,
            ledger_role,
            ws: None,
            protocols,
            onmessage: None,
            onerror: None,
            onclose: None,
            _map_click: map_click,
            _map_key: map_key,
            _inspector_click: inspector_click,
            _economy_click: economy_click,
            _transfers_click: transfers_click,
            _transfers_submit: transfers_submit,
            _banner_click: banner_click,
            events,
            actions,
            ws_url,
        })
    }

    pub fn open_socket(&mut self) -> Result<(), String> {
        self.close_socket();
        let ws = if let Some(protocols) = &self.protocols
            && !protocols.is_empty()
        {
            let values = Array::new();
            for protocol in protocols {
                values.push(&JsValue::from_str(protocol));
            }
            let values: JsValue = values.into();
            WebSocket::new_with_str_sequence(&self.ws_url, &values)
                .map_err(|_| "WebSocket inválido".to_string())?
        } else {
            WebSocket::new(&self.ws_url).map_err(|_| "WebSocket inválido".to_string())?
        };
        let message_events = Rc::clone(&self.events);
        let onmessage = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
            let Some(text) = event.data().as_string() else {
                message_events
                    .borrow_mut()
                    .push_back(SocketEvent::ParseError(
                        "O servidor enviou uma mensagem não textual.".to_string(),
                    ));
                return;
            };
            match serde_json::from_str::<ServerMessage>(&text) {
                Ok(message) => message_events
                    .borrow_mut()
                    .push_back(SocketEvent::Message(message)),
                Err(error) => message_events
                    .borrow_mut()
                    .push_back(SocketEvent::ParseError(format!(
                        "Resposta inválida do servidor: {error}"
                    ))),
            }
        });
        let error_events = Rc::clone(&self.events);
        let onerror = Closure::<dyn FnMut(Event)>::new(move |_event: Event| {
            error_events.borrow_mut().push_back(SocketEvent::Error);
        });
        let close_events = Rc::clone(&self.events);
        let onclose = Closure::<dyn FnMut(CloseEvent)>::new(move |_event: CloseEvent| {
            close_events.borrow_mut().push_back(SocketEvent::Closed);
        });
        ws.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));
        ws.set_onerror(Some(onerror.as_ref().unchecked_ref()));
        ws.set_onclose(Some(onclose.as_ref().unchecked_ref()));
        self.ws = Some(ws);
        self.onmessage = Some(onmessage);
        self.onerror = Some(onerror);
        self.onclose = Some(onclose);
        Ok(())
    }

    pub fn close_socket(&mut self) {
        if let Some(ws) = self.ws.take() {
            ws.set_onmessage(None);
            ws.set_onerror(None);
            ws.set_onclose(None);
            let _ = ws.close();
        }
        self.onmessage = None;
        self.onerror = None;
        self.onclose = None;
    }

    pub fn has_socket(&self) -> bool {
        self.ws.is_some()
    }

    pub fn send(&self, message: &ClientMessage) -> Result<(), String> {
        let ws = self.ws.as_ref().ok_or_else(|| "sem conexão".to_string())?;
        let text = serde_json::to_string(message).map_err(|error| error.to_string())?;
        ws.send_with_str(&text)
            .map_err(|_| "falha ao enviar comando".to_string())
    }

    pub fn take_events(&self) -> Vec<SocketEvent> {
        self.events.borrow_mut().drain(..).collect()
    }

    pub fn take_actions(&self) -> Vec<UiAction> {
        self.actions.borrow_mut().drain(..).collect()
    }

    pub fn render(&self, state: &ClientState) {
        self.role_chip
            .set_text_content(Some(&role_label(state.role)));
        self.version_chip
            .set_text_content(Some(&if state.has_snapshot {
                format!("versão {}", state.version)
            } else {
                "versão —".to_string()
            }));
        self.resources.set_inner_html(&render_resources(state));
        let status_class = match state.connection {
            Connection::Live => "status live",
            Connection::Connecting => "status",
            Connection::Reconnecting => "status reconnecting",
        };
        let status_text = match state.connection {
            Connection::Live => "Ao vivo",
            Connection::Connecting => "Conectando…",
            Connection::Reconnecting => "Reconectando…",
        };
        self.status_pill.set_class_name(status_class);
        self.status_pill
            .set_inner_html(&format!("<i></i><span>{status_text}</span>"));

        if state.connection == Connection::Live {
            self.banner.set_inner_html("");
        } else {
            let message = if state.has_snapshot {
                "Conexão interrompida — mostrando o último estado conhecido. Tentando reconectar…"
            } else {
                "Conectando ao servidor WebSocket… O mapa aparece quando o snapshot chegar."
            };
            self.banner.set_inner_html(&format!(
                "<div class=\"banner reconnecting\" role=\"status\"><span>{message}</span><button type=\"button\" data-action=\"retry\">Tentar agora</button></div>"
            ));
        }

        let stale = state.connection != Connection::Live && state.has_snapshot;
        self.map_host
            .set_class_name(if stale { "map-host stale" } else { "map-host" });
        // InnerHTML replacement would otherwise drop keyboard focus after
        // selecting a region or while an inspector/transfer control is focused.
        let document = self.window.document();
        let active = document
            .as_ref()
            .and_then(|document| document.active_element());
        let focused_region = active
            .as_ref()
            .and_then(|element| element.closest(".region").ok().flatten())
            .and_then(|region| region.get_attribute("data-id"));
        let focused_id = active
            .as_ref()
            .and_then(|element| element.get_attribute("id"))
            .filter(|id| !id.is_empty());
        let focused_action = active
            .as_ref()
            .and_then(|element| element.closest("[data-action]").ok().flatten())
            .and_then(|control| {
                Some((
                    control.get_attribute("data-action")?,
                    control.get_attribute("data-id"),
                    control.get_attribute("data-proposal-id"),
                ))
            });
        let saved_transfer_to = self
            .transfers_body
            .query_selector("#transfer-to")
            .ok()
            .flatten()
            .and_then(|element| element.dyn_into::<HtmlSelectElement>().ok())
            .map(|select| select.value());
        let saved_transfer_amount = self
            .transfers_body
            .query_selector("#transfer-amount")
            .ok()
            .flatten()
            .and_then(|element| element.dyn_into::<HtmlInputElement>().ok())
            .map(|input| input.value());

        self.map_host.set_inner_html(&render_map(state));
        self.map_foot.set_inner_html(&render_map_foot(state));
        self.event_note
            .set_text_content(state.last_event.as_deref());
        self.inspector.set_inner_html(&render_inspector(state));
        self.economy_body.set_inner_html(&render_economy(state));
        self.transfers_body.set_inner_html(&render_transfers(state));
        self.ledger.set_inner_html(&render_ledger(state));

        if let Some(value) = saved_transfer_to
            && let Ok(Some(element)) = self.transfers_body.query_selector("#transfer-to")
            && let Ok(select) = element.dyn_into::<HtmlSelectElement>()
        {
            select.set_value(&value);
        }
        if let Some(value) = saved_transfer_amount
            && let Ok(Some(element)) = self.transfers_body.query_selector("#transfer-amount")
            && let Ok(input) = element.dyn_into::<HtmlInputElement>()
        {
            input.set_value(&value);
        }

        if let Some(id) = focused_region
            && let Ok(Some(region)) = self
                .map_host
                .query_selector(&format!(".region[data-id=\"{id}\"]"))
            && let Ok(svg) = region.dyn_into::<web_sys::SvgElement>()
        {
            let _ = svg.focus();
        } else if let Some(id) = focused_id {
            if let Some(element) = document
                .as_ref()
                .and_then(|document| document.get_element_by_id(&id))
                && let Ok(html) = element.dyn_into::<HtmlElement>()
            {
                let _ = html.focus();
            }
        } else if let Some((action, id, proposal_id)) = focused_action {
            let selector = match (id, proposal_id) {
                (Some(id), _) => format!("[data-action=\"{action}\"][data-id=\"{id}\"]"),
                (None, Some(proposal_id)) => {
                    format!("[data-action=\"{action}\"][data-proposal-id=\"{proposal_id}\"]")
                }
                (None, None) => format!("[data-action=\"{action}\"]"),
            };
            if let Some(control) = document
                .as_ref()
                .and_then(|document| document.query_selector(&selector).ok().flatten())
                && let Ok(html) = control.dyn_into::<HtmlElement>()
            {
                let _ = html.focus();
            }
        }
        self.region_chip.set_text_content(Some(
            &state
                .selected
                .map(|id| format!("#{id}"))
                .unwrap_or_else(|| "#—".to_string()),
        ));
        self.ledger_role
            .set_text_content(Some(&role_label(state.role)));
    }
}

fn render_resources(state: &ClientState) -> String {
    let player = state.player();
    let provinces = player
        .map(|_| state.owned_count().to_string())
        .unwrap_or_else(|| "—".to_string());
    let treasury = state
        .stockpile
        .map(|value| value.to_string())
        .unwrap_or_else(|| "—".to_string());
    let proposals = state.proposals.len().to_string();
    let version = if state.has_snapshot {
        state.version.to_string()
    } else {
        "—".to_string()
    };
    let mut rows = vec![("Províncias", provinces), ("Tesouro", treasury)];
    if player.is_some() {
        let economy = state.economy.as_ref();
        rows.push((
            "População",
            economy
                .map(|value| value.population.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Comida",
            economy
                .map(|value| value.food.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Madeira",
            economy
                .map(|value| value.wood.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Nível",
            economy
                .map(|value| value.level.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
    }
    rows.push(("Propostas", proposals));
    rows.push(("Versão", version));
    rows.into_iter()
        .map(|(label, value)| {
            format!("<span class=\"resource\"><span>{label}</span><b>{value}</b></span>")
        })
        .collect()
}

fn render_map(state: &ClientState) -> String {
    if state.regions.is_empty() {
        let text = if state.has_snapshot {
            "Nenhuma província recebida do servidor."
        } else {
            "Aguardando o snapshot do servidor…"
        };
        return format!("<div class=\"map-empty\">{text}</div>");
    }
    let mut regions = state.regions.clone();
    regions.sort_by_key(|region| region.id);
    let count = regions.len();
    let cols = (count as f64).sqrt().ceil().max(1.0) as usize;
    let rows = count.div_ceil(cols).max(1);
    let (width, height, margin) = (1000.0_f64, 640.0_f64, 22.0_f64);
    let cell_w = (width - margin * 2.0) / cols as f64;
    let cell_h = (height - margin * 2.0) / rows as f64;
    let mut seed: u32 = 2026;
    let mut random = || {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        f64::from(seed) / 4_294_967_296.0
    };
    let stride = cols + 1;
    let mut vx = vec![0.0; stride * (rows + 1)];
    let mut vy = vec![0.0; stride * (rows + 1)];
    for j in 0..=rows {
        for i in 0..=cols {
            let bx = margin + i as f64 * cell_w;
            let by = margin + j as f64 * cell_h;
            let edge_x = if i == 0 || i == cols { 8.0 } else { 24.0 };
            let edge_y = if j == 0 || j == rows { 8.0 } else { 20.0 };
            let jitter_x = if i == 0 || i == cols {
                0.0
            } else {
                (random() - 0.5) * edge_x * 2.0
            };
            let jitter_y = if j == 0 || j == rows {
                0.0
            } else {
                (random() - 0.5) * edge_y * 2.0
            };
            let index = j * stride + i;
            vx[index] = bx + jitter_x;
            vy[index] = by + jitter_y;
        }
    }
    let player = state.player();
    let legal = state.legal_targets();
    let mut cells = String::new();
    for (position, region) in regions.iter().enumerate() {
        let col = position % cols;
        let row = position / cols;
        let corners = [
            (col, row),
            (col + 1, row),
            (col + 1, row + 1),
            (col, row + 1),
        ];
        let points = corners
            .iter()
            .map(|(i, j)| {
                let index = j * stride + i;
                format!("{:.1},{:.1}", vx[index], vy[index])
            })
            .collect::<Vec<_>>()
            .join(" ");
        let cx = corners.iter().map(|(i, j)| vx[j * stride + i]).sum::<f64>() / 4.0;
        let cy = corners.iter().map(|(i, j)| vy[j * stride + i]).sum::<f64>() / 4.0;
        let is_legal = legal.contains(&region.id);
        let is_pending = state
            .pending_claim
            .as_ref()
            .is_some_and(|pending| pending.region == region.id);
        let mut classes = vec!["region"];
        if state.selected == Some(region.id) {
            classes.push("selected");
        }
        if is_legal {
            classes.push("legal");
        }
        if is_pending {
            classes.push("pending");
        }
        let color = owner_color(region.owner);
        let border = if region.owner.is_none() {
            "var(--lineStrong)"
        } else {
            color
        };
        let dash = if region.owner.is_none() {
            "var(--dash)"
        } else {
            "none"
        };
        let opacity = if region.owner.is_none() {
            "0.10"
        } else {
            "var(--owner-op)"
        };
        let name = html_escape(&region_name(region.id));
        let terrain = region_terrain(region.id);
        let terrain_name = terrain_label(terrain);
        let owner_text = owner_label(region.owner, player);
        let sub = if region.owner.is_none() {
            "Neutro".to_string()
        } else {
            owner_short(region.owner)
        };
        let aria = format!(
            "{name}, {terrain_name}, {owner_text}{}{}",
            if is_legal { ", vizinho legal" } else { "" },
            if is_pending {
                ", expansão pendente"
            } else {
                ""
            }
        );
        cells.push_str(&format!(
            "<g class=\"{}\" data-id=\"{}\" tabindex=\"0\" role=\"button\" aria-label=\"{}\" aria-pressed=\"{}\">\
             <polygon points=\"{points}\" fill=\"url(#pat-{terrain})\" stroke=\"var(--mapBg)\" stroke-width=\"3\"/>\
             <polygon class=\"cell\" points=\"{points}\" fill=\"{color}\" opacity=\"{opacity}\" stroke=\"none\"/>\
             <polygon class=\"hit\" points=\"{points}\" fill=\"none\" stroke=\"{border}\" stroke-width=\"{}\" stroke-dasharray=\"{dash}\" stroke-linejoin=\"round\"/>\
             <text x=\"{cx:.1}\" y=\"{:.1}\" text-anchor=\"middle\">{name}</text>\
             <text class=\"sub\" x=\"{cx:.1}\" y=\"{:.1}\" text-anchor=\"middle\">{sub}</text>\
             </g>",
            classes.join(" "),
            region.id,
            html_escape(&aria),
            state.selected == Some(region.id),
            if region.owner.is_none() { "1.2" } else { "2.4" },
            cy - 3.0,
            cy + 15.0
        ));
    }
    format!(
        "<svg class=\"map\" viewBox=\"0 0 1000 640\" role=\"img\" aria-label=\"Mapa de províncias de Aurélia\">\
         <defs>\
           <pattern id=\"pat-forest\" width=\"26\" height=\"26\" patternUnits=\"userSpaceOnUse\"><rect width=\"26\" height=\"26\" fill=\"var(--forest)\"/><path d=\"M6 17 10 8l4 9H6Zm8 2 4-8 4 8h-8Z\" fill=\"var(--text)\" opacity=\".16\"/></pattern>\
           <pattern id=\"pat-field\" width=\"22\" height=\"22\" patternUnits=\"userSpaceOnUse\"><rect width=\"22\" height=\"22\" fill=\"var(--field)\"/><path d=\"M0 5h22M0 15h22\" stroke=\"var(--text)\" stroke-width=\"1\" opacity=\".08\"/></pattern>\
           <pattern id=\"pat-hill\" width=\"34\" height=\"30\" patternUnits=\"userSpaceOnUse\"><rect width=\"34\" height=\"30\" fill=\"var(--hill)\"/><path d=\"M2 24 12 9l7 10 5-6 8 11\" fill=\"none\" stroke=\"var(--text)\" stroke-width=\"1.3\" opacity=\".18\"/></pattern>\
           <pattern id=\"pat-water\" width=\"36\" height=\"24\" patternUnits=\"userSpaceOnUse\"><rect width=\"36\" height=\"24\" fill=\"var(--water)\"/><path d=\"M0 9c6-5 10 5 16 0s10 5 20 0M0 18c6-5 10 5 16 0s10 5 20 0\" fill=\"none\" stroke=\"var(--text)\" stroke-width=\"1.2\" opacity=\".2\"/></pattern>\
         </defs>\
         <path d=\"M 60 330 C 240 300 300 420 470 390 S 720 470 960 340\" fill=\"none\" stroke=\"var(--water)\" stroke-width=\"22\" opacity=\".5\" stroke-linecap=\"round\"/>\
         <path d=\"M 60 330 C 240 300 300 420 470 390 S 720 470 960 340\" fill=\"none\" stroke=\"var(--text)\" stroke-width=\"1.2\" opacity=\".18\" stroke-dasharray=\"2 8\" stroke-linecap=\"round\"/>\
         {cells}</svg>"
    )
}

fn render_map_foot(state: &ClientState) -> String {
    let Some(region) = state.selected_region() else {
        return "Seleciona uma província para inspecionar.".to_string();
    };
    let legal = state.legal_targets();
    let legal_names = if legal.is_empty() {
        "nenhum".to_string()
    } else {
        legal
            .iter()
            .map(|id| region_name(*id))
            .collect::<Vec<_>>()
            .join(" · ")
    };
    format!(
        "Seleção <b>{}</b> · vizinhos legais <b>{}</b>",
        html_escape(&region_name(region.id)),
        html_escape(&legal_names)
    )
}

fn render_inspector(state: &ClientState) -> String {
    let Some(region) = state.selected_region() else {
        return "<div class=\"empty-state\">Seleciona uma província no mapa para ver o dono, o custo de expansão e os vizinhos legais.</div>".to_string();
    };
    let player = state.player();
    let terrain = region_terrain(region.id);
    let name = html_escape(&region_name(region.id));
    let owner = region.owner;
    let is_own = owner.is_some() && owner == player;
    let legal = state.is_legal(region.id);
    let pending = state
        .pending_claim
        .as_ref()
        .is_some_and(|pending| pending.region == region.id);
    let status = if is_own {
        "Seu território".to_string()
    } else if owner.is_none() && legal && state.owned_count() == 0 {
        "Neutro · ocupação inicial".to_string()
    } else if owner.is_none() && legal {
        "Neutro · vizinho legal".to_string()
    } else if owner.is_none() {
        "Neutro · fora da fronteira".to_string()
    } else {
        format!("Fronteira de {}", owner_short(owner))
    };
    let neighbors = region
        .neighbors
        .iter()
        .map(|id| html_escape(&region_name(*id)))
        .collect::<Vec<_>>()
        .join(", ");
    let dot_class = owner
        .map(|id| format!("owner-dot owner-{id}"))
        .unwrap_or_else(|| "owner-dot".to_string());
    let stockpile = state
        .stockpile
        .map(|value| value.to_string())
        .unwrap_or_else(|| "—".to_string());
    let level = if player.is_some() {
        state
            .economy
            .as_ref()
            .map(|economy| economy.level.to_string())
            .unwrap_or_else(|| "—".to_string())
    } else {
        "—".to_string()
    };
    let mut html = format!(
        "<div class=\"region-title\"><div><h3>{name}</h3><small>{} · província {}</small></div>\
         <span class=\"owner-badge\"><i class=\"{dot_class}\"></i>{}</span></div>\
         <div class=\"stats-grid\">\
           <div><small>Custo de expansão</small><b>{}</b></div>\
           <div><small>Vizinhos</small><b>{}</b></div>\
           <div><small>Tesouro</small><b>{stockpile}</b></div>\
           <div><small>Nível do reino</small><b>{level}</b></div>\
         </div>\
         <div class=\"status-line\"><span>Estado</span><b>{status}</b></div>\
         <div class=\"status-line\"><span>Vizinhos</span><b>{}</b></div>",
        terrain_label(terrain),
        region.id,
        html_escape(&owner_label(owner, player)),
        region.resource,
        region.neighbors.len(),
        if neighbors.is_empty() {
            "—".to_string()
        } else {
            neighbors
        }
    );
    if let Some(error) = &state.last_error {
        let request_note = error
            .request_id
            .as_ref()
            .map(|id| format!(" Pedido {}.", html_escape(id)))
            .unwrap_or_default();
        html.push_str(&format!(
            "<div class=\"command-error\" role=\"alert\">\
             <div class=\"error-top\"><span class=\"error-code\">{}</span><strong>Comando recusado</strong></div>\
             <p>{}</p><pre>{}</pre>\
             <div class=\"error-actions\"><span>O estado autoritativo não foi alterado.{}</span><button type=\"button\" data-action=\"dismiss\">Fechar</button></div>\
             </div>",
            html_escape(&error.code),
            html_escape(&error.explanation),
            html_escape(&error.message),
            request_note
        ));
    }
    match player {
        None => html.push_str(
            "<p class=\"hint\">Estás a observar como expectador. Apenas jogadores podem expandir território.</p>",
        ),
        Some(_) if pending => {
            html.push_str("<p class=\"hint\">Expansão pendente — aguardando confirmação do servidor.</p><button class=\"primary\" type=\"button\" disabled>Confirmando expansão…</button>");
        }
        Some(_) if legal => {
            let disabled = if state.connection == Connection::Live {
                ""
            } else {
                " disabled"
            };
            let hint = if state.owned_count() == 0 {
                "Ainda não controlas províncias: podes ocupar qualquer província neutra para fundar o teu reino. O comando só é aplicado se o servidor confirmar."
            } else {
                "Esta província é neutra e faz fronteira com o teu território. O comando só é aplicado se o servidor confirmar."
            };
            html.push_str(&format!(
                "<p class=\"hint\">{hint}</p>\
                 <button class=\"primary\" type=\"button\" data-action=\"expand\" data-id=\"{}\"{disabled}>Expandir para {name}</button>",
                region.id
            ));
        }
        Some(_) if is_own => {
            html.push_str("<p class=\"hint\">Província sob controlo do teu reino. Recursos e população entram nos ticks do servidor.</p>");
            let adjacent_legal: Vec<u32> = state
                .legal_targets()
                .into_iter()
                .filter(|target| region.neighbors.contains(target))
                .collect();
            if !adjacent_legal.is_empty() {
                html.push_str("<div class=\"legal-list\">");
                for target in adjacent_legal {
                    html.push_str(&format!(
                        "<button class=\"legal-chip\" type=\"button\" data-action=\"select\" data-id=\"{target}\">→ {}</button>",
                        html_escape(&region_name(target))
                    ));
                }
                html.push_str("</div>");
            }
        }
        Some(_) if owner.is_none() => {
            html.push_str("<p class=\"hint\">Província neutra sem fronteira direta com o teu território.</p>");
        }
        Some(_) => {
            html.push_str(&format!(
                "<p class=\"hint\">Território de {}. Expansão exige diplomacia ou conquista.</p>",
                html_escape(&owner_short(owner))
            ));
        }
    }
    html
}

fn render_economy(state: &ClientState) -> String {
    if state.player().is_none() {
        return "<p class=\"hint\">Expectadores não recebem economia privada nem stocks do reino.</p>"
            .to_string();
    }
    let economy = state.economy.as_ref();
    let population = economy
        .map(|value| value.population.to_string())
        .unwrap_or_else(|| "—".to_string());
    let food = economy
        .map(|value| value.food.to_string())
        .unwrap_or_else(|| "—".to_string());
    let wood_value = economy.map(|value| value.wood);
    let wood = wood_value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "—".to_string());
    let level = economy
        .map(|value| value.level.to_string())
        .unwrap_or_else(|| "—".to_string());
    let pending = state.pending_upgrade.is_some();
    let can_afford = wood_value.is_some_and(|value| value >= 10);
    let disabled = state.connection != Connection::Live || pending || !can_afford;
    let label = if pending {
        "Melhoria pendente…"
    } else {
        "Melhorar reino · 10 madeira"
    };
    let hint = if pending {
        "Aguardando confirmação do servidor; o estado privado só muda quando o servidor responder."
    } else if economy.is_none() {
        "Aguardando dados de economia do servidor."
    } else if !can_afford {
        "Precisas de 10 madeira para melhorar o reino."
    } else {
        "Custo: 10 madeira. O novo nível e os stocks vêm do estado privado autoritativo do servidor."
    };
    format!(
        "<div class=\"stats-grid economy-grid\">\
           <div><small>População</small><b data-economy=\"population\">{population}</b></div>\
           <div><small>Comida</small><b data-economy=\"food\">{food}</b></div>\
           <div><small>Madeira</small><b data-economy=\"wood\">{wood}</b></div>\
           <div><small>Nível</small><b data-economy=\"level\">{level}</b></div>\
         </div>\
         <button class=\"primary\" type=\"button\" data-action=\"upgrade\"{}>{label}</button>\
         <p class=\"hint\">{hint}</p>",
        if disabled { " disabled" } else { "" }
    )
}

fn render_transfers(state: &ClientState) -> String {
    let player = state.player();
    let pending = state.pending_transfer.is_some();
    let live = state.connection == Connection::Live;
    let mut html = String::new();
    if let Some(player_id) = player {
        let mut targets = BTreeSet::new();
        targets.insert(1);
        targets.insert(2);
        for region in &state.regions {
            if let Some(owner) = region.owner {
                targets.insert(owner);
            }
        }
        for proposal in state.proposal_items() {
            targets.insert(proposal.from);
            targets.insert(proposal.to);
        }
        targets.remove(&player_id);
        let options = targets
            .into_iter()
            .map(|id| {
                format!(
                    "<option value=\"{id}\">{}</option>",
                    html_escape(&player_label(id))
                )
            })
            .collect::<String>();
        let propose_pending = matches!(
            state.pending_transfer,
            Some(PendingTransfer::Propose { .. })
        );
        let propose_label = if propose_pending {
            "A enviar proposta…"
        } else {
            "Propor transferência"
        };
        let disabled = if pending || !live { " disabled" } else { "" };
        html.push_str(&format!(
            "<form class=\"transfer-form\" aria-label=\"Propor transferência\">\
               <div class=\"transfer-fields\">\
                 <div class=\"field\"><label for=\"transfer-to\">Para</label><select id=\"transfer-to\" name=\"to\">{options}</select></div>\
                 <div class=\"field\"><label for=\"transfer-amount\">Quantidade</label><input id=\"transfer-amount\" name=\"amount\" type=\"number\" min=\"1\" step=\"1\" inputmode=\"numeric\" value=\"100\"></div>\
               </div>\
               <button class=\"primary\" type=\"submit\" data-action=\"propose\"{disabled}>{propose_label}</button>\
             </form>"
        ));
    } else {
        html.push_str("<p class=\"hint\">Propostas são públicas. Expectadores não podem propor, aceitar, recusar nem retirar.</p>");
    }
    let proposals = state.proposal_items();
    if proposals.is_empty() {
        html.push_str("<p class=\"hint\">Sem propostas pendentes.</p>");
    } else {
        html.push_str("<div class=\"proposal-list\">");
        for proposal in proposals {
            let recipient = Some(proposal.to) == player;
            let proposer = Some(proposal.from) == player;
            let pending_row = state
                .pending_transfer
                .as_ref()
                .and_then(PendingTransfer::proposal_id)
                == Some(proposal.id);
            html.push_str(&format!(
                "<div class=\"proposal-row\" data-proposal-id=\"{}\"{}\">\
                   <div class=\"proposal-info\"><b>Jogador {} → Jogador {}</b><span>{} · valor</span></div>",
                proposal.id,
                if pending_row { " aria-busy=\"true\"" } else { "" },
                proposal.from,
                proposal.to,
                proposal.amount
            ));
            if recipient || proposer {
                let disabled = if pending || !live { " disabled" } else { "" };
                html.push_str("<div class=\"proposal-actions\">");
                if recipient {
                    html.push_str(&format!(
                        "<button class=\"chip-button\" type=\"button\" data-action=\"accept\" data-proposal-id=\"{}\"{disabled}>Aceitar</button>\
                         <button class=\"chip-button\" type=\"button\" data-action=\"reject\" data-proposal-id=\"{}\"{disabled}>Recusar</button>",
                        proposal.id, proposal.id
                    ));
                }
                if proposer {
                    html.push_str(&format!(
                        "<button class=\"chip-button\" type=\"button\" data-action=\"withdraw\" data-proposal-id=\"{}\"{disabled}>Retirar</button>",
                        proposal.id
                    ));
                }
                html.push_str("</div>");
            }
            html.push_str("</div>");
        }
        html.push_str("</div>");
    }
    html
}

fn render_ledger(state: &ClientState) -> String {
    let player = state.player();
    let provinces = player
        .map(|_| format!("{} / {}", state.owned_count(), state.regions.len()))
        .unwrap_or_else(|| format!("— / {}", state.regions.len()));
    let treasury = state
        .stockpile
        .map(|value| value.to_string())
        .unwrap_or_else(|| "—".to_string());
    let legal = if player.is_some() {
        state.legal_targets().len().to_string()
    } else {
        "—".to_string()
    };
    let connection = match state.connection {
        Connection::Live => "Ao vivo",
        Connection::Connecting => "Conectando…",
        Connection::Reconnecting => "Reconectando…",
    };
    let mut rows = vec![
        ("Províncias do jogador".to_string(), provinces),
        ("Tesouro".to_string(), treasury),
    ];
    if player.is_some() {
        let economy = state.economy.as_ref();
        rows.push((
            "População".to_string(),
            economy
                .map(|value| value.population.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Comida".to_string(),
            economy
                .map(|value| value.food.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Madeira".to_string(),
            economy
                .map(|value| value.wood.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
        rows.push((
            "Nível do reino".to_string(),
            economy
                .map(|value| value.level.to_string())
                .unwrap_or_else(|| "—".to_string()),
        ));
    }
    rows.push((
        "Propostas pendentes".to_string(),
        state.proposals.len().to_string(),
    ));
    rows.push(("Vizinhos legais".to_string(), legal));
    rows.push(("Versão do mundo".to_string(), state.version.to_string()));
    rows.push(("Ligação".to_string(), connection.to_string()));
    rows.into_iter()
        .map(|(label, value)| {
            format!("<div class=\"ledger-row\"><span>{label}</span><b>{value}</b></div>")
        })
        .collect()
}

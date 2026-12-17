//! DOM/SVG projection and WebSocket bridge for the Bevy client.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use js_sys::Date;
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;
use web_sys::{
    CloseEvent, Document, Element, Event, KeyboardEvent, MessageEvent, UrlSearchParams, WebSocket,
    Window,
};

use crate::content::{
    owner_color, owner_label, owner_short, region_name, region_population, region_terrain,
    role_label, terrain_label,
};
use crate::protocol::{ClientMessage, ServerMessage};
use crate::state::{ClientRole, ClientState, Connection};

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

pub fn read_config(window: &Window) -> Result<(ClientRole, String), JsValue> {
    let location = window.location();
    let search = location.search()?;
    let params = UrlSearchParams::new_with_str(&search)?;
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
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| format!("{hostname}:8080"));
    let scheme = if location.protocol()? == "https:" {
        "wss"
    } else {
        "ws"
    };
    let ws_url = match role {
        ClientRole::Player(id) => format!("{scheme}://{server}/ws?role=player&id={id}"),
        ClientRole::Spectator => format!("{scheme}://{server}/ws?role=spectator"),
    };
    Ok((role, ws_url))
}

pub struct BrowserBridge {
    window: Window,
    map_host: Element,
    inspector: Element,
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
    onmessage: Option<Closure<dyn FnMut(MessageEvent)>>,
    onerror: Option<Closure<dyn FnMut(Event)>>,
    onclose: Option<Closure<dyn FnMut(CloseEvent)>>,
    _map_click: Closure<dyn FnMut(Event)>,
    _map_key: Closure<dyn FnMut(KeyboardEvent)>,
    _inspector_click: Closure<dyn FnMut(Event)>,
    _banner_click: Closure<dyn FnMut(Event)>,
    events: Rc<RefCell<VecDeque<SocketEvent>>>,
    actions: Rc<RefCell<VecDeque<UiAction>>>,
    ws_url: String,
}

impl BrowserBridge {
    pub fn new(window: Window, document: Document, ws_url: String) -> Result<Self, JsValue> {
        let map_host = element(&document, "map-host")?;
        let inspector = element(&document, "inspector")?;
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
            onmessage: None,
            onerror: None,
            onclose: None,
            _map_click: map_click,
            _map_key: map_key,
            _inspector_click: inspector_click,
            _banner_click: banner_click,
            events,
            actions,
            ws_url,
        })
    }

    pub fn open_socket(&mut self) -> Result<(), String> {
        self.close_socket();
        let ws = WebSocket::new(&self.ws_url).map_err(|_| "WebSocket inválido".to_string())?;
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
        // selecting a region or while an inspector button is focused.
        let active = self
            .window
            .document()
            .and_then(|document| document.active_element());
        let focused_region = active
            .as_ref()
            .and_then(|element| element.closest(".region").ok().flatten())
            .and_then(|region| region.get_attribute("data-id"));
        let focused_action = active
            .as_ref()
            .and_then(|element| element.closest("[data-action]").ok().flatten())
            .and_then(|control| {
                Some((
                    control.get_attribute("data-action")?,
                    control.get_attribute("data-id"),
                ))
            });
        self.map_host.set_inner_html(&render_map(state));
        if let Some(id) = focused_region
            && let Ok(Some(region)) = self
                .map_host
                .query_selector(&format!(".region[data-id=\"{id}\"]"))
            && let Ok(svg) = region.dyn_into::<web_sys::SvgElement>()
        {
            let _ = svg.focus();
        }
        self.map_foot.set_inner_html(&render_map_foot(state));
        self.event_note
            .set_text_content(state.last_event.as_deref());
        self.inspector.set_inner_html(&render_inspector(state));
        if let Some((action, id)) = focused_action {
            let selector = match id {
                Some(id) => format!("[data-action=\"{action}\"][data-id=\"{id}\"]"),
                None => format!("[data-action=\"{action}\"]"),
            };
            if let Ok(Some(control)) = self.inspector.query_selector(&selector)
                && let Ok(html) = control.dyn_into::<web_sys::HtmlElement>()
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
        self.ledger.set_inner_html(&render_ledger(state));
    }
}

fn render_resources(state: &ClientState) -> String {
    let provinces = state
        .player()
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
    [
        ("Províncias", provinces),
        ("Tesouro", treasury),
        ("Propostas", proposals),
        ("Versão", version),
    ]
    .into_iter()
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
        let population = region_population(region.id);
        let sub = match region.owner {
            Some(_) => format!("{population} hab. · {}", owner_short(region.owner)),
            None => format!("{population} hab."),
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
    let mut html = format!(
        "<div class=\"region-title\"><div><h3>{name}</h3><small>{} · província {} · {} habitantes</small></div>\
         <span class=\"owner-badge\"><i class=\"{dot_class}\"></i>{}</span></div>\
         <div class=\"stats-grid\">\
           <div><small>População</small><b>{}</b></div>\
           <div><small>Custo de expansão</small><b>{}</b></div>\
           <div><small>Vizinhos</small><b>{}</b></div>\
           <div><small>Tesouro</small><b>{stockpile}</b></div>\
         </div>\
         <div class=\"status-line\"><span>Estado</span><b>{status}</b></div>\
         <div class=\"status-line\"><span>Vizinhos</span><b>{}</b></div>",
        terrain_label(terrain),
        region.id,
        region_population(region.id),
        html_escape(&owner_label(owner, player)),
        region_population(region.id),
        region.resource,
        region.neighbors.len(),
        if neighbors.is_empty() {
            "—".to_string()
        } else {
            neighbors
        }
    );
    if let Some(error) = &state.last_error {
        html.push_str(&format!(
            "<div class=\"command-error\" role=\"alert\">\
             <div class=\"error-top\"><span class=\"error-code\">{}</span><strong>Comando recusado</strong></div>\
             <p>{}</p><pre>{}</pre>\
             <div class=\"error-actions\"><span>O estado autoritativo não foi alterado.{}</span><button type=\"button\" data-action=\"dismiss\">Fechar</button></div>\
             </div>",
            html_escape(&error.code),
            html_escape(&error.explanation),
            html_escape(&error.message),
            error
                .request_id
                .as_ref()
                .map(|id| format!(" Pedido {id}."))
                .unwrap_or_default()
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
            html.push_str("<p class=\"hint\">Província sob controlo do teu reino. Produção e população entram no próximo tick.</p>");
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
    let rows = [
        ("Províncias do jogador", provinces),
        ("Tesouro", treasury),
        ("Propostas pendentes", state.proposals.len().to_string()),
        ("Vizinhos legais", legal),
        ("Versão do mundo", state.version.to_string()),
        ("Ligação", connection.to_string()),
    ];
    rows.into_iter()
        .map(|(label, value)| {
            format!("<div class=\"ledger-row\"><span>{label}</span><b>{value}</b></div>")
        })
        .collect()
}

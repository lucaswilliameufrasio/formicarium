const HOST_PREFIX = 'atlas.host.';
const TOKEN_PREFIX = 'atlas.token.';

const params = new URLSearchParams(location.search);
const rawServer = (params.get('server') || '').trim();
const server = (rawServer || `${location.hostname || '127.0.0.1'}:8080`)
  .replace(/^https?:\/\//, '')
  .replace(/\/+$/, '');
const httpScheme = location.protocol === 'https:' ? 'https' : 'http';
const apiBase = `${httpScheme}://${server}`;

let rooms = [];
let activeRoom = (params.get('room') || '').trim() || 'default';
let inviteValue = '';

function byId(id) {
  return document.getElementById(id);
}

function getStored(prefix, room) {
  try {
    return sessionStorage.getItem(prefix + room) || '';
  } catch {
    return '';
  }
}

function setStored(prefix, room, value) {
  try {
    if (value) {
      sessionStorage.setItem(prefix + room, value);
    } else {
      sessionStorage.removeItem(prefix + room);
    }
  } catch {
    // Session storage can be unavailable in hardened browser contexts.
  }
}

function atlasUrl(room, { demo = false, player = null, spectator = false, role = null } = {}) {
  const search = new URLSearchParams();
  if (demo) search.set('demo', '1');
  search.set('room', room || 'default');
  if (role) {
    search.set('role', role);
  } else if (spectator) {
    search.set('role', 'spectator');
  } else if (player !== null && player !== undefined) {
    search.set('role', 'player');
    search.set('id', String(player));
  }
  search.set('server', server);
  return `./?${search.toString()}`;
}

function showBanner(message, kind = 'info') {
  const host = byId('lobby-banner');
  if (!host) return;
  host.replaceChildren();
  if (!message) return;
  const banner = document.createElement('div');
  banner.className = `banner ${kind}`;
  banner.setAttribute('role', kind === 'reconnecting' ? 'alert' : 'status');
  banner.textContent = message;
  host.append(banner);
}

async function api(path, { method = 'GET', body } = {}) {
  const init = { method, headers: {} };
  if (body !== undefined) {
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(apiBase + path, init);
  } catch {
    throw new Error(`Falha de rede ao contactar ${server}.`);
  }
  const text = await response.text();
  let data = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }
  if (!response.ok) {
    let message;
    if (data && typeof data === 'object') {
      message = data.error || data.message || JSON.stringify(data);
    } else if (typeof data === 'string' && data.trim()) {
      message = data;
    } else {
      message = `HTTP ${response.status}`;
    }
    throw new Error(typeof message === 'string' ? message : JSON.stringify(message));
  }
  return data;
}

function renderDemoLinks() {
  const roomInput = byId('demo-room');
  const room = (roomInput?.value || '').trim() || 'default';
  const player1 = byId('demo-player1');
  const player2 = byId('demo-player2');
  const spectator = byId('demo-spectator');
  if (player1) player1.href = atlasUrl(room, { demo: true, player: 1 });
  if (player2) player2.href = atlasUrl(room, { demo: true, player: 2 });
  if (spectator) spectator.href = atlasUrl(room, { demo: true, spectator: true });
}

function renderRooms() {
  const list = byId('room-list');
  if (!list) return;
  list.replaceChildren();
  if (!rooms.length) {
    const empty = document.createElement('li');
    empty.className = 'room-empty';
    empty.textContent = 'Nenhuma sala listada pelo servidor.';
    list.append(empty);
    return;
  }
  for (const room of rooms) {
    const item = document.createElement('li');
    item.className = 'room-item' + (room === activeRoom ? ' active' : '');

    const main = document.createElement('div');
    main.className = 'room-main';
    const select = document.createElement('button');
    select.type = 'button';
    select.className = 'room-name';
    select.dataset.room = room;
    select.textContent = room;
    select.setAttribute('aria-pressed', room === activeRoom ? 'true' : 'false');
    main.append(select);

    if (getStored(HOST_PREFIX, room)) {
      const badge = document.createElement('span');
      badge.className = 'room-badge host';
      badge.textContent = 'host';
      main.append(badge);
    }
    if (getStored(TOKEN_PREFIX, room)) {
      const badge = document.createElement('span');
      badge.className = 'room-badge token';
      badge.textContent = 'sessão';
      main.append(badge);
    }
    item.append(main);

    const demo = document.createElement('div');
    demo.className = 'room-demo-links';
    const links = [
      ['Jogador 1 demo', { demo: true, player: 1 }],
      ['Jogador 2 demo', { demo: true, player: 2 }],
      ['Expectador demo', { demo: true, spectator: true }],
    ];
    for (const [label, options] of links) {
      const anchor = document.createElement('a');
      anchor.className = 'chip-button';
      anchor.href = atlasUrl(room, options);
      anchor.textContent = label;
      anchor.setAttribute('aria-label', `${label} na sala ${room}`);
      demo.append(anchor);
    }
    item.append(demo);
    list.append(item);
  }
}

function updateActiveRoomUI() {
  const active = byId('active-room');
  if (active) active.textContent = activeRoom || '—';

  const host = activeRoom ? getStored(HOST_PREFIX, activeRoom) : '';
  const token = activeRoom ? getStored(TOKEN_PREFIX, activeRoom) : '';
  const hostState = byId('host-state');
  if (hostState) {
    hostState.textContent = host
      ? 'Segredo de anfitrião guardado nesta sessão para esta sala.'
      : 'Sem segredo de anfitrião nesta sessão. Cria a sala neste separador ou usa o separador onde a criaste.';
  }
  const inviteSubmit = byId('invite-submit');
  if (inviteSubmit) inviteSubmit.disabled = !host;

  const openAtlas = byId('open-atlas');
  if (openAtlas) {
    openAtlas.hidden = !token;
    if (token && activeRoom) {
      openAtlas.href = atlasUrl(activeRoom);
      openAtlas.textContent = `Abrir Atlas · ${activeRoom} (sessão)`;
    }
  }

  const revoke = byId('revoke-all');
  if (revoke) revoke.hidden = !host;

  const back = byId('lobby-atlas-link');
  if (back) {
    back.href = atlasUrl(activeRoom || 'default', { demo: true, player: 1 });
  }

  const demoRoom = byId('demo-room');
  if (demoRoom && document.activeElement !== demoRoom) {
    demoRoom.value = activeRoom || 'default';
  }
  renderDemoLinks();
}

function setActiveRoom(room) {
  const next = (room || '').trim() || 'default';
  if (next !== activeRoom) {
    activeRoom = next;
    inviteValue = '';
    const output = byId('invite-output');
    if (output) output.hidden = true;
    const value = byId('invite-value');
    if (value) value.textContent = '';
  }
  updateActiveRoomUI();
  renderRooms();
}

async function refreshRooms() {
  const data = await api('/rooms');
  if (!Array.isArray(data) || !data.every((room) => typeof room === 'string')) {
    throw new Error('Resposta inválida de /rooms.');
  }
  rooms = data;
  renderRooms();
}

function bindLobby() {
  const serverLabel = byId('lobby-server-label');
  if (serverLabel) serverLabel.textContent = server;

  const refresh = byId('rooms-refresh');
  refresh?.addEventListener('click', async () => {
    try {
      await refreshRooms();
      showBanner('Lista de salas atualizada.', 'info');
    } catch (error) {
      showBanner(eventMessage(error), 'reconnecting');
    }
  });

  byId('room-list')?.addEventListener('click', (event) => {
    const target = event.target instanceof Element ? event.target.closest('[data-room]') : null;
    if (!target) return;
    setActiveRoom(target.getAttribute('data-room') || 'default');
  });

  byId('create-room-form')?.addEventListener('submit', async (event) => {
    event.preventDefault();
    const input = byId('create-room-name');
    const room = (input?.value || '').trim();
    if (!room) {
      showBanner('Indica um nome para a sala.', 'reconnecting');
      return;
    }
    try {
      const result = await api('/rooms', { method: 'POST', body: { room } });
      if (!result || typeof result.host !== 'string' || !result.host) {
        throw new Error('O servidor não devolveu o segredo de anfitrião.');
      }
      setStored(HOST_PREFIX, room, result.host);
      if (input) input.value = '';
      setActiveRoom(room);
      await refreshRooms();
      showBanner(`Sala ${room} criada; segredo de anfitrião guardado nesta sessão.`, 'info');
    } catch (error) {
      showBanner(eventMessage(error), 'reconnecting');
    }
  });

  byId('invite-form')?.addEventListener('submit', async (event) => {
    event.preventDefault();
    const room = activeRoom;
    const host = getStored(HOST_PREFIX, room);
    if (!host) {
      showBanner('Sem segredo de anfitrião nesta sessão para esta sala.', 'reconnecting');
      return;
    }
    const rawPlayer = byId('invite-player')?.value || '1';
    const player = rawPlayer === 'spectator' ? null : Number(rawPlayer);
    try {
      const result = await api('/invite', {
        method: 'POST',
        body: { room, host, player },
      });
      if (!result || typeof result.invite !== 'string' || !result.invite) {
        throw new Error('O servidor não devolveu o convite.');
      }
      inviteValue = result.invite;
      const output = byId('invite-output');
      const value = byId('invite-value');
      if (value) value.textContent = inviteValue;
      if (output) output.hidden = false;
      showBanner(
        `Convite gerado para ${player === null ? 'expectador' : `jogador ${player}`} na sala ${room}.`,
        'info',
      );
    } catch (error) {
      showBanner(eventMessage(error), 'reconnecting');
    }
  });

  byId('copy-invite')?.addEventListener('click', async () => {
    if (!inviteValue) return;
    try {
      await navigator.clipboard.writeText(inviteValue);
      showBanner('Convite copiado.', 'info');
    } catch {
      showBanner('Não foi possível copiar automaticamente; seleciona o convite.', 'reconnecting');
    }
  });

  byId('join-form')?.addEventListener('submit', async (event) => {
    event.preventDefault();
    const input = byId('join-invite');
    const invite = (input?.value || '').trim();
    if (!invite) {
      showBanner('Cola um convite para entrar.', 'reconnecting');
      return;
    }
    try {
      const result = await api('/join', { method: 'POST', body: { invite } });
      if (
        !result ||
        typeof result.room !== 'string' ||
        !result.room ||
        typeof result.token !== 'string' ||
        !result.token
      ) {
        throw new Error('O servidor não devolveu sala e token válidos.');
      }
      setStored(TOKEN_PREFIX, result.room, result.token);
      if (input) input.value = '';
      try {
        await refreshRooms();
      } catch {
        // A sessão já foi obtida; a lista pode ser atualizada depois.
      }
      setActiveRoom(result.room);
      showBanner(`Sessão obtida para a sala ${result.room}; token guardado nesta sessão.`, 'info');
    } catch (error) {
      showBanner(eventMessage(error), 'reconnecting');
    }
  });

  byId('revoke-all')?.addEventListener('click', async () => {
    const room = activeRoom;
    const host = getStored(HOST_PREFIX, room);
    if (!host) {
      showBanner('Sem segredo de anfitrião nesta sessão para revogar.', 'reconnecting');
      return;
    }
    try {
      await api('/revoke', { method: 'POST', body: { room, host } });
      setStored(TOKEN_PREFIX, room, '');
      inviteValue = '';
      const output = byId('invite-output');
      if (output) output.hidden = true;
      const value = byId('invite-value');
      if (value) value.textContent = '';
      updateActiveRoomUI();
      renderRooms();
      showBanner(`Todos os acessos da sala ${room} foram revogados.`, 'info');
    } catch (error) {
      showBanner(eventMessage(error), 'reconnecting');
    }
  });

  const demoRoom = byId('demo-room');
  demoRoom?.addEventListener('input', renderDemoLinks);
}

function eventMessage(error) {
  return error instanceof Error ? error.message : String(error);
}

export default function initLobby() {
  bindLobby();
  setActiveRoom(activeRoom);
  refreshRooms().catch((error) => {
    showBanner(`Não foi possível listar salas: ${eventMessage(error)}`, 'reconnecting');
  });
}

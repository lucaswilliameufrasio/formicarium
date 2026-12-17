//! Deterministic presentation metadata and Option A copy.

pub const REGION_NAMES: [&str; 16] = [
    "Vale do Cobre",
    "Bosque Alto",
    "Colina do Sol",
    "Ponta Leste",
    "Campo Verde",
    "Coração do Norte",
    "Passo do Leste",
    "Maré Alta",
    "Várzea Oeste",
    "Encosta Sul",
    "Vale do Rio",
    "Baía Clara",
    "Mata Baixa",
    "Pedra Alta",
    "Campo Sul",
    "Porto Antigo",
];

pub const REGION_TERRAINS: [&str; 16] = [
    "field", "forest", "hill", "field", "field", "hill", "forest", "field", "field", "hill",
    "field", "hill", "forest", "hill", "field", "forest",
];

pub const REGION_POPS: [u32; 16] = [14, 9, 11, 8, 12, 18, 4, 7, 5, 10, 16, 6, 3, 6, 13, 7];

pub fn region_name(id: u32) -> String {
    REGION_NAMES
        .get(id as usize)
        .map(|name| (*name).to_string())
        .unwrap_or_else(|| format!("Província {}", id + 1))
}

pub fn region_terrain(id: u32) -> &'static str {
    REGION_TERRAINS.get(id as usize).copied().unwrap_or("field")
}

pub fn terrain_label(terrain: &str) -> &'static str {
    match terrain {
        "forest" => "Floresta",
        "hill" => "Colinas",
        "water" => "Água",
        _ => "Campos",
    }
}

pub fn region_population(id: u32) -> u32 {
    REGION_POPS
        .get(id as usize)
        .copied()
        .unwrap_or(4 + (id % 9))
}

pub fn owner_color(owner: Option<u32>) -> &'static str {
    match owner {
        Some(1) => "var(--north)",
        Some(2) => "var(--south)",
        Some(3) => "var(--east)",
        Some(4) => "var(--fourth)",
        _ => "var(--neutral)",
    }
}

pub fn owner_short(owner: Option<u32>) -> String {
    match owner {
        None => "Neutro".to_string(),
        Some(1) => "Norte".to_string(),
        Some(2) => "Sul".to_string(),
        Some(3) => "Leste".to_string(),
        Some(4) => "Oeste".to_string(),
        Some(id) => format!("Reino {id}"),
    }
}

pub fn owner_label(owner: Option<u32>, player: Option<u32>) -> String {
    let base = owner_short(owner);
    if owner.is_some() && owner == player {
        format!("{base} · você")
    } else {
        base
    }
}

pub fn role_label(role: crate::state::ClientRole) -> String {
    use crate::state::ClientRole;
    match role {
        ClientRole::Player(1) => "Norte · jogador 1".to_string(),
        ClientRole::Player(2) => "Sul · jogador 2".to_string(),
        ClientRole::Player(id) => format!("Jogador {id}"),
        ClientRole::Spectator => "Expectador".to_string(),
    }
}

pub fn explain_error(code: &str, _message: &str) -> String {
    match code {
        "conflict" => {
            "Essa província já foi ocupada por outro reino antes do teu comando.".to_string()
        }
        "not_adjacent" => {
            "A província escolhida não é vizinha de nenhum território teu.".to_string()
        }
        "insufficient_resources" => "O teu tesouro não cobre o custo dessa província.".to_string(),
        "forbidden" => {
            "O papel atual não pode enviar comandos. Apenas jogadores podem expandir.".to_string()
        }
        "invalid_region" => "A província indicada não existe mais no mapa.".to_string(),
        "offline" => {
            "Sem ligação ao servidor; o comando não foi enviado. Aguarda a reconexão.".to_string()
        }
        "pending" => {
            "Já existe uma expansão pendente; aguarda a confirmação do servidor.".to_string()
        }
        "unsupported_action" | "invalid_command" => {
            "O servidor recusou o formato do comando enviado.".to_string()
        }
        _ => "O servidor recusou o comando; o estado atual foi preservado.".to_string(),
    }
}

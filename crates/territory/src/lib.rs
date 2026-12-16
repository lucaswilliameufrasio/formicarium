//! Deterministic territory graph with contiguous regions, resources, ownership,
//! and a plain-text world format with a stable checksum.

use std::collections::VecDeque;
use std::fmt;

const FORMAT_HEADER: &str = "territory-v1";
const MAX_CELLS: u64 = 65_536;
const MAX_REGIONS: usize = 16_384;

/// Errors returned when constructing or validating a world.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorldError {
    InvalidDimensions,
    TooManyCells,
    InvalidRegionCount,
    InvalidSerializedWorld(String),
}

impl fmt::Display for WorldError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidDimensions => write!(f, "width and height must be positive"),
            Self::TooManyCells => write!(f, "world exceeds maximum cell count"),
            Self::InvalidRegionCount => {
                write!(f, "region count must be between 1 and the number of cells")
            }
            Self::InvalidSerializedWorld(reason) => {
                write!(f, "invalid serialized world: {reason}")
            }
        }
    }
}

impl std::error::Error for WorldError {}

/// Errors returned by ownership claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimError {
    InvalidRegion,
    Conflict { owner: u32 },
    NotAdjacent,
}

impl fmt::Display for ClaimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRegion => write!(f, "region does not exist"),
            Self::Conflict { owner } => write!(f, "region is already owned by {owner}"),
            Self::NotAdjacent => write!(
                f,
                "expansion must target a region adjacent to the player's territory"
            ),
        }
    }
}

impl std::error::Error for ClaimError {}

/// A grid partitioned into contiguous regions, with per-region resources and owners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct World {
    width: u32,
    height: u32,
    seed: u64,
    cells: Vec<u32>,
    resources: Vec<u64>,
    owners: Vec<Option<u32>>,
    adjacency: Vec<Vec<u32>>,
}

impl World {
    /// Generate a deterministic world. Regions are grown from seeded cells using
    /// four-neighbour breadth-first expansion, so every region is contiguous.
    pub fn new(
        width: u32,
        height: u32,
        seed: u64,
        region_count: usize,
    ) -> Result<Self, WorldError> {
        if width == 0 || height == 0 {
            return Err(WorldError::InvalidDimensions);
        }
        let cell_count = u64::from(width) * u64::from(height);
        if cell_count > MAX_CELLS {
            return Err(WorldError::TooManyCells);
        }
        let cell_count = cell_count as usize;
        if region_count == 0 || region_count > cell_count || region_count > MAX_REGIONS {
            return Err(WorldError::InvalidRegionCount);
        }

        let mut rng = seed ^ 0xA5A5_5A5A_C3C3_3C3C;
        let mut assigned = vec![None; cell_count];
        let mut queue = VecDeque::with_capacity(cell_count);
        let mut seeds_used = vec![false; cell_count];

        for region in 0..region_count {
            let start = (next_u64(&mut rng) % cell_count as u64) as usize;
            let mut pick = start;
            for _ in 0..cell_count {
                if !seeds_used[pick] {
                    break;
                }
                pick = (pick + 1) % cell_count;
            }
            seeds_used[pick] = true;
            assigned[pick] = Some(region as u32);
            queue.push_back(pick);
        }

        let width_usize = width as usize;
        let mut cursor = 0;
        while cursor < queue.len() {
            let current = queue[cursor];
            cursor += 1;
            let region = assigned[current].expect("queued cells are assigned");
            for neighbour in four_neighbours(current, width_usize, height as usize, cell_count) {
                if assigned[neighbour].is_none() {
                    assigned[neighbour] = Some(region);
                    queue.push_back(neighbour);
                }
            }
        }

        let cells: Vec<u32> = assigned
            .into_iter()
            .map(|cell| cell.expect("all cells are reachable"))
            .collect();
        let resources = (0..region_count)
            .map(|region| resource_for(seed, region as u32))
            .collect();
        let owners = vec![None; region_count];
        let adjacency = build_adjacency(&cells, width, height, region_count);

        Ok(Self {
            width,
            height,
            seed,
            cells,
            resources,
            owners,
            adjacency,
        })
    }

    pub fn width(&self) -> u32 {
        self.width
    }

    pub fn height(&self) -> u32 {
        self.height
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    pub fn region_count(&self) -> usize {
        self.resources.len()
    }

    pub fn cells(&self) -> &[u32] {
        &self.cells
    }

    pub fn resources(&self) -> &[u64] {
        &self.resources
    }

    pub fn owners(&self) -> &[Option<u32>] {
        &self.owners
    }

    pub fn region_at(&self, x: u32, y: u32) -> Option<u32> {
        if x >= self.width || y >= self.height {
            return None;
        }
        Some(self.cells[(y as usize) * (self.width as usize) + (x as usize)])
    }

    /// Regions that share an edge (four-neighbourhood) with `region`, sorted.
    pub fn region_neighbours(&self, region: u32) -> Option<&[u32]> {
        self.adjacency.get(region as usize).map(Vec::as_slice)
    }

    /// Claim an unowned region for `player`.
    ///
    /// A player's first claim may be any region. Later claims must be adjacent to
    /// a region the player already owns. Existing ownership is never overwritten.
    pub fn claim(&mut self, player: u32, region: u32) -> Result<(), ClaimError> {
        let index = region as usize;
        if index >= self.region_count() {
            return Err(ClaimError::InvalidRegion);
        }
        if let Some(owner) = self.owners[index] {
            return Err(ClaimError::Conflict { owner });
        }
        let owns_any = self.owners.contains(&Some(player));
        if owns_any
            && !self.adjacency[index]
                .iter()
                .any(|neighbour| self.owners[*neighbour as usize] == Some(player))
        {
            return Err(ClaimError::NotAdjacent);
        }
        self.owners[index] = Some(player);
        Ok(())
    }

    /// Stable FNV-1a checksum over the canonical serialized body.
    pub fn checksum(&self) -> u64 {
        fnv1a(self.body().as_bytes())
    }

    fn body(&self) -> String {
        let mut body = String::new();
        body.push_str(FORMAT_HEADER);
        body.push('\n');
        body.push_str(&format!("width {}\n", self.width));
        body.push_str(&format!("height {}\n", self.height));
        body.push_str(&format!("seed {}\n", self.seed));
        body.push_str("resources");
        for resource in &self.resources {
            body.push_str(&format!(" {resource}"));
        }
        body.push('\n');
        body.push_str("cells");
        for cell in &self.cells {
            body.push_str(&format!(" {cell}"));
        }
        body.push('\n');
        body.push_str("owners");
        for owner in &self.owners {
            match owner {
                Some(player) => body.push_str(&format!(" {player}")),
                None => body.push_str(" -"),
            }
        }
        body.push('\n');
        body
    }

    /// Serialize to a canonical plain-text representation including checksum.
    pub fn to_text(&self) -> String {
        let body = self.body();
        let checksum = fnv1a(body.as_bytes());
        format!("{body}checksum {checksum:016x}\n")
    }

    /// Parse and validate a world, rejecting malformed files, bad checksums,
    /// non-contiguous regions, and inconsistent metadata.
    pub fn from_text(text: &str) -> Result<Self, WorldError> {
        let invalid = |reason: &str| WorldError::InvalidSerializedWorld(reason.to_string());

        let mut lines = text.lines();
        if lines.next() != Some(FORMAT_HEADER) {
            return Err(invalid("unsupported header"));
        }
        let width_text = parse_field(lines.next(), "width")?;
        let height_text = parse_field(lines.next(), "height")?;
        let seed_text = parse_field(lines.next(), "seed")?;
        let width = parse_u32(width_text, "width")?;
        let height = parse_u32(height_text, "height")?;
        let seed = seed_text
            .parse::<u64>()
            .map_err(|_| invalid("bad seed value"))?;
        if width == 0 || height == 0 {
            return Err(WorldError::InvalidDimensions);
        }
        let cell_total = u64::from(width) * u64::from(height);
        if cell_total > MAX_CELLS {
            return Err(WorldError::TooManyCells);
        }
        let cell_count = cell_total as usize;

        let resources = parse_list(lines.next(), "resources", "resources")?
            .into_iter()
            .map(|value| {
                value
                    .parse::<u64>()
                    .map_err(|_| invalid("bad resource value"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if resources.is_empty() || resources.len() > cell_count || resources.len() > MAX_REGIONS {
            return Err(WorldError::InvalidRegionCount);
        }
        let region_count = resources.len();

        let cells = parse_list(lines.next(), "cells", "cells")?
            .into_iter()
            .map(|value| parse_u32(value, "cell"))
            .collect::<Result<Vec<_>, _>>()?;
        if cells.len() != cell_count {
            return Err(invalid("cell count does not match dimensions"));
        }
        for cell in &cells {
            if *cell as usize >= region_count {
                return Err(invalid("cell references unknown region"));
            }
        }

        let owners = parse_list(lines.next(), "owners", "owners")?
            .into_iter()
            .map(|value| {
                if value == "-" {
                    Ok(None)
                } else {
                    value
                        .parse::<u32>()
                        .map(Some)
                        .map_err(|_| invalid("bad owner value"))
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        if owners.len() != region_count {
            return Err(invalid("owner count does not match region count"));
        }

        let checksum_field = parse_field(lines.next(), "checksum")?;
        if lines.next().is_some() {
            return Err(invalid("unexpected trailing data"));
        }
        if checksum_field.len() != 16
            || !checksum_field
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid("checksum must be 16 lowercase hex digits"));
        }
        let expected = u64::from_str_radix(checksum_field, 16)
            .map_err(|_| invalid("checksum is not hexadecimal"))?;

        let checksum_end = text
            .rfind("checksum ")
            .ok_or_else(|| invalid("missing checksum line"))?;
        let body = &text[..checksum_end];
        if fnv1a(body.as_bytes()) != expected {
            return Err(invalid("checksum mismatch"));
        }

        let adjacency = build_adjacency(&cells, width, height, region_count);
        let world = Self {
            width,
            height,
            seed,
            cells,
            resources,
            owners,
            adjacency,
        };
        validate_regions(&world).map_err(invalid)?;
        Ok(world)
    }
}

fn parse_field<'a>(line: Option<&'a str>, name: &str) -> Result<&'a str, WorldError> {
    let invalid = |reason: String| WorldError::InvalidSerializedWorld(reason);
    let line = line.ok_or_else(|| invalid(format!("missing {name} line")))?;
    let mut parts = line.split_whitespace();
    if parts.next() != Some(name) {
        return Err(invalid(format!("expected {name} line")));
    }
    let value = parts
        .next()
        .ok_or_else(|| invalid(format!("missing {name} value")))?;
    if parts.next().is_some() {
        return Err(invalid(format!("unexpected data in {name} line")));
    }
    Ok(value)
}

fn parse_u32(value: &str, name: &str) -> Result<u32, WorldError> {
    value
        .parse::<u32>()
        .map_err(|_| WorldError::InvalidSerializedWorld(format!("bad {name} value")))
}

fn parse_list<'a>(
    line: Option<&'a str>,
    name: &str,
    label: &str,
) -> Result<Vec<&'a str>, WorldError> {
    let invalid = |reason: String| WorldError::InvalidSerializedWorld(reason);
    let line = line.ok_or_else(|| invalid(format!("missing {label} line")))?;
    let mut parts = line.split_whitespace();
    if parts.next() != Some(name) {
        return Err(invalid(format!("expected {label} line")));
    }
    Ok(parts.collect())
}

fn validate_regions(world: &World) -> Result<(), &'static str> {
    let width = world.width as usize;
    let height = world.height as usize;
    let cell_count = world.cells.len();
    let mut counts = vec![0usize; world.region_count()];
    for region in &world.cells {
        counts[*region as usize] += 1;
    }
    if counts.contains(&0) {
        return Err("every region must contain at least one cell");
    }

    let mut seen = vec![false; cell_count];
    for (region, expected) in counts.iter().enumerate() {
        let start = world
            .cells
            .iter()
            .position(|cell| *cell as usize == region)
            .ok_or("region has no cells")?;
        let mut stack = vec![start];
        seen[start] = true;
        let mut reached = 0usize;
        while let Some(current) = stack.pop() {
            reached += 1;
            for neighbour in four_neighbours(current, width, height, cell_count) {
                if !seen[neighbour] && world.cells[neighbour] as usize == region {
                    seen[neighbour] = true;
                    stack.push(neighbour);
                }
            }
        }
        if reached != *expected {
            return Err("region cells are not contiguous");
        }
    }
    Ok(())
}

fn four_neighbours(
    index: usize,
    width: usize,
    height: usize,
    cell_count: usize,
) -> impl Iterator<Item = usize> {
    let x = index % width;
    let y = index / width;
    let mut result = [usize::MAX; 4];
    let mut len = 0;
    if y > 0 && index >= width {
        result[len] = index - width;
        len += 1;
    }
    if y + 1 < height {
        let down = index + width;
        if down < cell_count {
            result[len] = down;
            len += 1;
        }
    }
    if x > 0 {
        result[len] = index - 1;
        len += 1;
    }
    if x + 1 < width {
        result[len] = index + 1;
        len += 1;
    }
    result.into_iter().take(len)
}

fn build_adjacency(cells: &[u32], width: u32, height: u32, region_count: usize) -> Vec<Vec<u32>> {
    let mut sets = vec![std::collections::BTreeSet::new(); region_count];
    let width_usize = width as usize;
    let cell_count = cells.len();
    for (index, region) in cells.iter().enumerate() {
        let mut neighbours = [usize::MAX; 2];
        let mut len = 0;
        let x = index % width_usize;
        let y = index / width_usize;
        if x + 1 < width_usize {
            neighbours[len] = index + 1;
            len += 1;
        }
        if y + 1 < height as usize {
            let down = index + width_usize;
            if down < cell_count {
                neighbours[len] = down;
                len += 1;
            }
        }
        for neighbour in &neighbours[..len] {
            let other = cells[*neighbour];
            if other != *region {
                sets[*region as usize].insert(other);
                sets[other as usize].insert(*region);
            }
        }
    }
    sets.into_iter()
        .map(|set| set.into_iter().collect())
        .collect()
}

fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

fn resource_for(seed: u64, region: u32) -> u64 {
    let mut state = seed ^ (u64::from(region).wrapping_add(1)).wrapping_mul(0xD6E8_FEB8_6659_FD93);
    next_u64(&mut state) % 1000 + 1
}

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

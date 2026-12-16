use territory::{ClaimError, World, WorldError};

fn cell_neighbours(index: usize, width: usize, height: usize) -> Vec<usize> {
    let x = index % width;
    let y = index / width;
    let mut result = Vec::new();
    if y > 0 {
        result.push(index - width);
    }
    if y + 1 < height {
        result.push(index + width);
    }
    if x > 0 {
        result.push(index - 1);
    }
    if x + 1 < width {
        result.push(index + 1);
    }
    result
}

#[test]
fn regions_are_contiguous_with_four_neighbours() {
    let world = World::new(8, 6, 42, 9).unwrap();
    let width = world.width() as usize;
    let height = world.height() as usize;
    assert_eq!(world.cells().len(), width * height);

    for region in 0..world.region_count() {
        let cells: Vec<usize> = world
            .cells()
            .iter()
            .enumerate()
            .filter_map(|(index, value)| (*value as usize == region).then_some(index))
            .collect();
        assert!(!cells.is_empty(), "region {region} must not be empty");

        let mut seen = vec![false; width * height];
        let mut stack = vec![cells[0]];
        seen[cells[0]] = true;
        let mut reached = 0;
        while let Some(current) = stack.pop() {
            reached += 1;
            for neighbour in cell_neighbours(current, width, height) {
                if !seen[neighbour] && world.cells()[neighbour] as usize == region {
                    seen[neighbour] = true;
                    stack.push(neighbour);
                }
            }
        }
        assert_eq!(reached, cells.len(), "region {region} is disconnected");
    }

    for region in 0..world.region_count() as u32 {
        let neighbours = world.region_neighbours(region).unwrap();
        assert!(neighbours.windows(2).all(|pair| pair[0] < pair[1]));
        for neighbour in neighbours {
            assert_ne!(*neighbour, region);
            assert!(
                world
                    .region_neighbours(*neighbour)
                    .unwrap()
                    .contains(&region)
            );
        }
    }
}

#[test]
fn seed_is_deterministic_and_affects_generation() {
    let first = World::new(10, 8, 12345, 12).unwrap();
    let second = World::new(10, 8, 12345, 12).unwrap();
    assert_eq!(first, second);
    assert_eq!(first.to_text(), second.to_text());
    assert_eq!(first.checksum(), second.checksum());

    let other = World::new(10, 8, 12346, 12).unwrap();
    assert_ne!(first.resources(), other.resources());
    assert_ne!(first.checksum(), other.checksum());
}

#[test]
fn text_roundtrip_preserves_world_and_checksum() {
    let mut world = World::new(7, 5, 99, 8).unwrap();
    let neighbours = world.region_neighbours(0).unwrap().to_vec();
    let first = neighbours[0];
    world.claim(7, 0).unwrap();
    world.claim(7, first).unwrap();

    let text = world.to_text();
    let loaded = World::from_text(&text).unwrap();
    assert_eq!(loaded, world);
    assert_eq!(loaded.checksum(), world.checksum());
    assert_eq!(loaded.to_text(), text);
    assert_eq!(loaded.owners()[0], Some(7));
    assert_eq!(loaded.owners()[first as usize], Some(7));
}

#[test]
fn claims_expand_only_to_adjacent_unowned_regions() {
    let mut world = World::new(6, 6, 7, 12).unwrap();

    world.claim(1, 0).unwrap();
    assert_eq!(world.claim(1, 0), Err(ClaimError::Conflict { owner: 1 }));
    assert_eq!(world.claim(2, 0), Err(ClaimError::Conflict { owner: 1 }));
    assert_eq!(world.owners()[0], Some(1));

    let adjacent = world.region_neighbours(0).unwrap()[0];
    world.claim(1, adjacent).unwrap();
    assert_eq!(world.owners()[adjacent as usize], Some(1));

    let far = (0..world.region_count() as u32)
        .find(|region| {
            *region != 0
                && *region != adjacent
                && !world.region_neighbours(*region).unwrap().contains(&0)
                && !world
                    .region_neighbours(*region)
                    .unwrap()
                    .contains(&adjacent)
        })
        .expect("test world should have a non-adjacent region");
    assert_eq!(world.claim(1, far), Err(ClaimError::NotAdjacent));
    assert_eq!(world.owners()[far as usize], None);
    assert_eq!(world.claim(1, 999), Err(ClaimError::InvalidRegion));

    // A player with no territory establishes a first claim anywhere.
    world.claim(2, far).unwrap();
    assert_eq!(world.owners()[far as usize], Some(2));
}

#[test]
fn invalid_files_are_rejected() {
    let world = World::new(4, 4, 5, 4).unwrap();
    let text = world.to_text();

    assert!(matches!(
        World::from_text("not a world"),
        Err(WorldError::InvalidSerializedWorld(_))
    ));
    assert!(matches!(
        World::from_text(""),
        Err(WorldError::InvalidSerializedWorld(_))
    ));
    assert!(matches!(
        World::from_text(&text[..text.len() / 2]),
        Err(WorldError::InvalidSerializedWorld(_))
    ));

    let mut bad_checksum = text.clone();
    let last = bad_checksum.pop().unwrap();
    bad_checksum.push(if last == '0' { '1' } else { '0' });
    assert!(matches!(
        World::from_text(&bad_checksum),
        Err(WorldError::InvalidSerializedWorld(_))
    ));

    let bad_header = text.replacen("territory-v1", "territory-v9", 1);
    assert!(matches!(
        World::from_text(&bad_header),
        Err(WorldError::InvalidSerializedWorld(_))
    ));

    assert_eq!(World::new(0, 4, 5, 1), Err(WorldError::InvalidDimensions));
    assert_eq!(World::new(4, 4, 5, 0), Err(WorldError::InvalidRegionCount));
    assert_eq!(World::new(4, 4, 5, 17), Err(WorldError::InvalidRegionCount));
}

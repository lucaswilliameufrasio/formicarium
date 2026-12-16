//! Headless example: generate a world, save it to a new file, and reload it.
//! Existing files are never overwritten.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use territory::World;

fn main() -> ExitCode {
    let path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(format!("territory-world-{}.world", std::process::id())));

    match run(&path) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(path: &PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let mut world = World::new(8, 8, 2026, 10)?;
    world.claim(1, 0)?;
    let neighbour = world.region_neighbours(0).unwrap()[0];
    world.claim(1, neighbour)?;

    let text = world.to_text();
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;

    let reloaded = World::from_text(&std::fs::read_to_string(path)?)?;
    if reloaded != world || reloaded.checksum() != world.checksum() {
        return Err("reloaded world does not match saved world".into());
    }

    println!(
        "saved and reloaded {} ({}x{}, {} regions, checksum {:016x})",
        path.display(),
        world.width(),
        world.height(),
        world.region_count(),
        world.checksum()
    );
    Ok(())
}

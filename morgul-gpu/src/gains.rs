//! Gain maps, from PSI's files

use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use crate::{GAIN_MODES, PIXELS};

/// Modules of the 9M by row, then column
pub const JF9M: &[&[&str]] = &[
    &["M595", "M036", "M642"],
    &["M626", "M603", "M591"],
    &["M629", "M594", "M625"],
    &["M597", "M608", "M596"],
    &["M443", "M578", "M588"],
    &["M627", "M592", "M628"],
];
pub const JF1M: &[&[&str]] = &[&["M420"], &["M418"]];

/// (row, column) of the half module that a stream comes from, the way our detectors are
/// set up: modules are numbered along each row in turn, and each has two streams, its first
/// half and then its second. For pretending to be a detector, and guessing what will be
/// needed. For anything else, use what the headers say.
pub fn position_of_stream(layout: &[&[&str]], stream: usize) -> (usize, usize) {
    let columns = layout[0].len();
    let (module, half) = (stream / 2, stream % 2);
    (module / columns * 2 + half, module % columns)
}

/// Name of the module that a half module is part of, and which half it is
pub fn module_of(layout: &[&'static str], row: u16) -> Option<(&'static str, usize)> {
    Some((*layout.get(row as usize / 2)?, row as usize % 2))
}

/// Names of the modules in one column, from the top
pub fn column(layout: &[&[&'static str]], column: u16) -> Vec<&'static str> {
    layout
        .iter()
        .filter_map(|row| row.get(column as usize).copied())
        .collect()
}

/// The one .bin file for a module
fn find(directory: &Path, module: &str) -> io::Result<PathBuf> {
    let directory = directory.join(format!("{module}_fullspeed"));
    let context = |e: io::Error| io::Error::new(e.kind(), format!("{}: {e}", directory.display()));
    let mut found = Vec::new();
    for entry in std::fs::read_dir(&directory).map_err(context)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "bin") {
            found.push(path);
        }
    }
    match found.len() {
        1 => Ok(found.remove(0)),
        n => Err(io::Error::other(format!(
            "expected one .bin file in {}, found {n}",
            directory.display()
        ))),
    }
}

/// Gains of one half (0 or 1) of a module: a map for each gain mode
pub fn load(directory: &Path, module: &str, half: usize) -> io::Result<Vec<f64>> {
    let path = find(directory, module)?;
    // For each gain mode, the whole module: that is, both halves
    let mut bytes = vec![0u8; GAIN_MODES * 2 * PIXELS * size_of::<f64>()];
    File::open(&path)
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    let values = bytes.as_chunks::<8>().0;
    Ok((0..GAIN_MODES)
        .flat_map(|mode| &values[(2 * mode + half) * PIXELS..][..PIXELS])
        .map(|b| f64::from_le_bytes(*b))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_order() {
        // As the detector sent them on 2026-12-22
        for (stream, module, half) in [
            (0, "M595", 0),
            (1, "M595", 1),
            (2, "M036", 0),
            (5, "M642", 1),
            (6, "M626", 0),
            (17, "M625", 1),
            (32, "M592", 0),
            (35, "M628", 1),
        ] {
            let (row, column) = position_of_stream(JF9M, stream);
            assert_eq!((JF9M[row / 2][column], row % 2), (module, half));
        }
        assert_eq!(position_of_stream(JF1M, 3), (3, 0));
    }
}

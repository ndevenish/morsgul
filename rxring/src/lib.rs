//! In-place frame assembly for Jungfrau UDP streams on pre-posted receive
//! slots: a Rust port of the C++ `rxproto` prototype.

pub mod assembler;
pub mod header;
pub mod landing;
pub mod packet;
pub mod pattern;
pub mod scenario;

pub use assembler::{Assembler, AssemblerStats, Frame, HeldFrame};
pub use header::SlsDetectorHeader;
pub use landing::{LandingRing, Overrun, SlotSource};

//! Fetching (SYNC.md 2): the filters of EVENTS.md 2 as requests (`plan`), the range sizer (`sizer`), the discovery
//! watermark (`discovery`), a range's agreed reads (`reads`), its final part (`range`) and its tail part (`tail`), and
//! a block read by its receipts (`whole`).

pub mod ahead;
pub mod discovery;
pub mod once;
pub mod plan;
pub mod range;
pub mod reads;
pub mod sizer;
pub mod tail;
pub mod whole;

pub use range::{FetchedBlock, FinalPart, Measure, Part, Q1, RangeError, Reader};
pub use tail::{Parent, PartError, TailPart};

//! The bound on the encoded size of one lookup response,
//! `server.max_response_bytes` (RFD 025, Limits): what a refused response
//! would have been and what of it would have fit. `Get`, `MultiGet`, Scan,
//! and `MultiScan` are held to the one bound, and the server measures each
//! response as the message it would send.

use std::fmt;

/// What of a refused response would have fit under the bound: the rows a
/// Scan's response could hold, the leading keys' results a `MultiGet`'s or
/// a `MultiScan`'s could, a key listed twice counting at each position, or
/// nothing, for a `Get`, which answers one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fits {
    /// The longest prefix of a Scan's rows, in the order returned, whose
    /// response is within the bound.
    Rows(usize),
    /// The longest prefix of a `MultiGet`'s or a `MultiScan`'s results whose
    /// response is within the bound.
    Keys(usize),
    /// A `Get`'s response, which answers one key: only fewer columns or
    /// fields would fit.
    Nothing,
}

/// A lookup response above `server.max_response_bytes`: the size it would
/// encode to, the bound, and what would fit. Display gives the fault for
/// `Error::ResponseTooLarge`'s message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Oversize {
    /// The response's encoded size in bytes.
    pub bytes: usize,
    /// `server.max_response_bytes`.
    pub bound: usize,
    /// What of the response would fit.
    pub fits: Fits,
}

impl fmt::Display for Oversize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the response is {} bytes, above server.max_response_bytes {}; ",
            self.bytes, self.bound
        )?;
        match self.fits {
            Fits::Rows(rows) => write!(f, "the first {rows} rows would fit"),
            Fits::Keys(keys) => write!(f, "the results of the first {keys} keys would fit"),
            Fits::Nothing => f.write_str("only fewer columns or fields would fit"),
        }
    }
}

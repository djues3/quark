//! Speculative CSV quote-state decoding across block boundaries.
//!
//! Full-spec CSV allows newlines inside quoted fields, which breaks the
//! "newline = record boundary" assumption Quark's block scanner rests on: a
//! block's framing depends on the quote state at its first byte, and that
//! state depends on every byte that came before the block. Three facts make
//! distributed scanning possible anyway:
//!
//! 1. **The candidate space is 2, not N.** In the RFC 4180 automaton every
//!    `"` byte toggles in/out of a quoted field (the `""` escape is just two
//!    toggles), so a block has exactly two candidate framings: started
//!    *outside* a quote or started *inside* one.
//! 2. **End state = start state XOR local quote parity.** The number of `"`
//!    bytes in a block (mod 2) is computable without knowing the start state,
//!    so XOR-folding parities along the chain deterministically resolves every
//!    block's true start state — the quote-parity bit planned for the CSV
//!    `HeadContext` (see `plans/rewrite/03-source-format-trait.md`).
//! 3. **Most blocks resolve locally.** The pattern test from "Speculative
//!    Distributed CSV Data Parsing for Big Data Analytics" (Ge et al.,
//!    SIGMOD 2019): the two-byte q-o pattern (`"` then a regular byte) and
//!    o-q pattern (a regular byte then `"`) each force the strict RFC 4180
//!    automaton into the same state from *every* possible start state, and a
//!    block is ambiguous iff it contains neither (paper, Properties 2+3). An
//!    unambiguous block pins the state at its first pattern, undoes the quote
//!    toggles before it, and knows its own start state from local bytes alone
//!    — one framing, one decode, no speculation.
//!
//! Only pattern-free blocks (no quotes at all, or quotes touching only
//! delimiter bytes) fall back to speculation: frame and decode both
//! candidates, use the typed schema as Bernoulli evidence (a misframed row
//! almost never parses as `Int64,Utf8,Float64`; confidence `1 - p^k`) to pick
//! one, and confirm once the parity bit arrives. Speculation is a *latency*
//! gamble, never the correctness mechanism — ambiguous inputs exist where no
//! number of decoded rows proves a candidate, so the parity fold stays the
//! backbone. The pattern shortcut leans on *strict* RFC 4180 (a bare `"`
//! inside an unquoted field or junk after a closing quote would break the
//! convergence proof), and `\r` is treated as a delimiter byte so CRLF data
//! cannot fake a pattern.
//!
//! Blocks are approximated with hardcoded byte strings (bytes, not `&str`:
//! block 3 ends mid-UTF-8, inside `é`). Four of the five blocks contain a
//! pattern and resolve with a single arrow-csv pass — one of them via a
//! pattern whose "other" byte is a UTF-8 continuation byte, which the
//! byte-wise scan handles for free. Block 2 is quote-free: genuinely
//! ambiguous, zero local evidence, resolved only by the parity fold. Phase 3
//! then reassembles exactly the rows a single-buffer decode produces.
//!
//! Run it with:
//!
//! ```sh
//! cargo run -p quark-examples --example csv_quote_speculation
//! ```

use std::fmt;
use std::sync::Arc;

use anyhow::ensure;
use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::compute::concat_batches;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;

/// Five records with schema `(id Int64, message Utf8, score Float64)`, three
/// of them with quoted fields containing embedded newlines, split into five
/// "blocks" at hostile offsets: blocks 1–4 all start inside a quoted field,
/// block 2 is quote-free (no pattern can resolve it locally), and the
/// block 3 / block 4 boundary splits the `é` (`C3 A9`) in `café ☕`.
const BLOCKS: [&[u8]; 5] = [
    b"1,\"hello\nwor",
    b"ld\",3.5\n2,plain,4.0\n3,\"multi\n",
    b"line\nva",
    b"lue\",1.25\n4,\"caf\xc3",
    b"\xa9 \xe2\x98\x95\",9.0\n5,tail,0.5\n",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum QuoteState {
    Outside,
    Inside,
}

impl QuoteState {
    fn flip(self) -> Self {
        match self {
            QuoteState::Outside => QuoteState::Inside,
            QuoteState::Inside => QuoteState::Outside,
        }
    }
}

impl fmt::Display for QuoteState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            QuoteState::Outside => "outside",
            QuoteState::Inside => "inside",
        })
    }
}

/// Positions of newlines that are record boundaries *if* the block starts in
/// `start`. A plain byte scan is UTF-8-safe: `"` and `\n` never occur as
/// continuation bytes of a multi-byte character.
fn boundaries(block: &[u8], start: QuoteState) -> Vec<usize> {
    let mut state = start;
    let mut positions = Vec::new();
    for (pos, &byte) in block.iter().enumerate() {
        match byte {
            // RFC 4180 (strict): every quote byte toggles the state; the `""`
            // escape is simply two toggles.
            b'"' => state = state.flip(),
            b'\n' if state == QuoteState::Outside => positions.push(pos),
            _ => {}
        }
    }
    positions
}

/// A byte that is not a quote, comma, or record delimiter — "other" in the
/// paper's terms. `\r` is excluded too: under CRLF line endings `"\r\n`
/// legally follows a closing quote, so `"\r` must not count as a q-o pattern.
/// (Excluding it only errs toward "ambiguous", which is always safe.)
fn is_other(byte: u8) -> bool {
    !matches!(byte, b'"' | b',' | b'\n' | b'\r')
}

/// The pattern-based ambiguity test from "Speculative Distributed CSV Data
/// Parsing for Big Data Analytics" (Ge et al., SIGMOD 2019). Two two-byte
/// patterns force the strict RFC 4180 automaton into one state regardless of
/// the state it started in:
///
/// * **q-o** (`"` then other): a closing quote may only be followed by `,`,
///   `\n` or `"`, so this `"` either opens a field or is the second half of
///   a `""` escape — both leave the state *inside*.
/// * **o-q** (other then `"`): a bare `"` may not appear in an unquoted
///   field, so the preceding byte was quoted content and this `"` toggles
///   the state *outside* (if it is the first half of a `""` escape the next
///   byte toggles right back, which the forward scan handles).
///
/// A block is unambiguous iff it contains either pattern (paper, Properties
/// 2+3): pin the state right after the first pattern, undo the quote toggles
/// before it, and the block's start state falls out of local bytes alone.
/// Returns the start state plus the pattern's position and kind, or `None`
/// if the block is ambiguous.
fn resolve_locally(block: &[u8]) -> Option<(QuoteState, usize, &'static str)> {
    let (pos, state_after, kind) =
        block
            .windows(2)
            .enumerate()
            .find_map(|(pos, pair)| match (pair[0], pair[1]) {
                (b'"', second) if is_other(second) => Some((pos, QuoteState::Inside, "q-o")),
                (first, b'"') if is_other(first) => Some((pos, QuoteState::Outside, "o-q")),
                _ => None,
            })?;
    // `state_after` holds right after byte `pos + 1`; every `"` in the prefix
    // (pattern bytes included) toggled the state once, so undoing those
    // toggles recovers the state at byte 0.
    let quotes = block[..=pos + 1].iter().filter(|&&b| b == b'"').count();
    let start = if quotes % 2 == 1 {
        state_after.flip()
    } else {
        state_after
    };
    Some((start, pos, kind))
}

/// How a block's start state was (or was not) determined before the
/// deterministic parity fold arrives.
enum Resolution {
    /// Pinned locally by a q-o / o-q pattern — no speculation needed.
    Pattern(QuoteState),
    /// Ambiguous block: the dual-candidate speculative pick, if any.
    Speculative(Option<QuoteState>),
}

/// A block split at its record boundaries: `head` completes the predecessor's
/// in-flight record (up to and including the first boundary), `records` are
/// the complete records in between, `tail` is handed to the successor.
struct Fragments<'a> {
    head: &'a [u8],
    records: &'a [u8],
    tail: &'a [u8],
}

fn fragments<'a>(block: &'a [u8], positions: &[usize]) -> Option<Fragments<'a>> {
    let (&first, &last) = (positions.first()?, positions.last()?);
    Some(Fragments {
        head: &block[..=first],
        records: &block[first + 1..=last],
        tail: &block[last + 1..],
    })
}

/// Decode a buffer of complete records against the schema, push-style — the
/// same `arrow-csv` `Decoder` shape the v2 `SourceFormat` plans to use.
fn decode(schema: &SchemaRef, mut buf: &[u8]) -> Result<RecordBatch, ArrowError> {
    let mut decoder = ReaderBuilder::new(Arc::clone(schema))
        .with_header(false)
        .build_decoder();
    while !buf.is_empty() {
        let consumed = decoder.decode(buf)?;
        if consumed == 0 {
            break;
        }
        buf = &buf[consumed..];
    }
    let mut batches = Vec::new();
    while let Some(batch) = decoder.flush()? {
        batches.push(batch);
    }
    concat_batches(schema, &batches)
}

/// Outcome of decoding one candidate framing of a block.
enum Verdict {
    /// The complete-records region decoded cleanly under this framing.
    Decoded(RecordBatch),
    /// The decoder rejected the framing: candidate eliminated.
    Rejected(String),
    /// No record boundary under this framing — the whole block is a single
    /// fragment, zero local evidence either way.
    NoBoundary,
}

impl Verdict {
    /// Decoded row count `k`, or `None` if the candidate was eliminated.
    fn evidence(&self) -> Option<usize> {
        match self {
            Verdict::Decoded(batch) => Some(batch.num_rows()),
            Verdict::NoBoundary => Some(0),
            Verdict::Rejected(_) => None,
        }
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Verdict::Decoded(batch) => {
                write!(f, "decoded {} complete row(s)", batch.num_rows())
            }
            Verdict::Rejected(err) => write!(f, "rejected — {err}"),
            Verdict::NoBoundary => f.write_str("no record boundary (whole block is one fragment)"),
        }
    }
}

fn evaluate(schema: &SchemaRef, block: &[u8], guess: QuoteState) -> Verdict {
    match fragments(block, &boundaries(block, guess)) {
        None => Verdict::NoBoundary,
        Some(frags) => match decode(schema, frags.records) {
            Ok(batch) => Verdict::Decoded(batch),
            Err(err) => Verdict::Rejected(err.to_string()),
        },
    }
}

/// Speculative pick between the two candidates. Rows are evidence, not proof:
/// ambiguous inputs exist where both parities decode valid rows forever.
fn pick(outside: &Verdict, inside: &Verdict) -> (Option<QuoteState>, String) {
    match (outside.evidence(), inside.evidence()) {
        (None, None) => (
            None,
            "both candidates rejected — the data itself is malformed".into(),
        ),
        (Some(k), None) => (
            Some(QuoteState::Outside),
            format!("`inside` eliminated by decode; `outside` survives with {k} row(s)"),
        ),
        (None, Some(k)) => (
            Some(QuoteState::Inside),
            format!("`outside` eliminated by decode; `inside` survives with {k} row(s)"),
        ),
        (Some(a), Some(b)) if a > b => (
            Some(QuoteState::Outside),
            format!(
                "both survive; `outside` decoded {a} row(s) vs {b} — confidence 1 - p^{a}, not proof"
            ),
        ),
        (Some(a), Some(b)) if b > a => (
            Some(QuoteState::Inside),
            format!(
                "both survive; `inside` decoded {b} row(s) vs {a} — confidence 1 - p^{b}, not proof"
            ),
        ),
        (Some(_), Some(_)) => (None, "no local evidence — defer to the parity bit".into()),
    }
}

fn print_batch(batch: &RecordBatch) {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id column");
    let messages = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("message column");
    let scores = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("score column");
    for row in 0..batch.num_rows() {
        println!(
            "  id={} score={} message={:?}",
            ids.value(row),
            scores.value(row),
            messages.value(row)
        );
    }
}

fn main() -> anyhow::Result<()> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("message", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
    ]));

    println!("=== blocks (byte strings; block 3 ends mid-UTF-8, inside 'é') ===");
    for (i, &block) in BLOCKS.iter().enumerate() {
        println!("block {i}: \"{}\"", block.escape_ascii());
    }

    // Phase 1: local resolution using only bytes local to each block — no
    // upstream context. A q-o / o-q pattern makes the block unambiguous: one
    // framing, one arrow-csv pass. Only pattern-free blocks fall back to
    // dual-candidate speculation. In the real pipeline this runs while the
    let mut resolutions = Vec::with_capacity(BLOCKS.len());
    for (i, &block) in BLOCKS.iter().enumerate() {
        println!("block {i}:");
        match resolve_locally(block) {
            Some((state, pos, kind)) => {
                let verdict = evaluate(&schema, block, state);
                println!(
                    "  {kind} pattern \"{}\" at byte {pos} → unambiguous, start state = {state}",
                    block[pos..pos + 2].escape_ascii()
                );
                println!("  single framing: {verdict} (second arrow-csv pass skipped)");
                resolutions.push(Resolution::Pattern(state));
            }
            None => {
                let outside = evaluate(&schema, block, QuoteState::Outside);
                let inside = evaluate(&schema, block, QuoteState::Inside);
                let (picked, why) = pick(&outside, &inside);
                println!("  no q-o / o-q pattern → ambiguous, dual-candidate speculation:");
                println!("    started-outside candidate: {outside}");
                println!("    started-inside  candidate: {inside}");
                match picked {
                    Some(state) => println!("    speculative pick: {state} ({why})"),
                    None => println!("    speculative pick: none ({why})"),
                }
                resolutions.push(Resolution::Speculative(picked));
            }
        }
    }
    let ambiguous = resolutions
        .iter()
        .filter(|resolution| matches!(resolution, Resolution::Speculative(_)))
        .count();
    println!(
        "{} of {} blocks resolved with a single decode pass; {ambiguous} needed speculation",
        BLOCKS.len() - ambiguous,
        BLOCKS.len()
    );

    // Phase 2: deterministic resolution. end = start XOR (quote count mod 2),
    // and the parity needs no knowledge of `start` — each block reports it
    // locally, the chain XOR-folds. This is what the HeadContext bit carries.
    println!("\n=== phase 2: deterministic parity fold (the HeadContext bit) ===");
    let mut true_states = Vec::with_capacity(BLOCKS.len());
    let mut state = QuoteState::Outside; // byte 0 of the file is outside any quote
    for &block in &BLOCKS {
        true_states.push(state);
        let quotes = block.iter().filter(|&&byte| byte == b'"').count();
        if quotes % 2 == 1 {
            state = state.flip();
        }
    }
    ensure!(
        state == QuoteState::Outside,
        "well-formed CSV must end outside quotes"
    );
    for (i, (&truth, resolution)) in true_states.iter().zip(&resolutions).enumerate() {
        match resolution {
            Resolution::Pattern(state) => {
                ensure!(
                    *state == truth,
                    "block {i}: pattern-resolved state {state} contradicts the parity fold ({truth})"
                );
                println!(
                    "block {i}: true start state = {truth} (pattern resolution confirmed — deterministic)"
                );
            }
            Resolution::Speculative(Some(picked)) => {
                ensure!(
                    *picked == truth,
                    "block {i}: speculative pick {picked} contradicts the parity fold ({truth})"
                );
                println!("block {i}: true start state = {truth} (speculation confirmed)");
            }
            Resolution::Speculative(None) => {
                println!(
                    "block {i}: true start state = {truth} (no speculative pick — parity resolves it)"
                );
            }
        }
    }

    // Phase 3: reassemble with confirmed states. Fragments accumulate into a
    // pending buffer; each block's head completes the in-flight record (this
    // is where the split `é` is rejoined byte-for-byte).
    println!("\n=== phase 3: reassembly with confirmed states ===");
    let mut assembled = Vec::new();
    let mut pending: Vec<u8> = Vec::new();
    for (&block, &truth) in BLOCKS.iter().zip(&true_states) {
        match fragments(block, &boundaries(block, truth)) {
            None => pending.extend_from_slice(block),
            Some(frags) => {
                pending.extend_from_slice(frags.head);
                println!("  merged boundary record: \"{}\"", pending.escape_ascii());
                assembled.push(decode(&schema, &pending)?);
                assembled.push(decode(&schema, frags.records)?);
                pending.clear();
                pending.extend_from_slice(frags.tail);
            }
        }
    }
    ensure!(pending.is_empty(), "input must end on a record boundary");

    let assembled = concat_batches(&schema, &assembled)?;
    let expected = decode(&schema, &BLOCKS.concat())?;
    ensure!(
        assembled == expected,
        "assembled rows must match the single-buffer decode"
    );

    println!(
        "\n=== result: {} rows, identical to the single-buffer decode ===",
        assembled.num_rows()
    );
    print_batch(&assembled);
    Ok(())
}

//! Watches what YouTube gives to a viewer (#467): the sound of the live output
//! is compared with the sound we ingested, so a skipped or a repeated passage
//! shows during the event. This crate holds the pure part, no I/O.

pub mod aac;
pub mod history;
pub mod print;
pub mod tracker;

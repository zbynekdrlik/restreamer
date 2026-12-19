//! Watches what YouTube gives to a viewer (#467): the sound of the live output
//! is compared with the sound we ingested, so a skipped or a repeated passage
//! shows during the event.

pub mod aac;
pub mod finder;
pub mod history;
pub mod hls;
pub mod print;
pub mod program;
pub mod sound;
pub mod tracker;
pub mod watch;

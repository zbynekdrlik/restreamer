//! The application that sends the program to restreamer (#488): the stream's
//! OBS, or streamer. The same words as `rs_core::broadcast`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BroadcastApp {
    #[default]
    Obs,
    Streamer,
}

impl BroadcastApp {
    pub fn name(self) -> &'static str {
        match self {
            Self::Obs => "OBS",
            Self::Streamer => "streamer",
        }
    }

    /// Slovak "from the application".
    pub fn from_it(self) -> &'static str {
        match self {
            Self::Obs => "z OBS",
            Self::Streamer => "zo streamera",
        }
    }

    /// Slovak "in the application".
    pub fn in_it(self) -> &'static str {
        match self {
            Self::Obs => "v OBS",
            Self::Streamer => "v streameri",
        }
    }

    /// The badge of a destination whose program was ended on purpose (#408).
    pub fn ended(self) -> &'static str {
        match self {
            Self::Obs => "UKONČENÉ (OBS zastavené)",
            Self::Streamer => "UKONČENÉ (streamer zastavený)",
        }
    }

    /// The word in the config and in the settings' choice.
    pub fn word(self) -> &'static str {
        match self {
            Self::Obs => "obs",
            Self::Streamer => "streamer",
        }
    }

    pub fn from_word(word: &str) -> Self {
        match word {
            "streamer" => Self::Streamer,
            _ => Self::Obs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_words_are_those_of_the_config() {
        for app in [BroadcastApp::Obs, BroadcastApp::Streamer] {
            assert_eq!(serde_json::json!(app), app.word());
            assert_eq!(BroadcastApp::from_word(app.word()), app);
        }
    }

    #[test]
    fn no_text_for_streamer_names_obs() {
        let texts = |a: BroadcastApp| [a.name(), a.from_it(), a.in_it(), a.ended()];
        assert!(texts(BroadcastApp::Obs).iter().all(|t| t.contains("OBS")));
        for text in texts(BroadcastApp::Streamer) {
            assert!(text.contains("streamer") && !text.contains("OBS"), "{text}");
        }
    }
}

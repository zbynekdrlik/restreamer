//! Which application sends the program to restreamer (#488): the stream's OBS,
//! or streamer (zbynekdrlik/streamer), our own one that takes its place house
//! by house.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BroadcastApp {
    #[default]
    Obs,
    Streamer,
}

impl BroadcastApp {
    /// The application in a text for people: "OBS", "streamer".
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
}

/// `broadcast` in the config. The connection to OBS has a section of its own
/// (`obs`), which counts only while `app` is `obs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BroadcastConfig {
    #[serde(default)]
    pub app: BroadcastApp,
    /// Where streamer answers, without a path: `http://127.0.0.1:8785`.
    #[serde(default = "default_streamer_url")]
    pub streamer_url: String,
}

fn default_streamer_url() -> String {
    "http://127.0.0.1:8785".to_string()
}

impl Default for BroadcastConfig {
    fn default() -> Self {
        Self {
            app: BroadcastApp::default(),
            streamer_url: default_streamer_url(),
        }
    }
}

impl BroadcastConfig {
    /// The address must be one that the client can put its paths behind.
    /// Where the program comes from OBS nobody uses it.
    pub fn validate(&self) -> Result<(), String> {
        if self.app == BroadcastApp::Obs {
            return Ok(());
        }
        let wrong = |why: &str| Err(format!("broadcast.streamer_url {why}"));
        let Ok(url) = reqwest::Url::parse(&self.streamer_url) else {
            return wrong("is no address, expected http://<host>:<port>");
        };
        if url.scheme() != "http" {
            return wrong("must begin with http://");
        }
        if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
            return wrong("must be without a path, expected http://<host>:<port>");
        }
        // The page and the log show it.
        if !url.username().is_empty() || url.password().is_some() {
            return wrong("must be without a name and a password");
        }
        // It is used as it is written: no spaces, no capitals.
        let bare = |s: &str| s.strip_suffix('/').unwrap_or(s).to_string();
        let expected = bare(url.as_str());
        if bare(&self.streamer_url) != expected {
            return wrong(&format!("must be written as {expected}"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_config_from_before_goes_on_with_obs() {
        let old: BroadcastConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(old, BroadcastConfig::default());
        assert_eq!(old.app, BroadcastApp::Obs);
        assert_eq!(old.streamer_url, "http://127.0.0.1:8785");
    }

    #[test]
    fn the_application_is_a_word_in_the_config() {
        for (app, word) in [
            (BroadcastApp::Obs, "\"obs\""),
            (BroadcastApp::Streamer, "\"streamer\""),
        ] {
            assert_eq!(serde_json::to_string(&app).unwrap(), word);
            assert_eq!(serde_json::from_str::<BroadcastApp>(word).unwrap(), app);
        }
        assert!(serde_json::from_str::<BroadcastApp>("\"vmix\"").is_err());
    }

    #[test]
    fn the_names_for_people() {
        let words = |a: BroadcastApp| [a.name(), a.from_it(), a.in_it()];
        assert_eq!(words(BroadcastApp::Obs), ["OBS", "z OBS", "v OBS"]);
        assert_eq!(
            words(BroadcastApp::Streamer),
            ["streamer", "zo streamera", "v streameri"]
        );
    }

    #[test]
    fn only_an_address_without_a_path_is_taken() {
        let check = |url: &str| {
            BroadcastConfig {
                app: BroadcastApp::Streamer,
                streamer_url: url.into(),
            }
            .validate()
        };
        for good in ["http://127.0.0.1:8785", "http://dev1.lan:8785/"] {
            assert_eq!(check(good), Ok(()), "{good}");
        }
        for (bad, why) in [
            ("", "is no address"),
            ("127.0.0.1", "is no address"),
            ("https://127.0.0.1:8785", "must begin with http://"),
            ("ws://127.0.0.1:8785", "must begin with http://"),
            ("http://127.0.0.1:8785/api/v1", "must be without a path"),
            ("http://127.0.0.1:8785/?a=1", "must be without a path"),
            ("http://127.0.0.1:8785/#a", "must be without a path"),
            ("http://a@127.0.0.1:8785", "without a name and a password"),
            ("http://:b@127.0.0.1:8785", "without a name and a password"),
            (" http://dev1.lan:8785", "written as http://dev1.lan:8785"),
            ("HTTP://Dev1.lan:8785/", "written as http://dev1.lan:8785"),
            ("http://dev1.lan:8785//", "must be without a path"),
        ] {
            let said = check(bad).unwrap_err();
            assert!(said.contains(why), "{bad:?}: {said}");
            assert!(said.starts_with("broadcast.streamer_url "), "{said}");
        }
        let unused = BroadcastConfig {
            streamer_url: "".into(),
            ..Default::default()
        };
        assert_eq!(unused.validate(), Ok(()), "a house with OBS");
    }
}

//! #83: the grammar check of what our channels say on YouTube: the types the
//! check (rs-api `text_check`), its tables (`db::text_check`) and the panel
//! share.

use serde::{Deserialize, Serialize};

/// Where the check runs. Without a key it is switched off: only the box that
/// holds the sign-ins of the channels has one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextCheckConfig {
    /// The OpenRouter key.
    #[serde(default)]
    pub api_key: String,
}

/// The text a mistake stands in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Field {
    Title,
    Description,
}

/// One mistake: `wrong` as it stands in the text, `right` as it should.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mistake {
    pub field: Field,
    pub wrong: String,
    pub right: String,
}

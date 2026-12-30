//! What the panel of the grammar check says (#83). Pure functions of the
//! server's answer; `components/text_check_panel.rs` only draws them.

use crate::api::TextCheck;

/// `N text(y/ov)`.
fn texts(n: usize) -> String {
    let word = match n {
        1 => "text",
        2..=4 => "texty",
        _ => "textov",
    };
    format!("{n} {word}")
}

/// Why the check does not work, one line each.
pub fn problems(check: &TextCheck) -> Vec<String> {
    let mut lines = Vec::new();
    match check.problem.as_deref() {
        None => {}
        Some("key") => {
            lines.push("Nové texty sa nekontrolujú: kľúč služby OpenRouter neplatí.".into());
        }
        Some("credit") => {
            lines.push("Nové texty sa nekontrolujú: mesačný limit OpenRouter je vyčerpaný.".into());
        }
        Some(_) => {
            lines.push("Kontrola teraz neodpovedá, o 15 minút sa skúsi znova.".into());
        }
    }
    if !check.unread.is_empty() {
        lines.push(format!(
            "Z YouTube sa nedá prečítať: {}.",
            check.unread.join(", ")
        ));
    }
    lines
}

/// The quiet last line; `at` is the local time of the last check.
pub fn summary(check: &TextCheck, at: Option<&str>) -> String {
    let Some(at) = at else {
        return "Prvá kontrola ešte neprebehla.".into();
    };
    let complete = check.problem.is_none() && check.unread.is_empty();
    match check.checked {
        0 if complete => format!("Kontrola {at}: nič ohlásené ani naživo"),
        0 => format!("Posledná kontrola {at}"),
        n if complete && check.broadcasts.is_empty() => {
            format!("Bez chýb ({}, kontrola {at})", texts(n))
        }
        n => format!("Kontrola {at}: {}", texts(n)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::WrongText;

    fn checked(n: usize) -> TextCheck {
        TextCheck {
            enabled: true,
            checked: n,
            ..TextCheck::default()
        }
    }

    #[test]
    fn a_clean_check_says_how_much_was_read_and_when() {
        let line = |n| summary(&checked(n), Some("09:15"));
        assert_eq!(line(1), "Bez chýb (1 text, kontrola 09:15)");
        assert_eq!(line(2), "Bez chýb (2 texty, kontrola 09:15)");
        assert_eq!(line(4), "Bez chýb (4 texty, kontrola 09:15)");
        assert_eq!(line(5), "Bez chýb (5 textov, kontrola 09:15)");
        assert_eq!(line(0), "Kontrola 09:15: nič ohlásené ani naživo");
        assert_eq!(summary(&checked(0), None), "Prvá kontrola ešte neprebehla.");
        assert!(problems(&checked(1)).is_empty());
    }

    #[test]
    fn without_a_mistake_is_said_only_when_all_was_checked() {
        let wrong = WrongText {
            id: "b".into(),
            channel: "c".into(),
            title: "t".into(),
            live: false,
            mistakes: vec![],
        };
        let found = TextCheck {
            broadcasts: vec![wrong],
            ..checked(3)
        };
        let stopped = TextCheck {
            problem: Some("credit".into()),
            ..checked(3)
        };
        let unread = TextCheck {
            unread: vec!["A".into()],
            ..checked(3)
        };
        for check in [found, stopped, unread] {
            assert_eq!(summary(&check, Some("09:15")), "Kontrola 09:15: 3 texty");
        }
    }

    /// Nothing checked is not nothing announced.
    #[test]
    fn a_check_that_read_nothing_does_not_say_that_nothing_is_announced() {
        let stopped = TextCheck {
            problem: Some("key".into()),
            ..checked(0)
        };
        let unread = TextCheck {
            unread: vec!["A".into()],
            ..checked(0)
        };
        for check in [stopped, unread] {
            assert_eq!(summary(&check, Some("09:15")), "Posledná kontrola 09:15");
        }
    }

    #[test]
    fn each_problem_has_its_reason() {
        let of = |problem: &str| {
            problems(&TextCheck {
                problem: Some(problem.into()),
                unread: vec!["A".into(), "B".into()],
                ..checked(1)
            })
        };
        assert!(of("key")[0].contains("kľúč"));
        assert!(of("credit")[0].contains("limit"));
        assert!(of("service")[0].contains("neodpovedá"));
        assert_eq!(of("key")[1], "Z YouTube sa nedá prečítať: A, B.");
    }
}

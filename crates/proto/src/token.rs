//! The token that a client of a server presents: the command line, an agent, or a server that asks another.

use std::path::PathBuf;

use tonic::metadata::{Ascii, MetadataMap, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// The settings that name it. An agent keeps them from the processes it starts.
pub const TOKEN_VARIABLES: [&str; 2] = ["OSTRO_TOKEN_FILE", "OSTRO_TOKEN"];

/// Where the token comes from. It has no `Debug`, as it may hold the token.
#[derive(Clone, Default)]
pub enum OwnToken {
    /// No setting: nothing is presented.
    #[default]
    None,
    /// Read again whenever it is asked for, so that a token can be replaced while a program runs.
    File(PathBuf),
    Given(String),
}

impl OwnToken {
    /// By the settings, of which the file wins. An empty one is not set.
    pub fn from(variable: impl Fn(&str) -> Option<String>) -> Self {
        let [file, token] = TOKEN_VARIABLES.map(|name| variable(name).filter(|value| !value.is_empty()));
        match (file, token) {
            (Some(file), _) => Self::File(file.into()),
            (None, Some(token)) => Self::Given(token),
            (None, None) => Self::None,
        }
    }

    /// Whether nothing is set, so that nothing is presented.
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// What the next connection presents. An error names the setting and never its value: that may be the token even
    /// where a file's name belongs.
    pub fn bearer(&self) -> Result<Bearer, String> {
        let (name, token) = match self {
            Self::None => return Ok(Bearer(None)),
            Self::File(path) => {
                let token = std::fs::read_to_string(path).map_err(|error| format!("OSTRO_TOKEN_FILE: {error}"))?;
                ("OSTRO_TOKEN_FILE", token)
            }
            Self::Given(token) => ("OSTRO_TOKEN", token.clone()),
        };
        let token = token.trim();
        if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(format!("{name}: a token is one word of printable ASCII"));
        }
        let mut value: MetadataValue<Ascii> =
            format!("Bearer {token}").parse().map_err(|_| format!("{name}: it does not fit in a header"))?;
        // Kept out of what the transport prints of its headers, and out of its table of repeated ones.
        value.set_sensitive(true);
        Ok(Bearer(Some(value)))
    }
}

/// Puts the token, if there is one, on every request.
#[derive(Clone)]
pub struct Bearer(Option<MetadataValue<Ascii>>);

impl Bearer {
    pub fn sign(&self, metadata: &mut MetadataMap) {
        if let Some(value) = &self.0 {
            metadata.insert("authorization", value.clone());
        }
    }
}

impl Interceptor for Bearer {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        self.sign(request.metadata_mut());
        Ok(request)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn presented(own: &OwnToken) -> Result<Option<String>, String> {
        let mut metadata = MetadataMap::new();
        own.bearer()?.sign(&mut metadata);
        let value = metadata.get("authorization");
        assert!(value.is_none_or(MetadataValue::is_sensitive), "it could be logged");
        Ok(value.map(|value| value.to_str().unwrap().to_owned()))
    }

    fn of(file: Option<&str>, token: Option<&str>) -> OwnToken {
        OwnToken::from(|name| {
            let value = if name == "OSTRO_TOKEN_FILE" { file } else { token };
            value.map(str::to_owned)
        })
    }

    #[test]
    fn the_file_wins_and_is_read_again_and_nothing_is_presented_without_a_setting() {
        for (file, token) in [(None, None), (Some(""), Some(""))] {
            assert_eq!(presented(&of(file, token)), Ok(None));
        }
        assert_eq!(presented(&of(None, Some("given"))), Ok(Some("Bearer given".into())));

        let path = std::env::temp_dir().join(format!("ostro_own_token_{}", std::process::id()));
        let own = of(path.to_str(), Some("given"));
        // A file that is named and not there is an error: the other setting does not stand in for it.
        assert!(presented(&own).unwrap_err().starts_with("OSTRO_TOKEN_FILE: "));
        // The token where the file's name belongs, or with something in it that no token has.
        let secret = "0123456789abcdef".repeat(4);
        for (own, name) in
            [(of(Some(&secret), None), "OSTRO_TOKEN_FILE"), (of(None, Some(&format!("{secret} x"))), "OSTRO_TOKEN")]
        {
            let said = presented(&own).unwrap_err();
            assert!(said.starts_with(&format!("{name}: ")) && !said.contains(&secret), "{said}");
        }
        for token in ["first", "second"] {
            std::fs::write(&path, format!("  {token}\n")).unwrap();
            assert_eq!(presented(&own), Ok(Some(format!("Bearer {token}"))));
        }
        for wrong in ["", " \n", "two words", "two\nlines", "na\u{ef}ve"] {
            std::fs::write(&path, wrong).unwrap();
            let said = presented(&own).unwrap_err();
            assert!(said.ends_with("a token is one word of printable ASCII"), "{said}");
        }
        std::fs::remove_file(&path).unwrap();
    }
}

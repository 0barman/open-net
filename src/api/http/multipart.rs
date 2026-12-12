//! A small, transport-independent buffered `multipart/form-data` builder.
//!
//! The request worker still consumes `Bytes`, so this API intentionally reads
//! file parts before request admission.  Streaming and one-shot upload bodies
//! belong to the HTTP body work planned separately from these codecs.

use crate::api::error::{ErrorKind, ErrorStage, NetError};
use bytes::Bytes;
use http::HeaderValue;
use std::fmt;
use std::path::Path;

const BOUNDARY_BYTES: usize = 18;
const BINARY_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/octet-stream");

#[derive(Clone, Copy)]
enum FilenameEncoding {
    PathComponent,
    DisplayName,
}

impl FilenameEncoding {
    fn validate(self, value: &str) -> Result<(), NetError> {
        if value.is_empty()
            || value.chars().any(char::is_control)
            || value.contains('/')
            || (matches!(self, Self::PathComponent) && value.contains('\\'))
        {
            let reason = match self {
                Self::PathComponent => {
                    "multipart filename must be a single non-empty path component"
                }
                Self::DisplayName => "expected a non-empty display name without '/' or controls",
            };
            return Err(NetError::input("multipart.filename", reason));
        }
        Ok(())
    }

    /// Prepare the contents of the quoted `filename` parameter before storing the part.
    fn encode(self, value: String) -> Result<String, NetError> {
        self.validate(&value)?;
        if !value.contains('"') {
            return Ok(value);
        }
        let quote = match self {
            Self::PathComponent => "\\\"",
            Self::DisplayName => "%22",
        };
        Ok(value.replace('"', quote))
    }
}

#[derive(Clone)]
enum Part {
    Text {
        name: String,
        value: String,
    },
    Bytes {
        name: String,
        encoded_filename: Option<String>,
        content_type: HeaderValue,
        value: Bytes,
    },
}

/// A buffered multipart form whose wire representation is independent of
/// reqwest.  The boundary and all part values are owned by this value.
#[derive(Clone)]
pub struct Multipart {
    boundary: String,
    parts: Vec<Part>,
}

impl Default for Multipart {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Multipart {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts = self
            .parts
            .iter()
            .map(|part| match part {
                Part::Text { .. } => "text",
                Part::Bytes { .. } => "bytes",
            })
            .collect::<Vec<_>>();
        formatter
            .debug_struct("Multipart")
            .field("boundary_len", &self.boundary.len())
            .field("part_count", &self.parts.len())
            .field("part_kinds", &parts)
            .finish()
    }
}

impl Multipart {
    /// Create an empty multipart form with an SDK-generated boundary.
    pub fn new() -> Self {
        Self {
            boundary: make_boundary().unwrap_or_else(|_| "open-net-boundary-fallback".to_owned()),
            parts: Vec::new(),
        }
    }

    /// Add a UTF-8 text field.
    pub fn text(
        mut self,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, NetError> {
        let name = validate_token("multipart.name", name.into())?;
        self.parts.push(Part::Text {
            name,
            value: value.into(),
        });
        Ok(self)
    }

    /// Add a binary field without a filename.
    pub fn bytes(
        mut self,
        name: impl Into<String>,
        value: impl Into<Bytes>,
    ) -> Result<Self, NetError> {
        let name = validate_token("multipart.name", name.into())?;
        self.parts.push(Part::Bytes {
            name,
            encoded_filename: None,
            content_type: BINARY_CONTENT_TYPE,
            value: value.into(),
        });
        Ok(self)
    }

    /// Add an in-memory file field with a caller-provided filename.
    pub fn file_bytes(
        self,
        name: impl Into<String>,
        filename: impl Into<String>,
        value: impl Into<Bytes>,
    ) -> Result<Self, NetError> {
        self.add_file_bytes(name, filename, FilenameEncoding::PathComponent, None, value)
    }

    /// Add an in-memory file with an explicit part `Content-Type`, including its parameters.
    ///
    /// An invalid media type, a wildcard, or an invalid header value returns
    /// `InvalidInput` during construction. Use [`Self::file_bytes`] when the type is unknown.
    pub fn file_bytes_with_mime(
        self,
        name: impl Into<String>,
        filename: impl Into<String>,
        mime: &str,
        value: impl Into<Bytes>,
    ) -> Result<Self, NetError> {
        self.add_file_bytes(
            name,
            filename,
            FilenameEncoding::PathComponent,
            Some(mime),
            value,
        )
    }

    /// Add an in-memory file with a display name that can contain literal backslashes.
    ///
    /// `display_name` is metadata supplied by the caller. For the quoted `filename`
    /// parameter, the SDK preserves UTF-8 and backslashes and writes `"` as `%22`,
    /// following HTML form filename escaping for accepted characters. How a peer
    /// interprets these bytes depends on its multipart parser.
    ///
    /// Pass `Some(mime)` for a concrete part media type, optionally with parameters,
    /// or `None` for `application/octet-stream`. Use [`Self::file_bytes`] or
    /// [`Self::file_bytes_with_mime`] for a single-component filename.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` at `RequestBuild` if the field name or display name is
    /// empty or contains a control character, the display name contains `/`, or the
    /// supplied media type is invalid or has a wildcard in its type or subtype.
    ///
    /// # Examples
    ///
    /// ```
    /// use open_net::api::http::Multipart;
    ///
    /// let form = Multipart::new()
    ///     .text("key", "uploads/cover.png")?
    ///     .file_bytes_with_display_name("file", r"room\cover.png", Some("image/png"), "abc")?;
    /// # Ok::<(), open_net::api::error::NetError>(())
    /// ```
    pub fn file_bytes_with_display_name(
        self,
        name: impl Into<String>,
        display_name: impl Into<String>,
        mime: Option<&str>,
        value: impl Into<Bytes>,
    ) -> Result<Self, NetError> {
        self.add_file_bytes(
            name,
            display_name,
            FilenameEncoding::DisplayName,
            mime,
            value,
        )
    }

    fn add_file_bytes(
        mut self,
        name: impl Into<String>,
        filename: impl Into<String>,
        encoding: FilenameEncoding,
        mime: Option<&str>,
        value: impl Into<Bytes>,
    ) -> Result<Self, NetError> {
        let content_type = match mime {
            Some(mime) => file_content_type(mime).ok_or_else(|| {
                NetError::input("multipart.mime", "expected a concrete media type")
            })?,
            None => BINARY_CONTENT_TYPE,
        };
        let name = validate_token("multipart.name", name.into())?;
        let encoded_filename = encoding.encode(filename.into())?;
        self.parts.push(Part::Bytes {
            name,
            encoded_filename: Some(encoded_filename),
            content_type,
            value: value.into(),
        });
        Ok(self)
    }

    /// Read a file and add it as a replayable buffered file field.
    pub fn file(self, name: impl Into<String>, path: impl AsRef<Path>) -> Result<Self, NetError> {
        let path = path.as_ref();
        let filename = path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| NetError::input("multipart.filename", "file path has no filename"))?;
        FilenameEncoding::PathComponent.validate(filename)?;
        let value = std::fs::read(path).map_err(|error| {
            NetError::with_source(ErrorKind::Io, error).with_stage(ErrorStage::RequestBuild)
        })?;
        self.file_bytes(name, filename, Bytes::from(value))
    }

    /// Encode this form into a replayable body and its SDK-owned content type.
    pub(crate) fn encode(self) -> Result<(Bytes, HeaderValue), NetError> {
        let mut boundary = self.boundary;
        let mut attempts = 0;
        while self_contains_boundary(&self.parts, &boundary) && attempts < 8 {
            boundary = make_boundary().map_err(|error| {
                NetError::with_source(ErrorKind::Io, error).with_stage(ErrorStage::RequestBuild)
            })?;
            attempts += 1;
        }
        if self_contains_boundary(&self.parts, &boundary) {
            return Err(NetError::input(
                "multipart.boundary",
                "multipart boundary collides with a part",
            ));
        }

        let mut body = Vec::new();
        for part in self.parts {
            body.extend_from_slice(b"--");
            body.extend_from_slice(boundary.as_bytes());
            body.extend_from_slice(b"\r\n");
            match part {
                Part::Text { name, value } => {
                    write_disposition(&mut body, &name, None)?;
                    body.extend_from_slice(b"Content-Type: text/plain; charset=utf-8\r\n\r\n");
                    body.extend_from_slice(value.as_bytes());
                }
                Part::Bytes {
                    name,
                    encoded_filename,
                    content_type,
                    value,
                } => {
                    write_disposition(&mut body, &name, encoded_filename.as_deref())?;
                    body.extend_from_slice(b"Content-Type: ");
                    body.extend_from_slice(content_type.as_bytes());
                    body.extend_from_slice(b"\r\n\r\n");
                    body.extend_from_slice(value.as_ref());
                }
            }
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(b"--");
        body.extend_from_slice(boundary.as_bytes());
        body.extend_from_slice(b"--\r\n");

        let content_type = HeaderValue::from_str(&format!(
            "multipart/form-data; boundary={boundary}"
        ))
        .map_err(|_| NetError::input("multipart.content-type", "invalid generated boundary"))?;
        Ok((Bytes::from(body), content_type))
    }
}

// RFC 9110 §§5.6 and 8.3.1. Parse the borrowed input before allocating the
// header. HeaderValue also rejects forbidden controls inside quoted values.
fn file_content_type(mime: &str) -> Option<HeaderValue> {
    let mime = mime.trim_matches([' ', '\t']);
    let (ty, rest) = take_http_token(mime)?;
    let (subtype, mut rest) = take_http_token(rest.strip_prefix('/')?)?;
    if ty.contains('*') || subtype.contains('*') {
        return None;
    }
    while !rest.is_empty() {
        rest = rest
            .trim_start_matches([' ', '\t'])
            .strip_prefix(';')?
            .trim_start_matches([' ', '\t']);
        if rest.is_empty() || rest.starts_with(';') {
            continue;
        }
        let (_, after_name) = take_http_token(rest)?;
        let value = after_name.strip_prefix('=')?;
        rest = if let Some(quoted) = value.strip_prefix('"') {
            after_quoted_value(quoted)?
        } else {
            take_http_token(value)?.1
        };
    }
    HeaderValue::from_str(mime).ok()
}

fn take_http_token(input: &str) -> Option<(&str, &str)> {
    let rest = input
        .trim_start_matches(|c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c));
    let len = input.len() - rest.len();
    if len == 0 {
        return None;
    }
    input.split_at_checked(len)
}

fn after_quoted_value(input: &str) -> Option<&str> {
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => return Some(chars.as_str()),
            '\\' => {
                chars.next()?;
            }
            _ => {}
        }
    }
    None
}

fn validate_token(field: &'static str, value: String) -> Result<String, NetError> {
    if value.is_empty() || value.chars().any(|character| character.is_control()) {
        return Err(NetError::input(
            field,
            "multipart field name must not be empty or contain control characters",
        ));
    }
    Ok(value)
}

fn write_disposition(
    body: &mut Vec<u8>,
    name: &str,
    encoded_filename: Option<&str>,
) -> Result<(), NetError> {
    body.extend_from_slice(b"Content-Disposition: form-data; name=\"");
    write_quoted(body, name)?;
    body.extend_from_slice(b"\"");
    if let Some(encoded_filename) = encoded_filename {
        body.extend_from_slice(b"; filename=\"");
        body.extend_from_slice(encoded_filename.as_bytes());
        body.extend_from_slice(b"\"");
    }
    body.extend_from_slice(b"\r\n");
    Ok(())
}

fn write_quoted(body: &mut Vec<u8>, value: &str) -> Result<(), NetError> {
    for character in value.chars() {
        if character == '\r' || character == '\n' || character == '\0' || character.is_control() {
            return Err(NetError::input(
                "multipart.header",
                "multipart header value contains a control character",
            ));
        }
        match character {
            '\\' | '"' => body.push(b'\\'),
            _ => {}
        }
        let mut encoded = [0_u8; 4];
        body.extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
    }
    Ok(())
}

fn self_contains_boundary(parts: &[Part], boundary: &str) -> bool {
    let marker = boundary.as_bytes();
    parts.iter().any(|part| match part {
        Part::Text { name, value } => {
            name.as_bytes()
                .windows(marker.len())
                .any(|window| window == marker)
                || value
                    .as_bytes()
                    .windows(marker.len())
                    .any(|window| window == marker)
        }
        Part::Bytes {
            name,
            encoded_filename,
            content_type,
            value,
        } => {
            name.as_bytes()
                .windows(marker.len())
                .any(|window| window == marker)
                || encoded_filename.as_ref().is_some_and(|filename| {
                    filename
                        .as_bytes()
                        .windows(marker.len())
                        .any(|window| window == marker)
                })
                || content_type
                    .as_bytes()
                    .windows(marker.len())
                    .any(|window| window == marker)
                || value
                    .as_ref()
                    .windows(marker.len())
                    .any(|window| window == marker)
        }
    })
}

fn make_boundary() -> Result<String, getrandom::Error> {
    let mut bytes = [0_u8; BOUNDARY_BYTES];
    getrandom::fill(&mut bytes)?;
    let mut boundary = String::with_capacity(2 + BOUNDARY_BYTES * 2);
    boundary.push_str("open-net-");
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut boundary, "{byte:02x}");
    }
    Ok(boundary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_builders_match_the_complete_wire_format() -> Result<(), crate::BoxError> {
        let disk_file = Path::new(env!("CARGO_MANIFEST_DIR")).join("rust-toolchain.toml");
        let mut form = Multipart::new()
            .text(r#"title"\name"#, "中文")?
            .bytes("empty", Bytes::new())?
            .file_bytes("upload", "相\"片.bin", Bytes::from_static(b"\x00\xff"))?
            .file("disk", &disk_file)?;
        form.boundary = "qa-legacy".into();
        let (body, content_type) = form.encode()?;
        let mut expected = concat!(
            "--qa-legacy\r\n",
            r#"Content-Disposition: form-data; name="title\"\\name""#,
            "\r\n",
            "Content-Type: text/plain; charset=utf-8\r\n\r\n中文\r\n",
            "--qa-legacy\r\nContent-Disposition: form-data; name=\"empty\"\r\n",
            "Content-Type: application/octet-stream\r\n\r\n\r\n",
            "--qa-legacy\r\n",
            r#"Content-Disposition: form-data; name="upload"; filename="相\"片.bin""#,
            "\r\n",
            "Content-Type: application/octet-stream\r\n\r\n",
        )
        .as_bytes()
        .to_vec();
        expected.extend_from_slice(b"\x00\xff\r\n--qa-legacy\r\n");
        expected.extend_from_slice(
            b"Content-Disposition: form-data; name=\"disk\"; filename=\"rust-toolchain.toml\"\r\n\
              Content-Type: application/octet-stream\r\n\r\n",
        );
        expected.extend_from_slice(&std::fs::read(disk_file)?);
        expected.extend_from_slice(b"\r\n--qa-legacy--\r\n");
        if content_type != "multipart/form-data; boundary=qa-legacy" || body.as_ref() != expected {
            return Err("legacy multipart body or outer content type changed".into());
        }
        Ok(())
    }

    #[test]
    fn display_filename_preserves_literal_bytes_and_escapes_only_quotes(
    ) -> Result<(), crate::BoxError> {
        let mime = "text/plain; charset=utf-8";
        let mut form = Multipart::new().file_bytes_with_display_name(
            r#"field"\name"#,
            r#"照\\片%5C"尾\"#,
            Some(mime),
            Bytes::from_static(&[0, 255]),
        )?;
        form.boundary = "display-name-test".into();
        let (body, _) = form.encode()?;
        let mut expected = concat!(
            "--display-name-test\r\n",
            r#"Content-Disposition: form-data; name="field\"\\name"; filename="照\\片%5C%22尾\""#,
            "\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n",
        )
        .as_bytes()
        .to_vec();
        expected.extend_from_slice(b"\x00\xff\r\n--display-name-test--\r\n");
        if body.as_ref() != expected {
            return Err("display filename or binary file part changed on the wire".into());
        }
        Ok(())
    }

    #[test]
    fn legacy_builders_keep_input_error_details() -> Result<(), crate::BoxError> {
        for (result, field) in [
            (Multipart::new().text("bad\r\n", "x"), "multipart.name"),
            (Multipart::new().bytes("", Bytes::new()), "multipart.name"),
            (
                Multipart::new().file_bytes("", "/", Bytes::new()),
                "multipart.name",
            ),
            (
                Multipart::new().file_bytes("ok", "/", Bytes::new()),
                "multipart.filename",
            ),
            (
                Multipart::new().file_bytes("file", r"room\cover.png", "abc"),
                "multipart.filename",
            ),
            (
                Multipart::new().file_bytes_with_mime(
                    "file",
                    r"room\cover.png",
                    "image/png",
                    "abc",
                ),
                "multipart.filename",
            ),
            (
                Multipart::new().file("ok", Path::new("")),
                "multipart.filename",
            ),
            #[cfg(unix)]
            (
                Multipart::new().file("file", Path::new(r"room\cover.png")),
                "multipart.filename",
            ),
        ] {
            match result {
                Err(error)
                    if error.kind() == ErrorKind::InvalidInput
                        && error.context().stage == Some(ErrorStage::RequestBuild)
                        && error.config_error().map(|error| error.field()) == Some(field) => {}
                other => {
                    return Err(format!("unexpected legacy error for {field}: {other:?}").into())
                }
            }
        }
        Ok(())
    }

    #[test]
    fn file_mime_is_local_to_its_part_and_preserves_parameters() -> Result<(), crate::BoxError> {
        let mime = r#"application/vnd.test+json; profile="Mixed; A\"B"; tag="*""#;
        let (body, _) = Multipart::new()
            .file_bytes_with_mime("custom", "test.json", mime, "{}")?
            .file_bytes("legacy", "test.bin", "legacy bytes")?
            .bytes("plain", "plain bytes")?
            .encode()?;
        let body = std::str::from_utf8(&body)?;
        let custom = format!("filename=\"test.json\"\r\nContent-Type: {mime}\r\n\r\n{{}}\r\n");
        for expected in [
            custom.as_str(),
            "filename=\"test.bin\"\r\nContent-Type: application/octet-stream\r\n\r\nlegacy bytes\r\n",
            "name=\"plain\"\r\nContent-Type: application/octet-stream\r\n\r\nplain bytes\r\n",
        ] {
            if !body.contains(expected) {
                return Err(format!("missing encoded file or binary field: {expected}").into());
            }
        }
        Ok(())
    }

    #[test]
    fn invalid_file_mime_fails_during_construction() -> Result<(), crate::BoxError> {
        for mime in [
            "",
            "image",
            "image/",
            "/png",
            "image/*",
            "*/*",
            "application/*+json",
            "text/plain; charset=",
            "text/plain; =value",
            "text/plain; charset =value",
            "text/plain; charset= value",
            "text/plain; charset=value extra",
            "text/plain; profile=\"value\"extra",
            "text/plain; charset=\"unterminated",
            "text/plain; profile=\"trailing escape\\",
            "text/plain; profile=\"control\x7f\"",
            "image/png\r\nX-Header: forged",
            "text/plain; label=\"value\\\r\nforged\"",
        ] {
            match Multipart::new().file_bytes_with_mime("file", "photo.png", mime, Bytes::new()) {
                Err(error)
                    if error.kind() == ErrorKind::InvalidInput
                        && error.context().stage == Some(ErrorStage::RequestBuild) => {}
                other => return Err(format!("unexpected result for {mime:?}: {other:?}").into()),
            }
        }
        Ok(())
    }

    #[test]
    fn preserves_valid_http_parameters() -> Result<(), crate::BoxError> {
        for mime in [
            "text/plain; profile=a~b",
            "text/plain; profile=!#$%&'*+-.^_`|~",
            "text/plain;;charset=utf-8",
            "text/plain \t; ;\t flag=\"\" ;",
            "text/plain; profile=\" \té;\\\"\\\\\"",
        ] {
            let (body, _) = Multipart::new()
                .file_bytes_with_mime("file", "test.txt", mime, Bytes::new())?
                .encode()?;
            if !std::str::from_utf8(&body)?.contains(&format!("Content-Type: {mime}\r\n")) {
                return Err(format!("media type parameters were changed: {mime:?}").into());
            }
        }
        Ok(())
    }

    #[test]
    fn file_mime_parameters_participate_in_boundary_selection() -> Result<(), crate::BoxError> {
        let mut form = Multipart::new().file_bytes_with_mime(
            "file",
            "image.png",
            "image/png; profile=fixed-boundary",
            Bytes::new(),
        )?;
        form.boundary = "fixed-boundary".into();
        let (_, content_type) = form.encode()?;
        if content_type == "multipart/form-data; boundary=fixed-boundary" {
            return Err("a boundary colliding with a file media type was reused".into());
        }
        Ok(())
    }

    #[test]
    fn encodes_text_binary_and_file_parts_without_leaking_debug_values() {
        let form = Multipart::new()
            .text("message", "中文")
            .unwrap()
            .file_bytes("asset", "demo.bin", Bytes::from_static(&[0, 1, 255]))
            .unwrap();
        let debug = format!("{form:?}");
        assert!(!debug.contains("中文") && !debug.contains("demo.bin"));
        let (body, content_type) = form.encode().unwrap();
        assert!(content_type
            .to_str()
            .unwrap()
            .starts_with("multipart/form-data; boundary="));
        assert!(body
            .windows("Content-Disposition".len())
            .any(|window| window == b"Content-Disposition"));
        assert!(body.windows(3).any(|window| window == [0, 1, 255]));
        assert!(body
            .windows("中文".len())
            .any(|window| window == "中文".as_bytes()));
    }

    #[test]
    fn rejects_header_injection() {
        let result = Multipart::new().text("bad\r\nname", "value");
        assert!(result.is_err());
    }

    #[test]
    fn accepts_empty_parts_and_rejects_invalid_names_and_filenames() {
        let form = Multipart::new()
            .text("empty-text", "")
            .unwrap()
            .bytes("empty-bytes", Bytes::new())
            .unwrap();
        let (body, _) = form.encode().unwrap();
        assert!(body
            .windows(b"name=\"empty-text\"".len())
            .any(|window| { window == b"name=\"empty-text\"" }));
        assert!(body
            .windows(b"name=\"empty-bytes\"".len())
            .any(|window| { window == b"name=\"empty-bytes\"" }));

        assert!(Multipart::new().text("", "value").is_err());
        assert!(Multipart::new().bytes("bad\0name", Bytes::new()).is_err());
        assert!(Multipart::new()
            .file_bytes("asset", "nested/path.bin", Bytes::new())
            .is_err());
        assert!(Multipart::new()
            .file_bytes("asset", "nested\\path.bin", Bytes::new())
            .is_err());
        assert!(Multipart::new()
            .file_bytes("asset", "bad\nname.bin", Bytes::new())
            .is_err());
    }

    #[test]
    fn missing_files_return_io_errors_and_large_buffered_parts_are_replayable() {
        let missing_path = std::env::temp_dir().join(format!(
            "open-net-missing-{}-{}-asset.bin",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let missing = Multipart::new().file("asset", &missing_path);
        let error = missing.expect_err("missing file must fail during construction");
        assert_eq!(error.kind(), crate::api::error::ErrorKind::Io);
        assert_eq!(error.io_kind(), Some(std::io::ErrorKind::NotFound));

        let value = Bytes::from(vec![0xA5; 1024 * 1024]);
        let (body, _) = Multipart::new()
            .bytes("large", value.clone())
            .unwrap()
            .encode()
            .unwrap();
        assert!(body.len() >= value.len());
        assert!(body
            .windows(value.len())
            .any(|window| window == value.as_ref()));
    }

    #[test]
    fn regenerates_a_boundary_when_the_initial_boundary_is_in_a_part() {
        let form = Multipart {
            boundary: "fixed-boundary".to_owned(),
            parts: vec![Part::Text {
                name: "field".to_owned(),
                value: "contains fixed-boundary".to_owned(),
            }],
        };
        let (body, content_type) = form.encode().unwrap();
        let content_type = content_type.to_str().unwrap();
        assert!(!content_type.ends_with("fixed-boundary"));
        assert!(body
            .windows(b"contains fixed-boundary".len())
            .any(|window| { window == b"contains fixed-boundary" }));
    }
}

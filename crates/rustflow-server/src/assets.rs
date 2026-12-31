//! Static UI and API documentation only. API responses and streams bypass this handler.
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};

struct Representation {
    bytes: &'static [u8],
    etag: &'static str,
}

struct Asset {
    route: &'static str,
    content_type: &'static str,
    identity: Representation,
    gzip: Representation,
}

static ASSETS: &[Asset] = include!(concat!(env!("OUT_DIR"), "/assets.rs"));

pub(crate) async fn serve(uri: Uri, headers: HeaderMap) -> Response {
    let Some(asset) = ASSETS.iter().find(|asset| asset.route == uri.path()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(compressed) = prefer_gzip(&headers) else {
        return (
            StatusCode::NOT_ACCEPTABLE,
            [(header::VARY, "Accept-Encoding")],
        )
            .into_response();
    };
    let repr = if compressed {
        &asset.gzip
    } else {
        &asset.identity
    };
    if headers.contains_key(header::IF_MATCH)
        && !matches_tag(&headers, header::IF_MATCH, repr.etag, false)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    let mut response = if matches_tag(&headers, header::IF_NONE_MATCH, repr.etag, true) {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        let mut response = repr.bytes.into_response();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(asset.content_type),
        );
        if compressed {
            headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        }
        response
    };
    let headers = response.headers_mut();
    headers.insert(header::ETAG, HeaderValue::from_static(repr.etag));
    let cache_control = if asset.route.starts_with("/assets/chunk-") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    response
}

fn matches_tag(headers: &HeaderMap, name: header::HeaderName, etag: &str, weak: bool) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|line| {
            line.trim() == "*"
                || line
                    .split(',')
                    .map(str::trim)
                    .any(|tag| tag == etag || (weak && tag.strip_prefix("W/") == Some(etag)))
        })
}

// RFC 9110 §12.5.3. For clients with no preference use identity. An unlisted
// identity is a fallback unless explicitly disallowed by a zero wildcard.
fn prefer_gzip(headers: &HeaderMap) -> Option<bool> {
    let (mut gzip, mut identity, mut wildcard) = (None, None, None);
    for line in headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
    {
        for entry in line.split(',').map(str::trim) {
            let (coding, weight) = match entry.split_once(';') {
                Some((coding, param)) => (coding.trim(), quality(param).unwrap_or(0)),
                None => (entry, 1000),
            };
            if coding.eq_ignore_ascii_case("gzip") || coding.eq_ignore_ascii_case("x-gzip") {
                gzip = Some(weight);
            } else if coding.eq_ignore_ascii_case("identity") {
                identity = Some(weight);
            } else if coding == "*" {
                wildcard = Some(weight);
            }
        }
    }
    let gzip = gzip.or(wildcard).unwrap_or(0);
    if gzip > 0 && gzip >= identity.unwrap_or(0) {
        Some(true)
    } else if identity.or(wildcard) == Some(0) {
        None
    } else {
        Some(false)
    }
}

// RFC 9110 §12.4.2: qvalues in thousandths. Never enable a malformed coding.
fn quality(param: &str) -> Option<u16> {
    let (name, value) = param.trim().split_once('=')?;
    if !name.eq_ignore_ascii_case("q") {
        return None;
    }
    let (whole, digits) = value.split_once('.').unwrap_or((value, ""));
    if digits.len() > 3 || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    match whole {
        "1" if digits.bytes().all(|c| c == b'0') => Some(1000),
        "0" if digits.is_empty() => Some(0),
        "0" => Some(digits.parse::<u16>().ok()? * 10u16.pow(3 - digits.len() as u32)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn every_precompressed_file_matches_the_original() {
        for asset in ASSETS {
            let mut decoded = Vec::new();
            flate2::read::GzDecoder::new(asset.gzip.bytes)
                .read_to_end(&mut decoded)
                .unwrap();
            assert!(decoded == asset.identity.bytes, "{}", asset.route);
            assert_ne!(asset.identity.etag, asset.gzip.etag);
        }
    }

    #[test]
    fn encoding_weights_respect_specific_preferences_and_exclusions() {
        assert_eq!(prefer_gzip(&HeaderMap::new()), Some(false));
        for (value, expected) in [
            ("", Some(false)),
            ("deflate, br", Some(false)),
            ("GZip, br", Some(true)),
            ("x-gzip", Some(true)),
            ("gzip;Q=0.001", Some(true)),
            ("gzip; q=0.1, identity;q=0.11", Some(false)),
            ("identity;q=0.1, gzip;q=0.10", Some(true)),
            ("gzip;q=1.001", Some(false)),
            ("gzip;q=bogus", Some(false)),
            ("*", Some(true)),
            ("*;q=0, gzip;q=1.000", Some(true)),
            ("identity, *;q=0", Some(false)),
            ("gzip;q=0.000, *;q=1", Some(false)),
            ("identity;q=0, br", None),
            ("gzip;q=0, identity;q=0", None),
            ("*;q=0", None),
        ] {
            let mut headers = HeaderMap::new();
            headers.append(header::ACCEPT_ENCODING, HeaderValue::from_static("br"));
            headers.append(header::ACCEPT_ENCODING, HeaderValue::from_static(value));
            assert_eq!(prefer_gzip(&headers), expected, "{value}");
        }
    }
}

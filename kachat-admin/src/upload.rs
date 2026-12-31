//! Passes a large upload (a chat backup, up to 1 GiB) on to the chat indexer chunk by chunk,
//! so the admin never holds the whole file in memory.
//!
//! reqwest can only send a streamed body with its `stream` feature, which this workspace does not
//! build (it would add crates to the lockfile). The target is the chat indexer next to us over
//! plain HTTP, so this speaks just enough HTTP/1.1 for one POST: the head, the body as it
//! arrives, and the answer read back with `Connection: close`.

use axum::body::{Body, HttpBody};
use axum::http::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The most of the chat indexer's answer kept (it is a short status text).
const MAX_ANSWER: u64 = 4 * 1024 * 1024;

/// The chat indexer's answer.
#[derive(Debug, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    pub body: String,
}

/// Where an `http://` URL points: (host to connect to, `Host` header, path and query).
fn target(url: &str) -> Result<(String, u16, String, String), String> {
    let u = reqwest::Url::parse(url).map_err(|e| format!("bad chat indexer URL {url}: {e}"))?;
    if u.scheme() != "http" {
        return Err(format!("not an http:// URL: {url}"));
    }
    let host = u.host_str().ok_or_else(|| format!("no host in {url}"))?.to_string();
    let port = u.port_or_known_default().unwrap_or(80);
    let host_header = match u.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.clone(),
    };
    let mut path = u.path().to_string();
    if let Some(q) = u.query() {
        path.push('?');
        path.push_str(q);
    }
    // An IPv6 host is bracketed in the URL and the Host header, not in the socket address.
    let connect = host.trim_start_matches('[').trim_end_matches(']').to_string();
    Ok((connect, port, host_header, path))
}

/// The request head. Header values come from our own config; one with a line break would
/// smuggle headers, so it is refused.
fn head(host: &str, path: &str, headers: &[(&str, String)], content_length: Option<u64>) -> Result<String, String> {
    let mut h = format!(
        "POST {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\n"
    );
    match content_length {
        Some(n) => h.push_str(&format!("Content-Length: {n}\r\n")),
        None => h.push_str("Transfer-Encoding: chunked\r\n"),
    }
    for (name, value) in headers {
        if value.contains(['\r', '\n']) || name.contains(['\r', '\n', ':']) {
            return Err(format!("header {name} has a line break"));
        }
        h.push_str(&format!("{name}: {value}\r\n"));
    }
    h.push_str("\r\n");
    Ok(h)
}

/// POST `body` to `url` (http only), streaming it. `content_length` is the upload's own (sent
/// on as is); without one the body goes chunked. More than `limit` bytes is refused with 413.
pub async fn post_streamed(
    url: &str,
    headers: &[(&str, String)],
    content_length: Option<u64>,
    mut body: Body,
    limit: u64,
) -> Result<Answer, (StatusCode, String)> {
    let bad_gateway = |e: String| (StatusCode::BAD_GATEWAY, e);
    if content_length.is_some_and(|n| n > limit) {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, format!("the file is larger than {limit} bytes")));
    }
    let (connect, port, host, path) = target(url).map_err(bad_gateway)?;
    let head = head(&host, &path, headers, content_length).map_err(bad_gateway)?;
    let mut stream = tokio::net::TcpStream::connect((connect.as_str(), port))
        .await
        .map_err(|e| bad_gateway(format!("import failed: {e}")))?;

    // Send. A write error may just mean the chat indexer answered early (a refusal) and
    // closed: its answer is still read below and wins over the write error.
    let sent: Result<(), (StatusCode, String)> = async {
        stream.write_all(head.as_bytes()).await.map_err(|e| bad_gateway(format!("import failed: {e}")))?;
        let chunked = content_length.is_none();
        let mut total: u64 = 0;
        while let Some(frame) = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await {
            let frame = frame.map_err(|e| (StatusCode::BAD_REQUEST, format!("reading the upload failed: {e}")))?;
            let Ok(data) = frame.into_data() else { continue }; // trailers
            if data.is_empty() {
                continue;
            }
            total += data.len() as u64;
            if total > limit {
                return Err((StatusCode::PAYLOAD_TOO_LARGE, format!("the file is larger than {limit} bytes")));
            }
            let w = async {
                if chunked {
                    stream.write_all(format!("{:x}\r\n", data.len()).as_bytes()).await?;
                    stream.write_all(&data).await?;
                    stream.write_all(b"\r\n").await
                } else {
                    stream.write_all(&data).await
                }
            };
            w.await.map_err(|e| bad_gateway(format!("import failed: {e}")))?;
        }
        if chunked {
            stream.write_all(b"0\r\n\r\n").await.map_err(|e| bad_gateway(format!("import failed: {e}")))?;
        }
        stream.flush().await.map_err(|e| bad_gateway(format!("import failed: {e}")))
    }
    .await;

    let mut raw = Vec::new();
    let read = (&mut stream).take(MAX_ANSWER).read_to_end(&mut raw).await;
    match (parse_answer(&raw), sent) {
        // A refusal for an upload that was too large or unreadable on our side stays ours.
        (_, Err(e)) if e.0 != StatusCode::BAD_GATEWAY => Err(e),
        (Some(answer), _) => Ok(answer),
        (None, Err(e)) => Err(e),
        (None, Ok(())) => Err(bad_gateway(match read {
            Err(e) => format!("import failed: {e}"),
            Ok(_) => "import failed: the chat indexer sent no answer".into(),
        })),
    }
}

/// An HTTP/1.1 answer: status and body (length-delimited, chunked, or to the end).
fn parse_answer(raw: &[u8]) -> Option<Answer> {
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&raw[..end]).ok()?;
    let mut lines = head.split("\r\n");
    let status: u16 = lines.next()?.split_whitespace().nth(1)?.parse().ok()?;
    let mut chunked = false;
    let mut length: Option<usize> = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else { continue };
        let (name, value) = (name.trim().to_ascii_lowercase(), value.trim());
        if name == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        } else if name == "content-length" {
            length = value.parse().ok();
        }
    }
    let rest = &raw[end + 4..];
    let body = if chunked {
        dechunk(rest)?
    } else {
        match length {
            Some(n) => rest.get(..n)?.to_vec(),
            None => rest.to_vec(),
        }
    };
    Some(Answer { status, body: String::from_utf8_lossy(&body).into_owned() })
}

/// A chunked body decoded (chunk extensions and trailers ignored).
fn dechunk(mut rest: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = rest.windows(2).position(|w| w == b"\r\n")?;
        let size_text = std::str::from_utf8(&rest[..line_end]).ok()?;
        let size = usize::from_str_radix(size_text.split(';').next()?.trim(), 16).ok()?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            return Some(out);
        }
        out.extend_from_slice(rest.get(..size)?);
        rest = rest.get(size + 2..)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets_and_heads() {
        assert_eq!(
            target("http://127.0.0.1:8600/import-file").unwrap(),
            ("127.0.0.1".into(), 8600, "127.0.0.1:8600".into(), "/import-file".into())
        );
        assert_eq!(target("http://[::1]/x?a=1").unwrap(), ("::1".into(), 80, "[::1]".into(), "/x?a=1".into()));
        assert!(target("https://example.com/import-file").is_err(), "plain http only");
        let h = head("h:1", "/p", &[("x-internal-secret", "s".into())], Some(5)).unwrap();
        assert!(h.starts_with("POST /p HTTP/1.1\r\nHost: h:1\r\n"));
        assert!(h.contains("Content-Length: 5\r\n") && h.contains("x-internal-secret: s\r\n") && h.ends_with("\r\n\r\n"));
        assert!(head("h", "/p", &[], None).unwrap().contains("Transfer-Encoding: chunked\r\n"));
        assert!(head("h", "/p", &[("x", "a\r\nEvil: 1".into())], None).is_err(), "no header smuggling");
    }

    #[test]
    fn answers_parse() {
        let a = parse_answer(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello trailing").unwrap();
        assert_eq!(a, Answer { status: 200, body: "hello".into() });
        let a = parse_answer(b"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nno s\r\n6;x=y\r\necret!\r\n0\r\n\r\n").unwrap();
        assert_eq!(a, Answer { status: 401, body: "no secret!".into() });
        assert_eq!(parse_answer(b"HTTP/1.1 500 X\r\n\r\nto the end").unwrap().body, "to the end");
        assert_eq!(parse_answer(b"garbage"), None);
    }

    /// A round trip through a one-shot local server: the body arrives whole, chunked when the
    /// length is unknown, and the answer comes back.
    #[tokio::test]
    async fn streams_to_a_local_server() {
        for content_length in [Some(11u64), None] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/import-file", listener.local_addr().unwrap());
            let request_end: &[u8] = if content_length.is_some() { b"hello world" } else { b"0\r\n\r\n" };
            let server = tokio::spawn(async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let mut got = Vec::new();
                let mut buf = [0u8; 1024];
                // Read until the request is complete (length known, or the chunked terminator).
                loop {
                    let n = s.read(&mut buf).await.unwrap();
                    got.extend_from_slice(&buf[..n]);
                    if n == 0 || got.ends_with(request_end) {
                        break;
                    }
                }
                s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok").await.unwrap();
                String::from_utf8(got).unwrap()
            });
            let body = Body::from("hello world");
            let answer = post_streamed(&url, &[("x-internal-secret", "s".into())], content_length, body, 100).await.unwrap();
            assert_eq!(answer, Answer { status: 200, body: "ok".into() });
            let request = server.await.unwrap();
            assert!(request.contains("x-internal-secret: s\r\n"));
            match content_length {
                Some(_) => assert!(request.ends_with("\r\n\r\nhello world")),
                None => assert!(request.ends_with("\r\n\r\nb\r\nhello world\r\n0\r\n\r\n")),
            }
        }
    }

    #[tokio::test]
    async fn too_large_is_refused() {
        let e = post_streamed("http://127.0.0.1:9/x", &[], Some(101), Body::from("x"), 100).await.unwrap_err();
        assert_eq!(e.0, StatusCode::PAYLOAD_TOO_LARGE);
    }
}

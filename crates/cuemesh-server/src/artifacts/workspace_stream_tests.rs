use super::*;
use axum::body::to_bytes;
use futures_util::StreamExt;
use std::io::Write;

fn range_header(spec: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(header::RANGE, spec.parse().unwrap());
    headers
}

#[tokio::test]
async fn long_workspace_response_is_complete_and_backpressured() {
    let mut media = tempfile::NamedTempFile::new().unwrap();
    let len = 64 * 1024 * 1024 + 17;
    media.as_file_mut().set_len(len).unwrap();
    media.seek(SeekFrom::End(-4)).unwrap();
    media.write_all(b"tail").unwrap();
    for (request, status, wanted) in [
        (HeaderMap::new(), StatusCode::OK, len),
        (
            range_header("bytes=4194304-"),
            StatusCode::PARTIAL_CONTENT,
            len - 4194304,
        ),
    ] {
        let response = stream_file_with_range(media.path(), "video/mp4", &request);
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()[header::ACCEPT_RANGES], "bytes");
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            wanted.to_string()
        );
        assert_eq!(
            response.headers()[header::X_CONTENT_TYPE_OPTIONS],
            "nosniff"
        );
        let mut stream = response.into_body().into_data_stream();
        let mut received = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            assert!(chunk.len() <= 128 * 1024);
            received += chunk.len() as u64;
            if received == wanted {
                assert!(chunk.ends_with(b"tail"));
            }
        }
        assert_eq!(received, wanted);
    }
}

#[tokio::test]
async fn scrubbing_and_suffixes_return_exact_bytes_and_invalid_ranges_never_restart_at_zero() {
    let mut media = tempfile::NamedTempFile::new().unwrap();
    media.write_all(b"0123456789").unwrap();
    for (spec, expected, span) in [
        ("bytes=2-5", "2345", "bytes 2-5/10"),
        ("bytes=-2", "89", "bytes 8-9/10"),
        ("bytes=8-99", "89", "bytes 8-9/10"),
        ("bytes=9-", "9", "bytes 9-9/10"),
    ] {
        let response = stream_file_with_range(media.path(), "video/webm", &range_header(spec));
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_RANGE], span);
        assert_eq!(to_bytes(response.into_body(), 10).await.unwrap(), expected);
    }
    for spec in ["bytes=10-", "bytes=-0", "bytes=3-1", "garbage"] {
        let response = stream_file_with_range(media.path(), "video/webm", &range_header(spec));
        assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes */10");
    }
    media.as_file_mut().set_len(0).unwrap();
    let response = stream_file_with_range(media.path(), "video/mp4", &range_header("bytes=-3"));
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes */0");
}

#[test]
fn media_root_lists_keep_drive_letters_and_discard_empty_entries() {
    #[cfg(windows)]
    let (spec, expected) = (r"C:\clips; D:\shot 02;;", [r"C:\clips", r"D:\shot 02"]);
    #[cfg(not(windows))]
    let (spec, expected) = ("/clips: /shot 02;;", ["/clips", "/shot 02"]);
    assert_eq!(stream_roots(spec).collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn truncation_before_the_first_read_returns_a_stream_error() {
    let mut media = tempfile::NamedTempFile::new().unwrap();
    media.write_all(b"0123456789").unwrap();
    let pending = stream_file_with_range(media.path(), "video/mp4", &range_header("bytes=4-"));
    assert_eq!(pending.status(), StatusCode::PARTIAL_CONTENT);
    media.as_file_mut().set_len(4).unwrap();
    assert!(to_bytes(pending.into_body(), 16).await.is_err());
}

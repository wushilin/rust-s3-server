    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use futures::StreamExt;
    use tower::ServiceExt;

    use crate::storage::store::LocalObjectStore;

    use super::{router, router_with_metrics, TrafficMetrics};

    fn make_app(tmp: &tempfile::TempDir) -> axum::Router {
        router(
            LocalObjectStore::new(tmp.path()),
            std::sync::Arc::new(super::config::AppConfig::default()),
        )
    }

    fn make_app_with_store(tmp: &tempfile::TempDir) -> (axum::Router, LocalObjectStore) {
        let store = LocalObjectStore::new(tmp.path());
        (
            router(
                store.clone(),
                std::sync::Arc::new(super::config::AppConfig::default()),
            ),
            store,
        )
    }

    fn make_app_with_metrics(
        tmp: &tempfile::TempDir,
    ) -> (axum::Router, std::sync::Arc<TrafficMetrics>) {
        let metrics = std::sync::Arc::new(TrafficMetrics::default());
        (
            router_with_metrics(
                LocalObjectStore::new(tmp.path()),
                super::auth::AuthState {
                    config: std::sync::Arc::new(super::config::AppConfig::default()),
                    iam: None,
                    usage: None,
                },
                metrics.clone(),
                super::registry::TaskRegistry::new(),
            ),
            metrics,
        )
    }

    async fn body_text(response: axum::response::Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8_lossy(&bytes).to_string()
    }

    fn aws_chunked_body(payload: &[u8]) -> Vec<u8> {
        let mut body = format!("{:x};chunk-signature=abc\r\n", payload.len()).into_bytes();
        body.extend_from_slice(payload);
        body.extend_from_slice(b"\r\n0;chunk-signature=def\r\n\r\n");
        body
    }

    fn gzip_helloworld() -> Vec<u8> {
        vec![
            0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x13, 0xcb, 0x48, 0xcd, 0xc9,
            0xc9, 0x2f, 0xcf, 0x2f, 0xca, 0x49, 0x01, 0x00, 0xad, 0x20, 0xeb, 0xf9, 0x0a, 0x00,
            0x00, 0x00,
        ]
    }

    fn extract_all_xml_tags(xml: &str, tag: &str) -> Vec<String> {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        let mut results = Vec::new();
        let mut pos = 0;
        while let Some(rel_start) = xml[pos..].find(&open) {
            let abs_start = pos + rel_start + open.len();
            let Some(rel_end) = xml[abs_start..].find(&close) else {
                break;
            };
            results.push(xml[abs_start..abs_start + rel_end].to_string());
            pos = abs_start + rel_end + close.len();
        }
        results
    }

    fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
        let open = format!("<{tag}>");
        let close = format!("</{tag}>");
        let start = xml.find(&open)? + open.len();
        let end = xml[start..].find(&close)? + start;
        Some(&xml[start..end])
    }

    #[tokio::test]
    async fn put_get_delete_object_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        // Create bucket
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/test-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // PUT object
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/test-bucket/hello.txt")
                    .header("content-type", "text/plain")
                    .body(Body::from("hello world"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res.headers().contains_key("etag"));

        // GET object
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/test-bucket/hello.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "hello world");

        // DELETE object
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/test-bucket/hello.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        // GET after delete → 404
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/test-bucket/hello.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let body = body_text(res).await;
        assert!(body.contains("<Code>NoSuchKey</Code>"));
    }

    #[tokio::test]
    async fn put_object_rejects_invalid_storage_class() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/sc-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // A valid S3 storage class is accepted.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/sc-bucket/ok.txt")
                    .header("x-amz-storage-class", "REDUCED_REDUNDANCY")
                    .body(Body::from("hi"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // An unknown storage class is rejected with InvalidStorageClass.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/sc-bucket/bad.txt")
                    .header("x-amz-storage-class", "REDUCED")
                    .body(Body::from("hi"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>InvalidStorageClass</Code>"));

        // The rejected object must not have been stored.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/sc-bucket/bad.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn gzip_content_encoding_is_preserved_with_raw_stored_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let gzip_helloworld = gzip_helloworld();

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/gzip-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/gzip-bucket/hello.txt")
                    .header("content-type", "text/plain")
                    .header("content-encoding", "gzip")
                    .body(Body::from(gzip_helloworld.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/gzip-bucket/hello.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let returned = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(returned.as_ref(), gzip_helloworld.as_slice());
        assert_ne!(String::from_utf8_lossy(&returned), "helloworld");
    }

    #[tokio::test]
    async fn missing_bucket_returns_no_such_bucket() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/no-such-bucket/key")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let body = body_text(res).await;
        assert!(body.contains("<Code>NoSuchBucket</Code>"));
    }

    #[tokio::test]
    async fn range_request_returns_partial_content() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rng-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rng-bucket/data")
                    .body(Body::from("0123456789"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/rng-bucket/data")
                    .header("range", "bytes=2-5")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            res.headers()
                .get("content-range")
                .unwrap()
                .to_str()
                .unwrap(),
            "bytes 2-5/10"
        );
        assert_eq!(body_text(res).await, "2345");
    }

    #[tokio::test]
    async fn traffic_metrics_count_streamed_body_bytes_not_content_length_header() {
        let tmp = tempfile::tempdir().unwrap();
        let (app, metrics) = make_app_with_metrics(&tmp);

        let before_bucket = metrics.snapshot();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/metric-bucket")
                    .header("content-length", "999")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let after_bucket = metrics.snapshot();
        assert_eq!(after_bucket.bytes_in, before_bucket.bytes_in);
        assert_eq!(after_bucket.put_requests - before_bucket.put_requests, 1);

        let before_put = metrics.snapshot();
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/metric-bucket/object")
                    .body(Body::from("hello world"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let _ = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let after_put = metrics.snapshot();
        assert_eq!(after_put.bytes_in - before_put.bytes_in, 11);
        assert_eq!(after_put.put_requests - before_put.put_requests, 1);

        let before_head = metrics.snapshot();
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/metric-bucket/object")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let _ = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let after_head = metrics.snapshot();
        assert_eq!(after_head.bytes_out, before_head.bytes_out);
        assert_eq!(after_head.head_requests - before_head.head_requests, 1);

        let before_get = metrics.snapshot();
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/metric-bucket/object")
                    .header("range", "bytes=1-4")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(body_text(res).await, "ello");
        let after_get = metrics.snapshot();
        assert_eq!(after_get.bytes_out - before_get.bytes_out, 4);
        assert_eq!(after_get.get_requests - before_get.get_requests, 1);
        assert_eq!(after_get.request_total(), 4);
    }

    #[tokio::test]
    async fn range_unsatisfiable_returns_416() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rng-bucket-2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rng-bucket-2/small")
                    .body(Body::from("hi"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/rng-bucket-2/small")
                    .header("range", "bytes=100-200")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        // Real S3 answers an unsatisfiable range with an error *document* and
        // no `Content-Range`, which is a deliberate divergence from RFC 7233's
        // "SHOULD send Content-Range: bytes */len". Matching AWS wins here:
        // an S3 client reads the numbers out of the body, and an empty 416
        // leaves it with a status and nothing to report.
        assert!(res.headers().get("content-range").is_none());
        let xml = body_text(res).await;
        assert!(xml.contains("InvalidRange"), "{xml}");
        assert_eq!(extract_xml_tag(&xml, "RangeRequested"), Some("bytes=100-200"));
        assert_eq!(extract_xml_tag(&xml, "ActualObjectSize"), Some("2"));
    }

    #[tokio::test]
    async fn list_objects_with_prefix_and_delimiter() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/list-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        for key in [
            "/list-bucket/a/1",
            "/list-bucket/a/2",
            "/list-bucket/b/1",
            "/list-bucket/c",
        ] {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(key)
                        .body(Body::from("x"))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/list-bucket?prefix=&delimiter=/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<Prefix>a/</Prefix>"));
        assert!(body.contains("<Prefix>b/</Prefix>"));
        assert!(body.contains("<Key>c</Key>"));
    }

    #[tokio::test]
    async fn list_objects_accepts_bucket_path_with_trailing_slash() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/doris")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/doris/run.sh")
                    .body(Body::from("echo ok"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/doris/?list-type=2&delimiter=%2F&max-keys=1000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<Name>doris</Name>"));
        assert!(body.contains("<Key>run.sh</Key>"));
    }

    #[tokio::test]
    async fn multipart_upload_full_flow() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/mpu-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Initiate
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mpu-bucket/large.bin?uploads")
                    .header("x-amz-meta-randomstuff", "multipart-meta")
                    .header("x-amz-storage-class", "STANDARD_IA")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        // Upload parts
        let part1 = vec![b'a'; 5 * 1024 * 1024];
        let res1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/mpu-bucket/large.bin?uploadId={upload_id}&partNumber=1"
                    ))
                    .body(Body::from(part1.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res1.status(), StatusCode::OK);
        let etag1 = res1
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        let res2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/mpu-bucket/large.bin?uploadId={upload_id}&partNumber=2"
                    ))
                    .body(Body::from(" world"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res2.status(), StatusCode::OK);
        let etag2 = res2
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        // Complete
        let complete_xml = format!(
            r#"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"#
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/mpu-bucket/large.bin?uploadId={upload_id}"))
                    .body(Body::from(complete_xml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<ETag>"));

        // Verify content
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/mpu-bucket/large.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.len(), part1.len() + " world".len());
        assert!(body.starts_with(&part1));
        assert!(body.ends_with(b" world"));

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/mpu-bucket/large.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("x-amz-meta-randomstuff")
                .and_then(|v| v.to_str().ok()),
            Some("multipart-meta")
        );
        assert_eq!(
            res.headers()
                .get("x-amz-storage-class")
                .and_then(|v| v.to_str().ok()),
            Some("STANDARD_IA")
        );
    }

    #[tokio::test]
    async fn multipart_upload_part_copy_returns_copy_part_xml() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        for bucket in ["/mpu-copy-src", "/mpu-copy-dst"] {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(bucket)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
        }
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/mpu-copy-src/source.txt")
                    .body(Body::from("abcdefgh"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mpu-copy-dst/copied.txt?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/mpu-copy-dst/copied.txt?uploadId={upload_id}&partNumber=1"
                    ))
                    .header("x-amz-copy-source", "/mpu-copy-src/source.txt")
                    .header("x-amz-copy-source-range", "bytes=2-5")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;
        assert!(xml.contains("<CopyPartResult"));
        let etag = extract_xml_tag(&xml, "ETag").unwrap().to_string();

        let complete_xml = format!(
            r#"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"#
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/mpu-copy-dst/copied.txt?uploadId={upload_id}"))
                    .body(Body::from(complete_xml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/mpu-copy-dst/copied.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "cdef");
    }

    #[tokio::test]
    async fn multipart_get_survives_delete_after_stream_starts() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/mpu-read-delete-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mpu-read-delete-bucket/big.bin?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        let parts = [
            vec![b'a'; 5 * 1024 * 1024],
            vec![b'b'; 5 * 1024 * 1024],
            vec![b'c'; 5 * 1024 * 1024],
            vec![b'd'; 384 * 1024],
        ];
        let mut expected = Vec::new();
        let mut etags = Vec::new();
        for (idx, part) in parts.iter().enumerate() {
            expected.extend_from_slice(part);
            let part_number = idx + 1;
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!(
                            "/mpu-read-delete-bucket/big.bin?uploadId={upload_id}&partNumber={part_number}"
                        ))
                        .body(Body::from(part.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            etags.push(
                res.headers()
                    .get("etag")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string(),
            );
        }

        let complete_parts = etags
            .iter()
            .enumerate()
            .map(|(idx, etag)| {
                format!(
                    "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                    idx + 1,
                    etag
                )
            })
            .collect::<String>();
        let complete_xml =
            format!("<CompleteMultipartUpload>{complete_parts}</CompleteMultipartUpload>");
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/mpu-read-delete-bucket/big.bin?uploadId={upload_id}"
                    ))
                    .body(Body::from(complete_xml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/mpu-read-delete-bucket/big.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let mut stream = res.into_body().into_data_stream();

        let mut downloaded = Vec::new();
        let first = stream
            .next()
            .await
            .expect("GET body should produce the first chunk")
            .expect("first chunk should be readable");
        downloaded.extend_from_slice(&first);

        let delete_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/mpu-read-delete-bucket/big.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(delete_res.status(), StatusCode::NO_CONTENT);

        let head_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/mpu-read-delete-bucket/big.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(head_res.status(), StatusCode::NOT_FOUND);

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("open multipart GET should survive concurrent delete");
            downloaded.extend_from_slice(&chunk);
        }

        assert_eq!(downloaded, expected);
    }

    #[tokio::test]
    async fn delete_nonempty_bucket_returns_conflict() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/full-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/full-bucket/obj")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/full-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        let body = body_text(res).await;
        assert!(body.contains("<Code>BucketNotEmpty</Code>"));
    }

    #[tokio::test]
    async fn pagination_iterates_all_35_objects_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/pg-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Put 35 zero-padded objects so lexicographic order matches numeric order.
        for i in 1..=35u32 {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!("/pg-bucket/obj-{i:02}"))
                        .body(Body::from(format!("data-{i}")))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let mut all_keys: Vec<String> = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;

        loop {
            let uri = match &token {
                None => "/pg-bucket?list-type=2&max-keys=10".to_string(),
                Some(t) => format!("/pg-bucket?list-type=2&max-keys=10&continuation-token={t}"),
            };
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(&uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let body = body_text(res).await;
            pages += 1;

            let keys = extract_all_xml_tags(&body, "Key");
            assert!(!keys.is_empty(), "page {pages} returned no keys");
            all_keys.extend(keys);

            let is_truncated = extract_xml_tag(&body, "IsTruncated") == Some("true");
            token = extract_xml_tag(&body, "NextContinuationToken").map(str::to_string);

            if !is_truncated {
                break;
            }
            assert!(
                token.is_some(),
                "truncated page must have NextContinuationToken"
            );
            assert!(pages < 20, "pagination did not terminate");
        }

        assert_eq!(
            all_keys.len(),
            35,
            "must return all 35 objects across pages"
        );
        // Keys must arrive in ascending order
        let mut sorted = all_keys.clone();
        sorted.sort();
        assert_eq!(all_keys, sorted, "keys must be in ascending order");
        // No duplicates
        let unique: std::collections::HashSet<_> = all_keys.iter().collect();
        assert_eq!(unique.len(), 35, "no duplicate keys");
    }

    /// Reproduces the `mc mirror` / `mc ls --recursive` infinite listing loop:
    /// with `encoding-type=url` the continuation token must stay opaque. Clients
    /// (minio-go, aws-sdk) never percent-decode it, they just put it straight
    /// back into the query string — so a token we url-encoded arrives
    /// double-encoded, no longer matches any key, and the scan restarts.
    #[tokio::test]
    async fn pagination_with_url_encoding_terminates() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/enc-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Keys carry characters that percent-encoding rewrites ('/', '=').
        let mut expected = Vec::new();
        for part in 0..5u32 {
            for file in 0..5u32 {
                let key = format!("part={part:02}/file-{file:02}.parquet");
                app.clone()
                    .oneshot(
                        Request::builder()
                            .method("PUT")
                            .uri(format!("/enc-bucket/{}", urlencoding::encode(&key)))
                            .body(Body::from("data"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                expected.push(key);
            }
        }
        expected.sort();

        let mut all_keys: Vec<String> = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;

        loop {
            let mut uri = "/enc-bucket?list-type=2&encoding-type=url&max-keys=10".to_string();
            if let Some(t) = &token {
                // Exactly what a client does: the token is opaque, so it is
                // url-encoded for the query string without being decoded first.
                uri.push_str(&format!("&continuation-token={}", urlencoding::encode(t)));
            }
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(&uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let body = body_text(res).await;
            pages += 1;

            for key in extract_all_xml_tags(&body, "Key") {
                all_keys.push(urlencoding::decode(&key).unwrap().into_owned());
            }

            let is_truncated = extract_xml_tag(&body, "IsTruncated") == Some("true");
            token = extract_xml_tag(&body, "NextContinuationToken").map(str::to_string);
            if !is_truncated {
                break;
            }
            assert!(pages < 10, "pagination did not terminate: {pages} pages");
        }

        assert_eq!(all_keys, expected, "every key exactly once, in order");
    }

    /// Puts `keys` into a fresh bucket and returns the app.
    async fn seed_bucket(tmp: &tempfile::TempDir, bucket: &str, keys: &[String]) -> axum::Router {
        let app = make_app(tmp);
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/{bucket}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        for key in keys {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!("/{bucket}/{}", urlencoding::encode(key)))
                        .body(Body::from("data"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK, "put {key}");
        }
        app
    }

    async fn get_body_post(app: &axum::Router, uri: &str) -> String {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "POST {uri}");
        body_text(res).await
    }

    async fn get_body(app: &axum::Router, uri: &str) -> String {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "GET {uri}");
        body_text(res).await
    }

    /// ListObjectsV1 without a delimiter omits NextMarker by design, so the
    /// client resumes from the last returned key. Under `encoding-type=url`
    /// that key is encoded and the client decodes it before replaying it.
    #[tokio::test]
    async fn list_objects_v1_marker_pagination_iterates_all_keys_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let expected: Vec<String> = (0..25)
            .map(|i| format!("part={:02}/file-{i:02}.parquet", i % 5))
            .collect();
        let mut expected = expected;
        expected.sort();
        let app = seed_bucket(&tmp, "v1-page", &expected).await;

        let mut all_keys: Vec<String> = Vec::new();
        let mut marker: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/v1-page?encoding-type=url&max-keys=10".to_string();
            if let Some(m) = &marker {
                uri.push_str(&format!("&marker={}", urlencoding::encode(m)));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            let page_keys: Vec<String> = extract_all_xml_tags(&body, "Key")
                .iter()
                .map(|k| urlencoding::decode(k).unwrap().into_owned())
                .collect();
            assert!(!page_keys.is_empty(), "page {pages} returned no keys");
            all_keys.extend(page_keys.clone());
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            marker = Some(page_keys.last().unwrap().clone());
            assert!(pages < 10, "pagination did not terminate: {pages} pages");
        }
        assert_eq!(all_keys, expected, "every key exactly once, in order");
    }

    /// With a delimiter, V1 supplies NextMarker and the client replays that.
    #[tokio::test]
    async fn list_objects_v1_next_marker_pagination_walks_all_prefixes() {
        let tmp = tempfile::tempdir().unwrap();
        let keys: Vec<String> = (0..5)
            .flat_map(|d| (0..4).map(move |f| format!("dir-{d:02}/file-{f:02}")))
            .collect();
        let app = seed_bucket(&tmp, "v1-delim", &keys).await;

        let mut prefixes: Vec<String> = Vec::new();
        let mut marker: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/v1-delim?delimiter=%2F&max-keys=2".to_string();
            if let Some(m) = &marker {
                uri.push_str(&format!("&marker={}", urlencoding::encode(m)));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            prefixes.extend(
                extract_all_xml_tags(&body, "Prefix")
                    .into_iter()
                    .filter(|p| !p.is_empty()),
            );
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            let next = extract_xml_tag(&body, "NextMarker")
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            marker = Some(next.expect("truncated delimiter page must carry NextMarker"));
            assert!(pages < 10, "pagination did not terminate: {pages} pages");
        }
        let expected: Vec<String> = (0..5).map(|d| format!("dir-{d:02}/")).collect();
        assert_eq!(prefixes, expected, "every common prefix exactly once");
    }

    /// V2 + delimiter: common prefixes count toward max-keys, and a prefix whose
    /// keys straddle a page boundary must not be emitted twice.
    #[tokio::test]
    async fn list_objects_v2_delimiter_pagination_walks_all_prefixes_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let keys: Vec<String> = (0..6)
            .flat_map(|d| (0..5).map(move |f| format!("dir-{d:02}/file-{f:02}")))
            .collect();
        let app = seed_bucket(&tmp, "v2-delim", &keys).await;

        let mut prefixes: Vec<String> = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/v2-delim?list-type=2&delimiter=%2F&max-keys=2".to_string();
            if let Some(t) = &token {
                uri.push_str(&format!("&continuation-token={}", urlencoding::encode(t)));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            prefixes.extend(
                extract_all_xml_tags(&body, "Prefix")
                    .into_iter()
                    .filter(|p| !p.is_empty()),
            );
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            token = Some(
                extract_xml_tag(&body, "NextContinuationToken")
                    .expect("truncated page must carry NextContinuationToken")
                    .to_string(),
            );
            assert!(pages < 12, "pagination did not terminate: {pages} pages");
        }
        let expected: Vec<String> = (0..6).map(|d| format!("dir-{d:02}/")).collect();
        assert_eq!(prefixes, expected, "every common prefix exactly once");
    }

    /// Mixed keys and common prefixes, every max-keys: v1 (NextMarker) and v2
    /// (NextContinuationToken) walk every item exactly once, a truncated page
    /// is never followed by an empty one, and when a page ends on a common
    /// prefix the cursor is that prefix (as S3 returns it).
    #[tokio::test]
    async fn list_objects_delimiter_pagination_mixed_items_every_page_size() {
        let tmp = tempfile::tempdir().unwrap();
        let keys: Vec<String> = ["a/0", "a/b/1", "a/b/2", "a/c", "a/d/1", "a/d/2", "a/e"]
            .iter()
            .map(|k| k.to_string())
            .collect();
        let app = seed_bucket(&tmp, "mixed-delim", &keys).await;
        let expected = ["a/0", "a/b/", "a/c", "a/d/", "a/e"];

        for v2 in [false, true] {
            for max_keys in 1..=expected.len() + 1 {
                let mut items: Vec<String> = Vec::new();
                let mut cursor: Option<String> = None;
                let mut pages = 0usize;
                loop {
                    let mut uri = format!("/mixed-delim?prefix=a%2F&delimiter=%2F&max-keys={max_keys}");
                    if v2 {
                        uri.push_str("&list-type=2");
                    }
                    if let Some(c) = &cursor {
                        let name = if v2 { "continuation-token" } else { "marker" };
                        uri.push_str(&format!("&{name}={}", urlencoding::encode(c)));
                    }
                    let body = get_body(&app, &uri).await;
                    pages += 1;
                    let mut page: Vec<String> = extract_all_xml_tags(&body, "Key");
                    page.extend(
                        extract_all_xml_tags(&body, "Prefix")
                            .into_iter()
                            .filter(|p| p != "a/"),
                    );
                    page.sort();
                    assert!(!page.is_empty(), "v2={v2} max_keys={max_keys} page {pages} is empty");
                    items.extend(page.clone());
                    if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                        break;
                    }
                    let tag = if v2 { "NextContinuationToken" } else { "NextMarker" };
                    let next = extract_xml_tag(&body, tag).expect("truncated page carries a cursor").to_string();
                    assert_eq!(Some(&next), page.last(), "cursor is the page's last item");
                    cursor = Some(next);
                    assert!(pages <= expected.len(), "pagination did not terminate");
                }
                assert_eq!(items, expected, "v2={v2} max_keys={max_keys}");
            }
        }

        // One group only: rolling it up leaves nothing for a further page.
        for uri in [
            "/mixed-delim?prefix=a%2Fb&delimiter=%2F&max-keys=1",
            "/mixed-delim?prefix=a%2Fd&delimiter=%2F&max-keys=1&list-type=2",
        ] {
            let body = get_body(&app, uri).await;
            assert_eq!(extract_xml_tag(&body, "IsTruncated"), Some("false"), "{uri}");
        }
    }

    /// `max-keys=0` must not advertise a further page: a client that trusts
    /// IsTruncated would replay the same request forever, since a zero-sized
    /// page can never carry the cursor forward.
    #[tokio::test]
    async fn list_objects_max_keys_zero_does_not_advertise_another_page() {
        let tmp = tempfile::tempdir().unwrap();
        let keys: Vec<String> = vec!["a/1".to_string(), "a/2".to_string()];
        let app = seed_bucket(&tmp, "zero-keys", &keys).await;

        for uri in [
            "/zero-keys?list-type=2&max-keys=0",
            "/zero-keys?list-type=2&max-keys=0&continuation-token=a/1",
            "/zero-keys?max-keys=0",
        ] {
            let body = get_body(&app, uri).await;
            assert!(
                extract_all_xml_tags(&body, "Key").is_empty(),
                "max-keys=0 must return no keys: {body}"
            );
            assert_eq!(
                extract_xml_tag(&body, "IsTruncated"),
                Some("false"),
                "max-keys=0 cannot make progress, so it must not claim truncation: {body}"
            );
        }
    }

    /// `DELETE /{bucket}?<subresource>` must not fall through to DeleteBucket:
    /// `aws s3api delete-bucket-tagging` on an empty bucket used to delete the
    /// bucket. And `PUT /{bucket}?<subresource>` must not be answered 200 by the
    /// idempotent CreateBucket, which told clients versioning had been enabled.
    #[tokio::test]
    async fn unimplemented_bucket_subresources_are_refused_not_applied() {
        for (method, subresource) in [
            ("DELETE", "tagging"),
            ("DELETE", "policy"),
            ("DELETE", "lifecycle"),
            ("DELETE", "encryption"),
            ("DELETE", "replication"),
            ("PUT", "policy"),
            ("PUT", "object-lock"),
            ("GET", "object-lock"),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let app = seed_bucket(&tmp, "sub-bucket", &[]).await;

            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(format!("/sub-bucket?{subresource}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                res.status(),
                StatusCode::NOT_IMPLEMENTED,
                "{method} ?{subresource} must be refused"
            );
            let body = body_text(res).await;
            assert!(body.contains("<Code>NotImplemented</Code>"), "{body}");

            // Above all: the bucket is still there.
            let head = app
                .oneshot(
                    Request::builder()
                        .method("HEAD")
                        .uri("/sub-bucket")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                head.status(),
                StatusCode::OK,
                "{method} ?{subresource} must not delete the bucket"
            );
        }
    }

    #[tokio::test]
    async fn object_lock_subresources_leave_objects_and_versions_unchanged() {
        let tmp = tempfile::tempdir().unwrap();
        let app = seed_bucket(&tmp, "lock-bucket", &["key".into()]).await;
        let enable = app
            .clone()
            .oneshot(Request::put("/lock-bucket?versioning")
                .body(Body::from("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"))
                .unwrap())
            .await
            .unwrap();
        assert_eq!(enable.status(), StatusCode::OK);
        let put = app
            .clone()
            .oneshot(Request::put("/lock-bucket/key").body(Body::from("current")).unwrap())
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);
        let versions = get_body(&app, "/lock-bucket?versions").await;
        assert_eq!(extract_all_xml_tags(&versions, "VersionId").len(), 2);

        for subresource in ["legal-hold", "retention"] {
            for version in ["", "&versionId=null"] {
                let uri = format!("/lock-bucket/key?{subresource}{version}");
                for method in ["GET", "PUT", "DELETE"] {
                    let body = if method == "PUT" { Body::from("<Status>ON</Status>") } else { Body::empty() };
                    let response = app
                        .clone()
                        .oneshot(Request::builder().method(method).uri(&uri).body(body).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED, "{method} {uri}");
                    let body = body_text(response).await;
                    assert_eq!(extract_xml_tag(&body, "Code"), Some("NotImplemented"), "{method} {uri}");
                }
            }
        }

        assert_eq!(get_body(&app, "/lock-bucket/key").await, "current");
        assert_eq!(get_body(&app, "/lock-bucket/key?versionId=null").await, "data");
        assert_eq!(get_body(&app, "/lock-bucket?versions").await, versions);
    }

    #[tokio::test]
    async fn list_objects_rejects_invalid_max_keys() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/invalid-max-keys-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/invalid-max-keys-bucket?max-keys=-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>InvalidArgument</Code>"));
    }

    #[tokio::test]
    async fn aborted_multipart_not_visible_on_get() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/ab-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Initiate
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/ab-bucket/upload.bin?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        // Upload a part
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/ab-bucket/upload.bin?uploadId={upload_id}&partNumber=1"
                    ))
                    .body(Body::from("some data"))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Abort
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/ab-bucket/upload.bin?uploadId={upload_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        // GET must return 404 — upload was aborted, nothing committed
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ab-bucket/upload.bin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let body = body_text(res).await;
        assert!(body.contains("<Code>NoSuchKey</Code>"));

        // List must show empty bucket — no object was committed
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ab-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let list_body = body_text(res).await;
        assert!(
            !list_body.contains("<Key>"),
            "aborted upload must not appear in listing"
        );
    }

    #[tokio::test]
    async fn rebuild_index_endpoint_returns_202_and_index_can_be_queried() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rebuild-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rebuild-bucket/alpha")
                    .body(Body::from("a"))
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/rebuild-bucket/beta")
                    .body(Body::from("b"))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Trigger rebuild via HTTP endpoint
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rebuild-bucket?rebuildIndex")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::ACCEPTED);

        // While the rebuild runs the bucket answers 503 SlowDown by design;
        // poll until it completes instead of racing a fixed sleep.
        let mut res = None;
        for _ in 0..1200 {
            let attempt = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri("/rebuild-bucket")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            if attempt.status() != StatusCode::SERVICE_UNAVAILABLE {
                res = Some(attempt);
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
        }
        let res = res.expect("rebuild did not finish within 30s");
        assert_eq!(res.status(), StatusCode::OK);
        let _unused = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/rebuild-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<Key>alpha</Key>"));
        assert!(body.contains("<Key>beta</Key>"));
    }

    #[tokio::test]
    async fn head_object_returns_metadata_without_body() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/head-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/head-bucket/file.txt")
                    .header("content-type", "text/plain")
                    .header("x-amz-meta-randomstuff", "abc123")
                    .header("x-amz-storage-class", "REDUCED_REDUNDANCY")
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/head-bucket/file.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get("content-length")
                .unwrap()
                .to_str()
                .unwrap(),
            "3"
        );
        assert_eq!(
            res.headers().get("content-type").unwrap().to_str().unwrap(),
            "text/plain"
        );
        assert_eq!(
            res.headers()
                .get("x-amz-meta-randomstuff")
                .and_then(|v| v.to_str().ok()),
            Some("abc123")
        );
        assert_eq!(
            res.headers()
                .get("x-amz-storage-class")
                .and_then(|v| v.to_str().ok()),
            Some("REDUCED_REDUNDANCY")
        );
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn head_object_returns_content_language() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/lang-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/lang-bucket/file.txt")
                    .header("content-language", "en-US")
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/lang-bucket/file.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("content-language")
                .and_then(|v| v.to_str().ok()),
            Some("en-US")
        );
    }

    #[tokio::test]
    async fn browser_style_post_upload_creates_object() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/post-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let boundary = "post-boundary";
        let body = concat!(
            "--post-boundary\r\n",
            "Content-Disposition: form-data; name=\"key\"\r\n\r\n",
            "posted.txt\r\n",
            "--post-boundary\r\n",
            "Content-Disposition: form-data; name=\"x-amz-meta-origin\"\r\n\r\n",
            "browser\r\n",
            "--post-boundary\r\n",
            "Content-Disposition: form-data; name=\"file\"; filename=\"posted.txt\"\r\n",
            "Content-Type: text/plain\r\n\r\n",
            "hello post\r\n",
            "--post-boundary--\r\n"
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/post-bucket")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/post-bucket/posted.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("x-amz-meta-origin")
                .and_then(|v| v.to_str().ok()),
            Some("browser")
        );
        assert_eq!(body_text(res).await, "hello post");
    }

    #[tokio::test]
    async fn browser_post_upload_without_signature_is_rejected_when_auth_enabled() {
        // Regression guard: with auth enabled, an unsigned multipart/form-data
        // POST must not be able to write an object (it used to be silently
        // treated as root).
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);
        let boundary = "sec-boundary";
        let body = concat!(
            "--sec-boundary\r\n",
            "Content-Disposition: form-data; name=\"key\"\r\n\r\n",
            "hack.txt\r\n",
            "--sec-boundary\r\n",
            "Content-Disposition: form-data; name=\"file\"; filename=\"hack.txt\"\r\n",
            "Content-Type: text/plain\r\n\r\n",
            "pwned\r\n",
            "--sec-boundary--\r\n"
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/any-bucket")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn multipart_content_type_cannot_bypass_auth_on_operation_routes() {
        // Security regression: a `multipart/form-data` Content-Type on a POST
        // that selects a real S3 operation (?delete / ?uploads / ?uploadId /
        // ?rebuildIndex) must NOT skip authentication. It previously did, which
        // allowed an unauthenticated bulk delete.
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        // Authenticated setup: create a bucket + object.
        let res = signed_request(app.clone(), "PUT", "/victim", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res =
            signed_request(app.clone(), "PUT", "/victim/secret.txt", "", Body::from("data")).await;
        assert_eq!(res.status(), StatusCode::OK);

        // Each operation-selecting POST, unsigned but claiming to be a form.
        // Includes percent-encoded spellings of the operation key (e.g.
        // `%64elete` == `delete`): the router percent-decodes query keys, so the
        // auth gate must decode them too or the bypass reopens.
        for (uri, body) in [
            (
                "/victim?delete",
                r#"<Delete><Object><Key>secret.txt</Key></Object></Delete>"#,
            ),
            (
                "/victim?%64elete",
                r#"<Delete><Object><Key>secret.txt</Key></Object></Delete>"#,
            ),
            ("/victim/secret.txt?uploads", ""),
            ("/victim/secret.txt?%75ploads", ""),
            ("/victim/secret.txt?uploadId=0_0000000000000000", ""),
            ("/victim/secret.txt?uplo%61dId=0_0000000000000000", ""),
            ("/victim?rebuildIndex", ""),
            ("/victim?rebuild%49ndex", ""),
        ] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header("content-type", "multipart/form-data; boundary=x")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                res.status(),
                StatusCode::FORBIDDEN,
                "unauthenticated POST {uri} was not rejected"
            );
        }

        // The object must still be there.
        let head =
            signed_request(app.clone(), "HEAD", "/victim/secret.txt", "", Body::empty()).await;
        assert_eq!(head.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn browser_post_to_object_path_returns_method_not_allowed() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);
        let boundary = "object-post-boundary";
        let body = concat!(
            "--object-post-boundary\r\n",
            "Content-Disposition: form-data; name=\"key\"\r\n\r\n",
            "posted.txt\r\n",
            "--object-post-boundary\r\n",
            "Content-Disposition: form-data; name=\"file\"; filename=\"posted.txt\"\r\n",
            "Content-Type: text/plain\r\n\r\n",
            "hello\r\n",
            "--object-post-boundary--\r\n"
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/post-bucket/posted.txt")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
        let body = body_text(res).await;
        assert!(body.contains("<Code>MethodNotAllowed</Code>"));
    }

    #[tokio::test]
    async fn put_object_rejects_user_metadata_over_s3_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/meta-limit-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let too_large = "x".repeat(super::MAX_USER_META_BYTES + 1);
        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/meta-limit-bucket/file.txt")
                    .header("x-amz-meta-large", too_large)
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>InvalidArgument</Code>"));
    }

    #[tokio::test]
    async fn put_rejects_payload_hash_mismatch() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/hash-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/hash-bucket/file.txt")
                    .header(
                        "x-amz-content-sha256",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    )
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>XAmzContentSHA256Mismatch</Code>"));
    }

    #[tokio::test]
    async fn put_rejects_invalid_payload_hash_value() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/invalid-hash-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/invalid-hash-bucket/file.txt")
                    .header("x-amz-content-sha256", "invalid-sha256")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>XAmzContentSHA256Mismatch</Code>"));
    }

    /// The bucket is unversioned, so an overwritten key has exactly one
    /// reportable version — the live one. The retired blob still sits in trash
    /// as a recovery buffer, but no API can address it (there is no
    /// `?versionId` route) and it would claim the same `VersionId=null` as the
    /// live object, so the listing must not offer it.
    #[tokio::test]
    async fn list_object_versions_reports_only_the_live_version() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/versions-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/versions-bucket?versioning")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        for body in ["first", "second"] {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri("/versions-bucket/object.txt")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/versions-bucket?versions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<ListVersionsResult"));
        assert_eq!(body.matches("<Version>").count(), 1);
        assert_eq!(body.matches("<Key>object.txt</Key>").count(), 1);
        assert!(body.contains("<IsLatest>true</IsLatest>"));
        assert!(
            !body.contains("<IsLatest>false</IsLatest>"),
            "retired trash blobs must not be reported as versions: {body}"
        );
        // The live version wins: the listing shows the latest write.
        assert_eq!(extract_xml_tag(&body, "Size"), Some("6"), "{body}");
    }

    #[tokio::test]
    async fn list_versions_key_marker_pagination_iterates_all_keys_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let expected: Vec<String> = (0..7).map(|i| format!("dir/obj-{i:02}.txt")).collect();
        let app = seed_bucket(&tmp, "ver-page", &expected).await;

        let mut all_keys: Vec<String> = Vec::new();
        let mut marker: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/ver-page?versions&max-keys=3".to_string();
            if let Some(m) = &marker {
                uri.push_str(&format!("&key-marker={}", urlencoding::encode(m)));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            all_keys.extend(extract_all_xml_tags(&body, "Key"));
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            marker = extract_xml_tag(&body, "NextKeyMarker")
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            assert!(
                marker.is_some(),
                "truncated version page must carry a non-empty NextKeyMarker: {body}"
            );
            assert!(pages < 8, "pagination did not terminate: {pages} pages");
        }
        assert_eq!(all_keys, expected, "every version exactly once, in order");

        // A zero-sized page cannot advance the marker, so it must not claim truncation.
        let body = get_body(&app, "/ver-page?versions&max-keys=0").await;
        assert_eq!(
            extract_xml_tag(&body, "IsTruncated"),
            Some("false"),
            "max-keys=0 must not advertise another page: {body}"
        );
    }

    /// Overwrites do not multiply version rows: one live version per key, so a
    /// page holds exactly `max-keys` keys and the marker always advances.
    #[tokio::test]
    async fn list_versions_pagination_reports_one_row_per_overwritten_key() {
        let tmp = tempfile::tempdir().unwrap();
        let app = seed_bucket(&tmp, "ver-multi", &[]).await;
        for (key, writes) in [("a.txt", 3), ("b.txt", 1), ("c.txt", 2)] {
            for n in 0..writes {
                let res = app
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("PUT")
                            .uri(format!("/ver-multi/{key}"))
                            .body(Body::from(format!("v{n}")))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(res.status(), StatusCode::OK);
            }
        }

        let mut all_keys: Vec<String> = Vec::new();
        let mut marker: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/ver-multi?versions&max-keys=2".to_string();
            if let Some(m) = &marker {
                uri.push_str(&format!("&key-marker={}", urlencoding::encode(m)));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            let page_keys = extract_all_xml_tags(&body, "Key");
            assert!(
                page_keys.len() <= 2,
                "a page must hold at most max-keys rows: {body}"
            );
            for key in &page_keys {
                assert!(!all_keys.contains(key), "{key} reported twice: {body}");
            }
            all_keys.extend(page_keys);
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            marker = Some(
                extract_xml_tag(&body, "NextKeyMarker")
                    .filter(|v| !v.is_empty())
                    .expect("truncated page must carry NextKeyMarker")
                    .to_string(),
            );
            assert!(pages < 6, "pagination did not terminate: {pages} pages");
        }
        assert_eq!(
            all_keys,
            vec!["a.txt", "b.txt", "c.txt"],
            "one live version per key, whatever the overwrite count"
        );
    }

    #[tokio::test]
    async fn list_versions_max_keys_zero_does_not_advertise_another_page() {
        let tmp = tempfile::tempdir().unwrap();
        let keys = vec!["only.txt".to_string()];
        let app = seed_bucket(&tmp, "ver-zero", &keys).await;
        let body = get_body(&app, "/ver-zero?versions&max-keys=0").await;
        assert_eq!(
            extract_xml_tag(&body, "IsTruncated"),
            Some("false"),
            "max-keys=0 must not advertise another page: {body}"
        );
    }

    #[tokio::test]
    async fn get_with_missing_physical_part_returns_error_not_success() {
        let tmp = tempfile::tempdir().unwrap();
        let (app, store) = make_app_with_store(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/corrupt-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/corrupt-bucket/file.txt")
                    .body(Body::from("abc"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let read = store
            .read_object("corrupt-bucket", "file.txt")
            .await
            .unwrap();
        tokio::fs::remove_file(read.object_dir.join("part.1"))
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/corrupt-bucket/file.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = body_text(res).await;
        assert!(body.contains("<Code>InternalError</Code>"));
    }

    #[tokio::test]
    async fn aws_chunked_put_stream_decodes_body() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/chunked-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let chunks = futures::stream::iter([
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"5;chunk-signature=abc\r\nhe")),
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(
                b"llo\r\n0;chunk-signature=def\r\n\r\n",
            )),
        ]);
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/chunked-bucket/file.txt")
                    .header("content-encoding", "aws-chunked")
                    .body(Body::from_stream(chunks))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/chunked-bucket/file.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(!res.headers().contains_key("content-encoding"));
        assert_eq!(body_text(res).await, "hello");
    }

    #[tokio::test]
    async fn aws_chunked_with_gzip_preserves_gzip_content_encoding_only() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let gzip_helloworld = gzip_helloworld();

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/chunked-gzip-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/chunked-gzip-bucket/file.txt")
                    .header("content-type", "text/plain")
                    .header("content-encoding", "aws-chunked, gzip")
                    .body(Body::from(aws_chunked_body(&gzip_helloworld)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/chunked-gzip-bucket/file.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let returned = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(returned.as_ref(), gzip_helloworld.as_slice());
    }

    // ---------------------------------------------------------------------------
    // POST /{bucket}?delete — Delete Multiple Objects
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn delete_multiple_objects_removes_listed_keys() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/del-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        for key in ["/del-bucket/a", "/del-bucket/b", "/del-bucket/c"] {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(key)
                        .body(Body::from("x"))
                        .unwrap(),
                )
                .await
                .unwrap();
        }

        let delete_xml =
            r#"<Delete><Object><Key>a</Key></Object><Object><Key>c</Key></Object></Delete>"#;
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/del-bucket?delete")
                    .body(Body::from(delete_xml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<DeleteResult"));
        assert!(body.contains("<Deleted>"));
        let deleted_keys = extract_all_xml_tags(&body, "Key");
        assert!(deleted_keys.contains(&"a".to_string()));
        assert!(deleted_keys.contains(&"c".to_string()));

        // 'a' and 'c' gone, 'b' remains
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/del-bucket/a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/del-bucket/b")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn delete_multiple_objects_quiet_mode_returns_no_deleted_elements() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/del-quiet-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/del-quiet-bucket/foo")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let delete_xml = r#"<Delete><Quiet>true</Quiet><Object><Key>foo</Key></Object></Delete>"#;
        let res = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/del-quiet-bucket?delete")
                    .body(Body::from(delete_xml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(
            !body.contains("<Deleted>"),
            "quiet mode must omit <Deleted>"
        );
        assert!(!body.contains("<Error>"), "no errors expected");
    }

    #[tokio::test]
    async fn force_delete_prefix_removes_matching_objects() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/force-delete-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/force-delete-bucket/my-prefix/datafile-100-kB")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/force-delete-bucket/%2Fmy-prefix")
                    .header("x-minio-force-delete", "true")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/force-delete-bucket?list-type=2&prefix=my-prefix")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(!body.contains("<Contents>"), "{body}");
    }

    #[tokio::test]
    async fn prefix_policy_authorizes_each_batch_delete_key_independently() {
        let tmp = tempfile::tempdir().unwrap();
        let store = LocalObjectStore::new(tmp.path());
        store.create_bucket("scoped-delete").await.unwrap();
        for key in ["allowed/a.txt", "private/b.txt"] {
            store
                .put_object("scoped-delete", key, b"data", None, None, false)
                .await
                .unwrap();
        }
        let policy = super::policy::compile_rules(&[super::policy::PolicyRule {
            effect: super::policy::Effect::Allow,
            access: super::policy::RuleAccess::Write,
            bucket: "scoped-delete".to_string(),
            prefix: "allowed/".to_string(),
        }])
        .unwrap();
        let delete_xml = r#"<Delete><Object><Key>allowed/a.txt</Key></Object><Object><Key>private/b.txt</Key></Object></Delete>"#;

        let authority = super::identity::Identity::iam("scoped-user".to_string(), Some(policy));
        let response = super::bucket_route(
            axum::extract::State(store.clone()),
            axum::extract::Path("scoped-delete".to_string()),
            axum::extract::RawQuery(Some("delete".to_string())),
            axum::http::HeaderMap::new(),
            axum::http::Method::POST,
            None,
            Some(axum::Extension(authority.clone())),
            None,
            None,
            None,
            Body::from(delete_xml),
        )
        .await;

        assert_eq!(response.status(), StatusCode::OK);
        let body = body_text(response).await;
        assert!(body.contains("<Key>allowed/a.txt</Key>"));
        assert!(body.contains("<Code>AccessDenied</Code>"));
        assert!(body.contains("<Key>private/b.txt</Key>"));
        assert!(store.read_object("scoped-delete", "allowed/a.txt").await.is_err());
        assert!(store.read_object("scoped-delete", "private/b.txt").await.is_ok());

        let denied = super::bucket_route(
            axum::extract::State(store.clone()),
            axum::extract::Path("scoped-delete".to_string()),
            axum::extract::RawQuery(Some("delete".to_string())),
            axum::http::HeaderMap::new(),
            axum::http::Method::POST,
            None,
            Some(axum::Extension(authority)),
            None,
            None,
            None,
            Body::from(r#"<Delete><Object><Key>private/b.txt</Key></Object></Delete>"#),
        )
        .await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert!(store.read_object("scoped-delete", "private/b.txt").await.is_ok());
    }

    // ---------------------------------------------------------------------------
    // PUT /{bucket}/{key} with x-amz-copy-source — Object Copy
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn copy_object_creates_independent_copy() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/src-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/dst-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Upload source
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/src-bucket/original.txt")
                    .header("content-type", "text/plain")
                    .header("x-amz-meta-source", "keep")
                    .header("x-amz-storage-class", "ONEZONE_IA")
                    .body(Body::from("copy me"))
                    .unwrap(),
            )
            .await
            .unwrap();

        // Copy
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/dst-bucket/copy.txt")
                    .header("x-amz-copy-source", "/src-bucket/original.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(
            body.contains("<CopyObjectResult"),
            "must return copy result XML"
        );
        assert!(body.contains("<ETag>"), "must include ETag");

        // Read the copy
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/dst-bucket/copy.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "copy me");

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/dst-bucket/copy.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("x-amz-meta-source")
                .and_then(|v| v.to_str().ok()),
            Some("keep")
        );
        assert_eq!(
            res.headers()
                .get("x-amz-storage-class")
                .and_then(|v| v.to_str().ok()),
            Some("ONEZONE_IA")
        );

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/dst-bucket/replaced.txt")
                    .header("x-amz-copy-source", "/src-bucket/original.txt")
                    .header("x-amz-metadata-directive", "REPLACE")
                    .header("x-amz-meta-source", "replaced")
                    .header("x-amz-storage-class", "GLACIER")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/dst-bucket/replaced.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("x-amz-meta-source")
                .and_then(|v| v.to_str().ok()),
            Some("replaced")
        );
        assert_eq!(
            res.headers()
                .get("x-amz-storage-class")
                .and_then(|v| v.to_str().ok()),
            Some("GLACIER")
        );
    }

    #[tokio::test]
    async fn copy_object_missing_source_returns_404() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cp-src")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cp-dst")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cp-dst/out.txt")
                    .header("x-amz-copy-source", "/cp-src/nonexistent.txt")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let body = body_text(res).await;
        assert!(body.contains("<Code>NoSuchKey</Code>"));
    }

    #[tokio::test]
    async fn copy_object_honors_source_etag_preconditions() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let put = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond/source.txt")
                    .body(Body::from("copy condition source"))
                    .unwrap(),
            )
            .await
            .unwrap();
        let etag = put
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap()
            .to_string();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond/ok-match.txt")
                    .header("x-amz-copy-source", "/copy-cond/source.txt")
                    .header("x-amz-copy-source-if-match", &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond/fail-match.txt")
                    .header("x-amz-copy-source", "/copy-cond/source.txt")
                    .header("x-amz-copy-source-if-match", "\"not-the-etag\"")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PRECONDITION_FAILED);

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond/ok-none-match.txt")
                    .header("x-amz-copy-source", "/copy-cond/source.txt")
                    .header("x-amz-copy-source-if-none-match", "\"not-the-etag\"")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/copy-cond/fail-none-match.txt")
                    .header("x-amz-copy-source", "/copy-cond/source.txt")
                    .header("x-amz-copy-source-if-none-match", etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PRECONDITION_FAILED);
    }

    // ---------------------------------------------------------------------------
    // Conditional GET / HEAD — If-None-Match, If-Modified-Since
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn get_if_none_match_returns_304_on_etag_match() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cond-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let put_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cond-bucket/file.txt")
                    .body(Body::from("hello"))
                    .unwrap(),
            )
            .await
            .unwrap();
        let etag = put_res
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        // Matching ETag → 304
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/cond-bucket/file.txt")
                    .header("if-none-match", &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_MODIFIED);
        let body_bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert!(body_bytes.is_empty(), "304 must have no body");

        // Different ETag → 200 with body
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/cond-bucket/file.txt")
                    .header("if-none-match", "\"different-etag\"")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn head_if_none_match_returns_304_on_etag_match() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cond-head-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let put_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/cond-head-bucket/obj")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();
        let etag = put_res
            .headers()
            .get("etag")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        let res = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/cond-head-bucket/obj")
                    .header("if-none-match", &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_MODIFIED);
    }

    #[tokio::test]
    async fn get_if_modified_since_returns_304_when_not_modified() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/ims-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/ims-bucket/file.txt")
                    .body(Body::from("data"))
                    .unwrap(),
            )
            .await
            .unwrap();

        // A far-future date means "not modified since then" → 304
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ims-bucket/file.txt")
                    .header("if-modified-since", "Fri, 01 Jan 2100 00:00:00 GMT")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_MODIFIED);

        // A date in the past means the file was modified after that → 200
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ims-bucket/file.txt")
                    .header("if-modified-since", "Thu, 01 Jan 1970 00:00:00 GMT")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    // ---------------------------------------------------------------------------
    // GET /{bucket}/{key}?uploadId=... — List Parts
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn list_parts_returns_uploaded_part_numbers_and_etags() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/lp-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let init_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/lp-bucket/big.bin?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml = body_text(init_res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        // Upload 2 parts
        let p1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/lp-bucket/big.bin?uploadId={upload_id}&partNumber=1"
                    ))
                    .body(Body::from("part-one"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(p1.status(), StatusCode::OK);

        let p2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/lp-bucket/big.bin?uploadId={upload_id}&partNumber=2"
                    ))
                    .body(Body::from("part-two"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(p2.status(), StatusCode::OK);

        // List parts
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/lp-bucket/big.bin?uploadId={upload_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<ListPartsResult"));
        assert!(body.contains("<UploadId>"));
        let part_numbers = extract_all_xml_tags(&body, "PartNumber");
        assert!(part_numbers.contains(&"1".to_string()));
        assert!(part_numbers.contains(&"2".to_string()));
        assert!(body.contains("<ETag>"));
        assert!(body.contains("<Size>"));
    }

    #[tokio::test]
    async fn list_parts_invalid_upload_id_returns_404() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/lp2-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/lp2-bucket/key?uploadId=0_0000000000000000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        let body = body_text(res).await;
        assert!(body.contains("<Code>NoSuchUpload</Code>"));
    }

    #[tokio::test]
    async fn list_parts_part_number_marker_pagination_iterates_all_parts_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let app = seed_bucket(&tmp, "lp-page", &[]).await;

        let init = get_body_post(&app, "/lp-page/big.bin?uploads").await;
        let upload_id = extract_xml_tag(&init, "UploadId").unwrap().to_string();
        for part in 1..=5u32 {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!(
                            "/lp-page/big.bin?uploadId={upload_id}&partNumber={part}"
                        ))
                        .body(Body::from(format!("part-{part}")))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
        }

        let mut all_parts: Vec<String> = Vec::new();
        let mut marker: Option<String> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = format!("/lp-page/big.bin?uploadId={upload_id}&max-parts=2");
            if let Some(m) = &marker {
                uri.push_str(&format!("&part-number-marker={m}"));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            all_parts.extend(extract_all_xml_tags(&body, "PartNumber"));
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            marker = extract_xml_tag(&body, "NextPartNumberMarker")
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            assert!(
                marker.is_some(),
                "truncated part page must carry NextPartNumberMarker: {body}"
            );
            assert!(pages < 6, "pagination did not terminate: {pages} pages");
        }
        assert_eq!(
            all_parts,
            vec!["1", "2", "3", "4", "5"],
            "every part exactly once, in order"
        );

        let zero_uri = format!("/lp-page/big.bin?uploadId={upload_id}&max-parts=0");
        let body = get_body(&app, &zero_uri).await;
        assert_eq!(
            extract_xml_tag(&body, "IsTruncated"),
            Some("false"),
            "max-parts=0 must not advertise another page: {body}"
        );
    }

    // ---------------------------------------------------------------------------
    // GET /{bucket}?uploads — List Multipart Uploads
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn list_multipart_uploads_shows_initiated_uploads() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);

        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/lmu-bucket")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // Initiate two uploads
        let r1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/lmu-bucket/file-a?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml1 = body_text(r1).await;
        let uid1 = extract_xml_tag(&xml1, "UploadId").unwrap().to_string();

        let r2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/lmu-bucket/file-b?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml2 = body_text(r2).await;
        let uid2 = extract_xml_tag(&xml2, "UploadId").unwrap().to_string();

        // List uploads
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/lmu-bucket?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<ListMultipartUploadsResult"));
        assert!(body.contains(&uid1));
        assert!(body.contains(&uid2));
        let keys = extract_all_xml_tags(&body, "Key");
        assert!(keys.contains(&"file-a".to_string()));
        assert!(keys.contains(&"file-b".to_string()));

        // After abort, upload disappears from the list
        app.clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/lmu-bucket/file-a?uploadId={uid1}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/lmu-bucket?uploads")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = body_text(res).await;
        assert!(!body.contains(&uid1), "aborted upload must not appear");
        assert!(body.contains(&uid2), "active upload must still appear");
    }

    #[tokio::test]
    async fn list_uploads_key_marker_pagination_iterates_all_uploads_exactly_once() {
        let tmp = tempfile::tempdir().unwrap();
        let app = seed_bucket(&tmp, "lmu-page", &[]).await;

        let expected: Vec<String> = (0..5).map(|i| format!("dir/upload-{i:02}.bin")).collect();
        for key in &expected {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("/lmu-page/{key}?uploads"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
        }

        let mut all_keys: Vec<String> = Vec::new();
        let mut markers: Option<(String, String)> = None;
        let mut pages = 0usize;
        loop {
            let mut uri = "/lmu-page?uploads&max-uploads=2".to_string();
            if let Some((key, upload)) = &markers {
                uri.push_str(&format!(
                    "&key-marker={}&upload-id-marker={}",
                    urlencoding::encode(key),
                    urlencoding::encode(upload)
                ));
            }
            let body = get_body(&app, &uri).await;
            pages += 1;
            all_keys.extend(extract_all_xml_tags(&body, "Key"));
            if extract_xml_tag(&body, "IsTruncated") != Some("true") {
                break;
            }
            let next_key = extract_xml_tag(&body, "NextKeyMarker")
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            let next_upload = extract_xml_tag(&body, "NextUploadIdMarker")
                .filter(|v| !v.is_empty())
                .map(str::to_string);
            markers = Some((
                next_key.expect("truncated upload page must carry NextKeyMarker"),
                next_upload.expect("truncated upload page must carry NextUploadIdMarker"),
            ));
            assert!(pages < 6, "pagination did not terminate: {pages} pages");
        }
        assert_eq!(all_keys, expected, "every upload exactly once, in order");

        let body = get_body(&app, "/lmu-page?uploads&max-uploads=0").await;
        assert_eq!(
            extract_xml_tag(&body, "IsTruncated"),
            Some("false"),
            "max-uploads=0 must not advertise another page: {body}"
        );
    }

    // ---------------------------------------------------------------------------
    // SigV4 presigned URL tests
    // ---------------------------------------------------------------------------

    const TEST_ACCESS_KEY: &str = "TESTKEY";
    const TEST_SECRET_KEY: &str = "TESTSECRET";
    const TEST_REGION: &str = "us-east-1";
    const TEST_HOST: &str = "localhost";

    fn make_auth_app(tmp: &tempfile::TempDir) -> axum::Router {
        let mut config = super::config::AppConfig::default();
        config.auth.enabled = true;
        config.auth.credentials.push(super::config::Credential {
            access_key: TEST_ACCESS_KEY.to_string(),
            secret_key: TEST_SECRET_KEY.to_string(),
        });
        // Configure the public hostname so presigned URL verification is
        // proxy-safe: the server substitutes this value for the `host` signed
        // header rather than reading the incoming HTTP Host header.
        config.auth.public_hostname = Some(TEST_HOST.to_string());
        router(
            LocalObjectStore::new(tmp.path()),
            std::sync::Arc::new(config),
        )
    }

    fn make_cors_app(tmp: &tempfile::TempDir) -> axum::Router {
        let mut config = super::config::AppConfig::default();
        config.ui.public_hostname = Some("console.example.test".to_string());
        config.ui.public_scheme = super::config::PublicScheme::Https;
        router(
            LocalObjectStore::new(tmp.path()),
            std::sync::Arc::new(config),
        )
    }

    #[tokio::test]
    async fn s3_cors_preflight_allows_only_the_configured_console_origin() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_cors_app(&tmp);
        let allowed = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/bucket/key")
                    .header("origin", "https://console.example.test")
                    .header("access-control-request-method", "PUT")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            allowed.headers()["access-control-allow-origin"],
            "https://console.example.test"
        );
        assert_eq!(allowed.headers()["access-control-allow-methods"], "PUT");

        let denied = app
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/bucket/key")
                    .header("origin", "https://attacker.example")
                    .header("access-control-request-method", "PUT")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        assert!(!denied.headers().contains_key("access-control-allow-origin"));
    }

    #[tokio::test]
    async fn bucket_cors_round_trips_and_drives_preflight() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let create = app
            .clone()
            .oneshot(Request::builder().method("PUT").uri("/cors-bucket").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(create.status(), StatusCode::OK);

        let document = r#"<CORSConfiguration><CORSRule><AllowedOrigin>https://app.example.test</AllowedOrigin><AllowedMethod>PUT</AllowedMethod><AllowedHeader>content-type</AllowedHeader><ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>600</MaxAgeSeconds></CORSRule></CORSConfiguration>"#;
        let put = app
            .clone()
            .oneshot(Request::builder().method("PUT").uri("/cors-bucket?cors").body(Body::from(document)).unwrap())
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);

        let get = app
            .clone()
            .oneshot(Request::builder().method("GET").uri("/cors-bucket?cors").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        let xml = body_text(get).await;
        assert!(xml.contains("<AllowedOrigin>https://app.example.test</AllowedOrigin>"));

        let preflight = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/cors-bucket/object")
                    .header("origin", "https://app.example.test")
                    .header("access-control-request-method", "PUT")
                    .header("access-control-request-headers", "content-type")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight.headers()["access-control-max-age"], "600");

        let delete = app
            .clone()
            .oneshot(Request::builder().method("DELETE").uri("/cors-bucket?cors").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(delete.status(), StatusCode::NO_CONTENT);
        let missing = app
            .oneshot(Request::builder().method("GET").uri("/cors-bucket?cors").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    /// The CORS rule matrix on an object request: origin patterns
    /// (exact, wildcard, any), methods, requested headers, the first
    /// matching rule's exposure and max-age, and what an actual (non
    /// preflight) response carries.
    #[tokio::test]
    async fn bucket_cors_rules_decide_by_origin_method_and_headers() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let bucket = "cors-matrix";
        let create = app.clone().oneshot(Request::builder().method("PUT").uri(format!("/{bucket}")).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(create.status(), StatusCode::OK);
        let document = r#"<CORSConfiguration>
            <CORSRule><AllowedOrigin>https://app.example.test</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedHeader>content-type</AllowedHeader><AllowedHeader>x-amz-*</AllowedHeader><ExposeHeader>ETag</ExposeHeader><ExposeHeader>x-amz-version-id</ExposeHeader><MaxAgeSeconds>120</MaxAgeSeconds></CORSRule>
            <CORSRule><AllowedOrigin>https://*.wild.test</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule>
            <CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>HEAD</AllowedMethod></CORSRule>
        </CORSConfiguration>"#;
        let put = app.clone().oneshot(Request::builder().method("PUT").uri(format!("/{bucket}?cors")).body(Body::from(document)).unwrap()).await.unwrap();
        assert_eq!(put.status(), StatusCode::OK);
        app.clone().oneshot(Request::builder().method("PUT").uri(format!("/{bucket}/k")).body(Body::from("x")).unwrap()).await.unwrap();

        let preflight = |origin: &'static str, method: &'static str, headers: &'static str| {
            let app = app.clone();
            async move {
                let mut req = Request::builder().method("OPTIONS").uri(format!("/{bucket}/k")).header("origin", origin).header("access-control-request-method", method);
                if !headers.is_empty() {
                    req = req.header("access-control-request-headers", headers);
                }
                app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap()
            }
        };
        // Exact origin, allowed method and headers: the first rule answers.
        let ok = preflight("https://app.example.test", "PUT", "content-type, x-amz-meta-a").await;
        assert_eq!(ok.status(), StatusCode::NO_CONTENT);
        assert_eq!(ok.headers()["access-control-allow-origin"], "https://app.example.test");
        assert_eq!(ok.headers()["access-control-allow-methods"], "PUT");
        assert_eq!(ok.headers()["access-control-max-age"], "120");
        // A method the origin's rules do not allow.
        assert_eq!(preflight("https://app.example.test", "DELETE", "").await.status(), StatusCode::FORBIDDEN);
        // A header the rule does not allow.
        assert_eq!(preflight("https://app.example.test", "PUT", "authorization").await.status(), StatusCode::FORBIDDEN);
        // A wildcard origin, and a sub-domain it does not cover.
        assert_eq!(preflight("https://a.wild.test", "GET", "").await.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight("https://a.wild.test", "PUT", "").await.status(), StatusCode::FORBIDDEN, "GET only");
        assert_eq!(preflight("https://wild.test", "GET", "").await.status(), StatusCode::FORBIDDEN, "no dot: not a match");
        // `*` origin, HEAD only; an unknown origin gets nothing else.
        assert_eq!(preflight("https://anyone.test", "HEAD", "").await.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight("https://anyone.test", "GET", "").await.status(), StatusCode::FORBIDDEN);
        // The second rule's max-age is unset: 0.
        assert_eq!(preflight("https://a.wild.test", "GET", "").await.headers()["access-control-max-age"], "0");

        // An actual request from an allowed origin carries the allow-origin
        // and the rule's exposed headers; from another origin, neither.
        let get = app.clone().oneshot(Request::builder().method("GET").uri(format!("/{bucket}/k")).header("origin", "https://app.example.test").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(get.headers()["access-control-allow-origin"], "https://app.example.test");
        assert_eq!(get.headers()["access-control-expose-headers"], "ETag, x-amz-version-id");
        assert!(get.headers().get_all("vary").iter().any(|v| v == "Origin"));
        let other = app.clone().oneshot(Request::builder().method("GET").uri(format!("/{bucket}/k")).header("origin", "https://other.test").body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(other.status(), StatusCode::OK, "CORS is a browser rule, not an access rule");
        assert!(other.headers().get("access-control-allow-origin").is_none());
        // No origin header: no CORS headers at all.
        let plain = app.clone().oneshot(Request::builder().method("GET").uri(format!("/{bucket}/k")).body(Body::empty()).unwrap()).await.unwrap();
        assert!(plain.headers().get("access-control-allow-origin").is_none());
        // Rules removed: the origin that matched is refused again.
        let delete = app.clone().oneshot(Request::builder().method("DELETE").uri(format!("/{bucket}?cors")).body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(delete.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight("https://app.example.test", "GET", "").await.status(), StatusCode::FORBIDDEN);
    }

    fn now_datetime() -> String {
        chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()
    }

    /// Sends a regular SigV4-signed request through the app.
    async fn signed_request(
        app: axum::Router,
        method: &str,
        path: &str,
        query: &str,
        body: Body,
    ) -> axum::response::Response {
        let datetime = now_datetime();
        let auth = crate::server::auth::compute_auth_header(
            method,
            path,
            query,
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
        );
        let uri = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        app.oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("host", TEST_HOST)
                .header("x-amz-date", &datetime)
                .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
                .header("authorization", auth)
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn presigned_get_valid_signature_returns_200_with_body() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        // Set up: create bucket + upload object using regular SigV4 auth.
        let res = signed_request(app.clone(), "PUT", "/ps-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-bucket/secret.txt",
            "",
            Body::from("topsecret"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        // Generate valid presigned GET URL.
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query(
            "GET",
            "/ps-bucket/secret.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );

        // No `host` header — the server uses its configured public_hostname.
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/ps-bucket/secret.txt?{qs}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "topsecret");
    }

    #[tokio::test]
    async fn presigned_put_valid_signature_uploads_object() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-put-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);

        // Presigned PUT.
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query(
            "PUT",
            "/ps-put-bucket/upload.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/ps-put-bucket/upload.txt?{qs}"))
                    .body(Body::from("via-presign"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // Verify with regular auth.
        let res = signed_request(
            app.clone(),
            "GET",
            "/ps-put-bucket/upload.txt",
            "",
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "via-presign");
    }

    #[tokio::test]
    async fn presigned_put_with_signed_payload_hash_reaches_hash_validation() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-hash-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);

        let expected_hash = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query_with_signed_headers(
            "PUT",
            "/ps-hash-bucket/upload.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[("host", TEST_HOST), ("x-amz-content-sha256", expected_hash)],
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/ps-hash-bucket/upload.txt?{qs}"))
                    .header("x-amz-content-sha256", expected_hash)
                    .body(Body::from("not-hello"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = body_text(res).await;
        assert!(body.contains("<Code>XAmzContentSHA256Mismatch</Code>"));
    }

    #[tokio::test]
    async fn presigned_put_rejects_missing_signed_payload_hash_header() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-missing-signed-header",
            "",
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        let expected_hash = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query_with_signed_headers(
            "PUT",
            "/ps-missing-signed-header/upload.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[("host", TEST_HOST), ("x-amz-content-sha256", expected_hash)],
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/ps-missing-signed-header/upload.txt?{qs}"))
                    .body(Body::from("hello"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let body = body_text(res).await;
        assert!(body.contains("<Code>SignatureDoesNotMatch</Code>"));
    }

    #[tokio::test]
    async fn presigned_url_expired_returns_403() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-exp-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-exp-bucket/f.txt",
            "",
            Body::from("x"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        // Signed at epoch 0 with 1-second expiry — expired long ago.
        let qs = crate::server::auth::presign_query(
            "GET",
            "/ps-exp-bucket/f.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            "19700101T000000Z",
            1,
            &[],
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/ps-exp-bucket/f.txt?{qs}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let body = body_text(res).await;
        assert!(body.contains("<Code>SignatureDoesNotMatch</Code>"));
    }

    #[tokio::test]
    async fn presigned_url_tampered_signature_returns_403() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-tamp-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-tamp-bucket/f.txt",
            "",
            Body::from("x"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        let datetime = now_datetime();
        let mut qs = crate::server::auth::presign_query(
            "GET",
            "/ps-tamp-bucket/f.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );

        // Flip the last hex digit of X-Amz-Signature (which is always appended last).
        let last = qs.len() - 1;
        let flipped = if qs.as_bytes()[last] == b'a' {
            b'b'
        } else {
            b'a'
        };
        unsafe { qs.as_bytes_mut()[last] = flipped };

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/ps-tamp-bucket/f.txt?{qs}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let body = body_text(res).await;
        assert!(body.contains("<Code>SignatureDoesNotMatch</Code>"));
    }

    #[tokio::test]
    async fn presigned_url_wrong_access_key_returns_403() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-wk-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-wk-bucket/f.txt",
            "",
            Body::from("x"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query(
            "GET",
            "/ps-wk-bucket/f.txt",
            TEST_HOST,
            "UNKNOWNKEY", // not registered in the server
            "anysecret",
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/ps-wk-bucket/f.txt?{qs}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn unauthenticated_request_when_auth_enabled_returns_403() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/any-bucket/any-key")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        let body = body_text(res).await;
        assert!(body.contains("<Code>SignatureDoesNotMatch</Code>"));
    }

    #[tokio::test]
    async fn regular_sigv4_auth_header_accepted() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/sigv4-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);

        let res = signed_request(
            app.clone(),
            "PUT",
            "/sigv4-bucket/obj.txt",
            "",
            Body::from("hello"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        let res = signed_request(
            app.clone(),
            "GET",
            "/sigv4-bucket/obj.txt",
            "",
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "hello");
    }

    #[tokio::test]
    async fn presigned_url_works_even_when_proxy_rewrites_host_header() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let res = signed_request(app.clone(), "PUT", "/ps-proxy-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-proxy-bucket/f.txt",
            "",
            Body::from("data"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        // Client signs with TEST_HOST ("localhost") — which is the server's public_hostname.
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query(
            "GET",
            "/ps-proxy-bucket/f.txt",
            TEST_HOST,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );

        // Request arrives with a *different* Host header (simulating proxy rewrite).
        // Server uses its configured public_hostname for verification, so it still passes.
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/ps-proxy-bucket/f.txt?{qs}"))
                    .header("host", "internal-loadbalancer.corp:9999")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "proxy-rewritten Host must not break presigned URL"
        );
        assert_eq!(body_text(res).await, "data");
    }

    #[tokio::test]
    async fn wrong_secret_key_in_auth_header_returns_403() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        let datetime = now_datetime();
        let auth = crate::server::auth::compute_auth_header(
            "GET",
            "/any-bucket/any-key",
            "",
            TEST_HOST,
            TEST_ACCESS_KEY,
            "WRONGSECRET",
            TEST_REGION,
            &datetime,
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/any-bucket/any-key")
                    .header("host", TEST_HOST)
                    .header("x-amz-date", &datetime)
                    .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
                    .header("authorization", auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    // ---------------------------------------------------------------------------
    // Virtual-hosted-style (host-style) access tests
    // ---------------------------------------------------------------------------

    /// Sends a SigV4-signed host-style request: the bucket rides in the Host
    /// header (`<bucket>.<public_hostname>`) and the signed path has no bucket.
    async fn host_style_signed_request(
        app: axum::Router,
        method: &str,
        host: &str,
        path: &str,
        query: &str,
        body: Body,
    ) -> axum::response::Response {
        let datetime = now_datetime();
        let auth = crate::server::auth::compute_auth_header(
            method,
            path,
            query,
            host,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
        );
        let uri = if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        };
        app.oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("host", host)
                .header("x-amz-date", &datetime)
                .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
                .header("authorization", auth)
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn host_style_put_get_list_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);
        let host = format!("hs-bucket.{TEST_HOST}");

        // Bucket created path-style; the two styles address the same bucket.
        let res = signed_request(app.clone(), "PUT", "/hs-bucket", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);

        // PUT via host-style: signed path is bucket-less.
        let res = host_style_signed_request(
            app.clone(),
            "PUT",
            &host,
            "/hello.txt",
            "",
            Body::from("hello host-style"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "host-style PUT must succeed");

        // GET via host-style.
        let res =
            host_style_signed_request(app.clone(), "GET", &host, "/hello.txt", "", Body::empty())
                .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "hello host-style");

        // List via host-style at the domain root.
        let res = host_style_signed_request(
            app.clone(),
            "GET",
            &host,
            "/",
            "list-type=2",
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(body.contains("<Key>hello.txt</Key>"), "list must show the object: {body}");

        // Path-style sees the same object.
        let res = signed_request(
            app.clone(),
            "GET",
            "/hs-bucket/hello.txt",
            "",
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "hello host-style");
    }

    #[tokio::test]
    async fn host_style_host_with_port_still_resolves_bucket() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);
        let host = format!("porty.{TEST_HOST}:8002");

        let res = signed_request(app.clone(), "PUT", "/porty", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = host_style_signed_request(
            app.clone(),
            "PUT",
            &host,
            "/k.txt",
            "",
            Body::from("with port"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let res =
            host_style_signed_request(app.clone(), "GET", &host, "/k.txt", "", Body::empty())
                .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "with port");
    }

    #[tokio::test]
    async fn host_style_presigned_get_verifies_original_path_and_host() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);
        let host = format!("ps-hs.{TEST_HOST}");

        let res = signed_request(app.clone(), "PUT", "/ps-hs", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let res = signed_request(
            app.clone(),
            "PUT",
            "/ps-hs/secret.txt",
            "",
            Body::from("hs secret"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);

        // Presigned for the host-style shape: bucket in host, bucket-less path.
        let datetime = now_datetime();
        let qs = crate::server::auth::presign_query(
            "GET",
            "/secret.txt",
            &host,
            TEST_ACCESS_KEY,
            TEST_SECRET_KEY,
            TEST_REGION,
            &datetime,
            3600,
            &[],
        );
        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/secret.txt?{qs}"))
                    .header("host", &host)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "host-style presigned GET must verify");
        assert_eq!(body_text(res).await, "hs secret");
    }

    #[tokio::test]
    async fn bare_public_hostname_stays_path_style() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_auth_app(&tmp);

        // GET / on the bare public hostname is ListBuckets, not a bucket access.
        let res = signed_request(app.clone(), "GET", "/", "", Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_text(res).await;
        assert!(
            body.contains("ListAllMyBucketsResult"),
            "bare host must list buckets: {body}"
        );
    }

    // ── GetObjectAttributes / partNumber ──────────────────────────────────
    //
    // Both exist for one reason: a completed multipart object's part
    // boundaries are otherwise unrecoverable (ListParts needs an uploadId and
    // stops answering at completion), yet its composite ETag
    // `md5(md5(part₁) ‖ …)-N` cannot be rebuilt without them.

    /// Uploads a 4-part object (5/5/5/0.375 MiB) and returns the part bodies.
    /// Sizes are deliberately not uniform: a layout reported by guessing a
    /// single part size would still satisfy a uniform object.
    async fn put_four_part_object(app: &axum::Router, bucket: &str, key: &str) -> Vec<Vec<u8>> {
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/{bucket}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/{bucket}/{key}?uploads"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();

        let parts = vec![
            vec![b'a'; 5 * 1024 * 1024],
            vec![b'b'; 5 * 1024 * 1024],
            vec![b'c'; 5 * 1024 * 1024],
            vec![b'd'; 384 * 1024],
        ];
        let mut etags = Vec::new();
        for (idx, part) in parts.iter().enumerate() {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("PUT")
                        .uri(format!(
                            "/{bucket}/{key}?uploadId={upload_id}&partNumber={}",
                            idx + 1
                        ))
                        .body(Body::from(part.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            etags.push(res.headers()["etag"].to_str().unwrap().to_string());
        }

        let complete_parts = etags
            .iter()
            .enumerate()
            .map(|(idx, etag)| {
                format!(
                    "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
                    idx + 1
                )
            })
            .collect::<String>();
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/{bucket}/{key}?uploadId={upload_id}"))
                    .body(Body::from(format!(
                        "<CompleteMultipartUpload>{complete_parts}</CompleteMultipartUpload>"
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        parts
    }

    fn md5_base64(bytes: &[u8]) -> String {
        use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine as _};
        use md5::{Digest, Md5};
        BASE64_STANDARD.encode(Md5::digest(bytes))
    }

    fn md5_hex(bytes: &[u8]) -> String {
        use md5::{Digest, Md5};
        Md5::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
    }

    async fn get_attributes(
        app: &axum::Router,
        uri: &str,
        attributes: &[&str],
    ) -> axum::response::Response {
        let mut request = Request::builder().method("GET").uri(uri);
        for attribute in attributes {
            request = request.header("x-amz-object-attributes", *attribute);
        }
        app.clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn object_attributes_reports_the_real_part_layout_and_digests() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let parts = put_four_part_object(&app, "goa-bucket", "big.bin").await;

        let res = get_attributes(
            &app,
            "/goa-bucket/big.bin?attributes",
            &["ETag", "ObjectSize", "StorageClass", "ObjectParts"],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;

        let total: usize = parts.iter().map(Vec::len).sum();
        assert_eq!(
            extract_xml_tag(&xml, "ObjectSize"),
            Some(total.to_string()).as_deref()
        );
        assert_eq!(extract_xml_tag(&xml, "StorageClass"), Some("STANDARD"));
        // `TotalPartsCount` travels as `<PartsCount>`; sending it under the
        // modelled name leaves an SDK reporting `None` for the count.
        assert_eq!(extract_xml_tag(&xml, "PartsCount"), Some("4"));
        assert_eq!(extract_xml_tag(&xml, "IsTruncated"), Some("false"));
        assert_eq!(
            extract_all_xml_tags(&xml, "Size"),
            parts
                .iter()
                .map(|p| p.len().to_string())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            extract_all_xml_tags(&xml, "PartNumber"),
            vec!["1", "2", "3", "4"]
        );
        assert_eq!(
            extract_all_xml_tags(&xml, "ChecksumMD5"),
            parts.iter().map(|p| md5_base64(p)).collect::<Vec<_>>()
        );
        // Unquoted -- real S3 emits a bare string here, alone among its ETags.
        let etag = extract_xml_tag(&xml, "ETag").unwrap();
        assert!(!etag.contains('"') && !etag.contains("&quot;"), "ETag must be unquoted: {etag}");
        assert!(etag.ends_with("-4"), "composite ETag expected: {etag}");
        // Root element is `…Response`, not the SDK's `…Output` shape name.
        assert!(xml.contains("<GetObjectAttributesResponse"), "{xml}");
    }

    #[tokio::test]
    async fn object_attributes_returns_only_requested_fields() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        put_four_part_object(&app, "goa-proj", "big.bin").await;

        let res = get_attributes(&app, "/goa-proj/big.bin?attributes", &["ObjectSize"]).await;
        let xml = body_text(res).await;
        assert!(xml.contains("<ObjectSize>"));
        // Not asked for, so absent rather than empty: a caller wanting one
        // field should not pay for a 10,000-part listing.
        assert!(!xml.contains("<ObjectParts>"), "{xml}");
        assert!(!xml.contains("<ETag>"), "{xml}");
        assert!(!xml.contains("<StorageClass>"), "{xml}");
    }

    #[tokio::test]
    async fn object_attributes_accepts_a_comma_joined_header() {
        // The AWS SDK sends one header per attribute, but other clients join
        // them into one value. Both must mean the same thing.
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        put_four_part_object(&app, "goa-comma", "big.bin").await;

        let res = get_attributes(
            &app,
            "/goa-comma/big.bin?attributes",
            &["ETag,ObjectParts"],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let xml = body_text(res).await;
        assert!(xml.contains("<ETag>"), "{xml}");
        assert!(xml.contains("<PartsCount>4</PartsCount>"), "{xml}");
    }

    #[tokio::test]
    async fn object_attributes_paginates_parts() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        put_four_part_object(&app, "goa-page", "big.bin").await;

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/goa-page/big.bin?attributes")
                    .header("x-amz-object-attributes", "ObjectParts")
                    .header("x-amz-max-parts", "2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml = body_text(res).await;
        assert_eq!(extract_all_xml_tags(&xml, "PartNumber"), vec!["1", "2"]);
        assert_eq!(extract_xml_tag(&xml, "IsTruncated"), Some("true"));
        // The total stays the object's, not the page's.
        assert_eq!(extract_xml_tag(&xml, "PartsCount"), Some("4"));
        assert_eq!(extract_xml_tag(&xml, "NextPartNumberMarker"), Some("2"));

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/goa-page/big.bin?attributes")
                    .header("x-amz-object-attributes", "ObjectParts")
                    .header("x-amz-max-parts", "2")
                    .header("x-amz-part-number-marker", "2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let xml = body_text(res).await;
        assert_eq!(extract_all_xml_tags(&xml, "PartNumber"), vec!["3", "4"]);
        assert_eq!(extract_xml_tag(&xml, "IsTruncated"), Some("false"));
        // AWS sends the marker even on a final page -- it means "last part
        // number in this page", not "there is more".
        assert_eq!(extract_xml_tag(&xml, "NextPartNumberMarker"), Some("4"));
    }

    #[tokio::test]
    async fn object_attributes_omits_parts_for_a_plain_put() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/goa-single")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/goa-single/small.txt")
                    .body(Body::from("hello"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = get_attributes(
            &app,
            "/goa-single/small.txt?attributes",
            &["ETag", "ObjectParts"],
        )
        .await;
        let xml = body_text(res).await;
        // An object that never went through a multipart upload has no part
        // structure; claiming `PartsCount: 1` would send a client down the
        // composite path for an ETag that is a plain MD5.
        assert!(!xml.contains("<ObjectParts>"), "{xml}");
        assert_eq!(
            extract_xml_tag(&xml, "ETag"),
            Some(md5_hex(b"hello")).as_deref()
        );
    }

    #[tokio::test]
    async fn object_attributes_rejects_a_missing_or_unknown_attribute() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        put_four_part_object(&app, "goa-bad", "big.bin").await;

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/goa-bad/big.bin?attributes")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(body_text(res).await.contains("InvalidRequest"));

        let res = get_attributes(&app, "/goa-bad/big.bin?attributes", &["Bogus"]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(body_text(res).await.contains("InvalidArgument"));
    }

    #[tokio::test]
    async fn object_attributes_on_a_missing_object_is_404() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/goa-404")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = get_attributes(&app, "/goa-404/nope.bin?attributes", &["ETag"]).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn part_number_serves_one_part_with_its_place_in_the_whole() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        let parts = put_four_part_object(&app, "pn-bucket", "big.bin").await;
        let total: usize = parts.iter().map(Vec::len).sum();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/pn-bucket/big.bin?partNumber=2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()["x-amz-mp-parts-count"], "4");
        assert_eq!(
            res.headers()["content-range"],
            format!("bytes {}-{}/{total}", parts[0].len(), parts[0].len() + parts[1].len() - 1)
        );
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.as_ref(), parts[1].as_slice());

        // The short tail is the part a uniform-size guess gets wrong.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/pn-bucket/big.bin?partNumber=4")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            res.headers()["content-length"],
            parts[3].len().to_string()
        );
        assert_eq!(res.headers()["x-amz-mp-parts-count"], "4");
    }

    #[tokio::test]
    async fn part_number_one_is_the_whole_of_a_single_part_object() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/pn-single")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/pn-single/small.txt")
                    .body(Body::from("hello"))
                    .unwrap(),
            )
            .await
            .unwrap();

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/pn-single/small.txt?partNumber=1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // 206 with a whole-object Content-Range, exactly as AWS answers
        // partNumber=1 on an ordinary PUT object. It is the *absent*
        // x-amz-mp-parts-count, not the status, that tells the caller its ETag
        // is a plain MD5 needing no composite reconstruction.
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert!(res.headers().get("x-amz-mp-parts-count").is_none());
        assert_eq!(res.headers()["content-range"], "bytes 0-4/5");
        assert_eq!(body_text(res).await, "hello");

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/pn-single/small.txt?partNumber=2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let xml = body_text(res).await;
        assert_eq!(extract_xml_tag(&xml, "ActualPartCount"), Some("1"));
    }

    #[tokio::test]
    async fn part_number_rejects_what_it_cannot_satisfy() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        put_four_part_object(&app, "pn-bad", "big.bin").await;

        // A well-formed number this object does not have: 416, and the reply
        // reports the count it actually has so a caller need not probe.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/pn-bad/big.bin?partNumber=5")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let xml = body_text(res).await;
        assert!(xml.contains("InvalidPartNumber"), "{xml}");
        assert_eq!(extract_xml_tag(&xml, "PartNumberRequested"), Some("5"));
        assert_eq!(extract_xml_tag(&xml, "ActualPartCount"), Some("4"));

        // Not a part number at all: 400 InvalidArgument, naming the offending
        // parameter. AWS separates these two, and so must we -- one is the
        // caller's mistake, the other a fact about the object.
        for bad in ["0", "-1", "abc", "10001", "99999999999999999999"] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(format!("/pn-bad/big.bin?partNumber={bad}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                res.status(),
                StatusCode::BAD_REQUEST,
                "partNumber={bad} is not a part number"
            );
            let xml = body_text(res).await;
            assert!(xml.contains("InvalidArgument"), "{xml}");
            assert_eq!(extract_xml_tag(&xml, "ArgumentName"), Some("partNumber"));
            assert_eq!(extract_xml_tag(&xml, "ArgumentValue"), Some(bad));
        }

        // Range and partNumber select the same slot two ways; resolving one
        // and dropping the other returns bytes nobody asked for.
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/pn-bad/big.bin?partNumber=1")
                    .header("range", "bytes=0-15")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(body_text(res).await.contains("InvalidRequest"));
    }

    /// One request against `app`: method, uri, extra headers, body.
    async fn send(
        app: &axum::Router,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: impl Into<Body>,
    ) -> axum::response::Response {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        app.clone()
            .oneshot(request.body(body.into()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn invalid_response_header_overrides_are_rejected_not_panicked() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        send(&app, "PUT", "/ovr-bucket", &[], Body::empty()).await;
        send(&app, "PUT", "/ovr-bucket/k", &[], "hello").await;

        for query in [
            "response-content-disposition=a%0Ab",
            "response-content-type=text%0D%0Ax-evil:%201",
            "response-cache-control=%00",
            "response-expires=%7F",
        ] {
            for method in ["GET", "HEAD"] {
                let res = send(&app, method, &format!("/ovr-bucket/k?{query}"), &[], Body::empty()).await;
                assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{method} {query}");
                if method == "GET" {
                    assert!(body_text(res).await.contains("InvalidArgument"));
                }
            }
        }

        // Valid overrides still apply, and replace rather than duplicate.
        let res = send(
            &app,
            "GET",
            "/ovr-bucket/k?response-content-type=text%2Fplain&response-content-disposition=attachment%3B%20filename%3D%22a.txt%22",
            &[],
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers().get_all("content-type").iter().count(), 1);
        assert_eq!(res.headers()["content-type"], "text/plain");
        assert_eq!(res.headers()["content-disposition"], "attachment; filename=\"a.txt\"");
        assert_eq!(body_text(res).await, "hello");
    }

    #[tokio::test]
    async fn get_date_conditions_yield_to_etag_conditions() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        send(&app, "PUT", "/cond-bucket", &[], Body::empty()).await;
        let put = send(&app, "PUT", "/cond-bucket/k", &[], "hello").await;
        let etag = put.headers()["etag"].to_str().unwrap().to_string();
        let long_ago = "Mon, 01 Jan 2001 00:00:00 GMT";
        let future = "Fri, 01 Jan 2100 00:00:00 GMT";

        // If-Match holds; If-Unmodified-Since alone would fail -> served.
        let res = send(
            &app,
            "GET",
            "/cond-bucket/k",
            &[("if-match", &etag), ("if-unmodified-since", long_ago)],
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        // Without If-Match the date check still applies.
        let res = send(&app, "GET", "/cond-bucket/k", &[("if-unmodified-since", long_ago)], Body::empty()).await;
        assert_eq!(res.status(), StatusCode::PRECONDITION_FAILED);

        // If-None-Match does not match; If-Modified-Since alone would 304 -> served.
        let res = send(
            &app,
            "GET",
            "/cond-bucket/k",
            &[("if-none-match", "\"other\""), ("if-modified-since", future)],
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn reversed_range_is_ignored_and_serves_the_full_body() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        send(&app, "PUT", "/rev-bucket", &[], Body::empty()).await;
        send(&app, "PUT", "/rev-bucket/k", &[], "0123456789").await;
        let res = send(&app, "GET", "/rev-bucket/k", &[("range", "bytes=5-3")], Body::empty()).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res.headers().get("content-range").is_none());
        assert_eq!(body_text(res).await, "0123456789");
    }

    #[tokio::test]
    async fn upload_part_copy_honors_source_preconditions() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        send(&app, "PUT", "/upc-bucket", &[], Body::empty()).await;
        let put = send(&app, "PUT", "/upc-bucket/src", &[], "abcdefgh").await;
        let etag = put.headers()["etag"].to_str().unwrap().to_string();
        let res = send(&app, "POST", "/upc-bucket/dst?uploads", &[], Body::empty()).await;
        let xml = body_text(res).await;
        let upload_id = extract_xml_tag(&xml, "UploadId").unwrap().to_string();
        let uri = format!("/upc-bucket/dst?uploadId={upload_id}&partNumber=1");

        for (name, value) in [
            ("x-amz-copy-source-if-match", "\"not-the-etag\""),
            ("x-amz-copy-source-if-none-match", etag.as_str()),
            ("x-amz-copy-source-if-modified-since", "Fri, 01 Jan 2100 00:00:00 GMT"),
            ("x-amz-copy-source-if-unmodified-since", "Mon, 01 Jan 2001 00:00:00 GMT"),
        ] {
            let res = send(
                &app,
                "PUT",
                &uri,
                &[("x-amz-copy-source", "/upc-bucket/src"), (name, value)],
                Body::empty(),
            )
            .await;
            assert_eq!(res.status(), StatusCode::PRECONDITION_FAILED, "{name}");
            assert!(body_text(res).await.contains("PreconditionFailed"));
        }
        // No part was created by the refused copies.
        let parts = body_text(send(&app, "GET", &format!("/upc-bucket/dst?uploadId={upload_id}"), &[], Body::empty()).await).await;
        assert!(extract_xml_tag(&parts, "PartNumber").is_none(), "{parts}");

        let res = send(
            &app,
            "PUT",
            &uri,
            &[("x-amz-copy-source", "/upc-bucket/src"), ("x-amz-copy-source-if-match", &etag)],
            Body::empty(),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn delete_objects_keeps_key_whitespace_and_decodes_references() {
        let tmp = tempfile::tempdir().unwrap();
        let app = make_app(&tmp);
        send(&app, "PUT", "/dws-bucket", &[], Body::empty()).await;
        for key in ["report", "report%20", "a%0Ab"] {
            send(&app, "PUT", &format!("/dws-bucket/{key}"), &[], "x").await;
        }
        let res = send(
            &app,
            "POST",
            "/dws-bucket?delete",
            &[],
            "<Delete><Quiet>true</Quiet><Object><Key>report </Key></Object><Object><Key>a&#10;b</Key></Object></Delete>",
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let _ = body_text(res).await;
        assert_eq!(send(&app, "HEAD", "/dws-bucket/report", &[], Body::empty()).await.status(), StatusCode::OK);
        assert_eq!(send(&app, "HEAD", "/dws-bucket/report%20", &[], Body::empty()).await.status(), StatusCode::NOT_FOUND);
        assert_eq!(send(&app, "HEAD", "/dws-bucket/a%0Ab", &[], Body::empty()).await.status(), StatusCode::NOT_FOUND);

        let too_many = format!("<Delete>{}</Delete>", "<Object><Key>k</Key></Object>".repeat(1001));
        let res = send(&app, "POST", "/dws-bucket?delete", &[], too_many).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(body_text(res).await.contains("MalformedXML"));
    }

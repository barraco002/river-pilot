#![allow(clippy::disallowed_methods)]

use std::sync::{Arc, Mutex};

use anyhow::Result;
use river_pilot_core::{
    app::{Core, Events, Install, NoopPlatform, State},
    config::{self, load, patch_file},
    store::Store,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct NoopEvents;
impl Events for NoopEvents {
    fn emit(&self, _name: &str, _payload: serde_json::Value) -> Result<()> {
        Ok(())
    }
}

#[test]
fn http1_only_sidecar_forces_http1_alpn_and_reloads_live() -> Result<()> {
    rustls_provider::install_default();

    let dir = tempfile::tempdir()?;
    let cfg_dir = dir.path().join("config");
    let data_dir = dir.path().join("data");
    fs_err::create_dir_all(&cfg_dir)?;
    fs_err::create_dir_all(&data_dir)?;
    let cfg_path = cfg_dir.join("config.toml");
    let sidecar = cfg_dir.join("http.toml");

    // Generate CA + leaf cert for 127.0.0.1 and configure env vars BEFORE
    // spawning any Tokio threads or loading rustls-provider's root cache.
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new())?;
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate()?;
    let ca_cert = ca_params.self_signed(&ca_key)?;
    let issuer = rcgen::Issuer::new(ca_params, ca_key);
    let leaf_key = rcgen::KeyPair::generate()?;
    let leaf_cert =
        rcgen::CertificateParams::new(vec!["127.0.0.1".to_owned(), "localhost".to_owned()])?
            .signed_by(&leaf_key, &issuer)?;
    let ca_pem_path = dir.path().join("ca.pem");
    let ca_b64 = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        ca_cert.der().as_ref(),
    );
    fs_err::write(
        &ca_pem_path,
        format!("-----BEGIN CERTIFICATE-----\n{ca_b64}\n-----END CERTIFICATE-----\n"),
    )?;

    // SAFETY: sole test in this binary, running on the main thread before any
    // Tokio runtime or background thread is created.
    unsafe {
        river_pilot_harness::fixture::unset_profile();
        std::env::set_var("RIVER_PILOT_CONFIG_DIR", &cfg_dir);
        std::env::set_var("SSL_CERT_FILE", &ca_pem_path);
        for key in [
            "SSL_CERT_DIR",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        ] {
            std::env::remove_var(key);
        }
    }
    assert_eq!(config::directory(), cfg_dir);

    // Default off when http.toml is absent; serialized config excludes `http`.
    let default_cfg = load(&cfg_path)?;
    assert!(!default_cfg.http.http1_only);
    assert!(serde_json::to_value(&default_cfg)?.get("http").is_none());

    // Unknown field in http.toml is rejected cleanly.
    fs_err::write(&sidecar, "unknownKey = true\n")?;
    let err = format!("{:#}", load(&cfg_path).unwrap_err());
    assert!(err.contains("http.toml"), "{err}");

    // Unrelated config.toml patches preserve http.toml and never write `http`
    // into config.toml (keeping config.toml rollback-readable).
    fs_err::write(&sidecar, "http1Only = true\n")?;
    let patched = patch_file(&cfg_path, json!({"keepAwake": false}))?;
    assert!(patched.http.http1_only);
    assert_eq!(fs_err::read_to_string(&sidecar)?, "http1Only = true\n");
    assert!(!fs_err::read_to_string(&cfg_path)?.contains("http1Only"));

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        // Real TLS server offering both `h2` and `http/1.1` over ALPN,
        // recording every connection's client-offered ALPN list.
        use tokio_rustls::rustls::{
            self,
            pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
        };
        let mut server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf_cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
            )?;
        server_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let server_cfg = Arc::new(server_cfg);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        type AlpnRecord = (Vec<Vec<u8>>, Option<Vec<u8>>);
        let seen_alpn: Arc<Mutex<Vec<AlpnRecord>>> = Arc::default();
        let alpn_notified = Arc::new(tokio::sync::Notify::new());
        let seen_clone = seen_alpn.clone();
        let notify_clone = alpn_notified.clone();
        let server_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let cfg = server_cfg.clone();
                let seen = seen_clone.clone();
                let notify = notify_clone.clone();
                tokio::spawn(async move {
                    let Ok(accepted) = tokio_rustls::LazyConfigAcceptor::new(
                        rustls::server::Acceptor::default(),
                        stream,
                    )
                    .await
                    else {
                        return;
                    };
                    let offered: Vec<Vec<u8>> = accepted
                        .client_hello()
                        .alpn()
                        .map(|it| it.map(|p| p.to_vec()).collect())
                        .unwrap_or_default();
                    let Ok(mut tls) = accepted.into_stream(cfg).await else {
                        return;
                    };
                    let negotiated = tls.get_ref().1.alpn_protocol().map(|p| p.to_vec());
                    seen.lock().unwrap().push((offered, negotiated.clone()));
                    notify.notify_waiters();
                    if negotiated.as_deref() == Some(b"http/1.1") {
                        let mut req = Vec::new();
                        let mut buf = [0u8; 4096];
                        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                            match tls.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => req.extend_from_slice(&buf[..n]),
                            }
                        }
                        let req_head = String::from_utf8_lossy(&req);
                        let resp = if req_head.starts_with("POST ") {
                            let body = concat!(
                                "event: response.output_item.done\n",
                                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}}\n\n",
                                "event: response.completed\n",
                                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[]}}\n\n",
                            );
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                        } else {
                            let body = r#"{"data":[{"id":"test-model"}]}"#;
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                        };
                        let _ = tls.write_all(resp.as_bytes()).await;
                        let _ = tls.shutdown().await;
                    }
                });
            }
        });

        fs_err::write(
            &cfg_path,
            format!(
                "defaultModel = \"local/test-model\"\n\
                 [harness]\n\
                 connectRetryMinutes = 0\n\
                 [[providers]]\n\
                 id = \"local\"\n\
                 api = \"responses\"\n\
                 baseUrl = \"https://{addr}/v1\"\n\
                 credential = \"none\"\n\
                 [providers.models]\n\
                 fixed = [\"test-model\"]\n"
            ),
        )?;
        let cfg = load(&cfg_path)?;
        assert!(cfg.http.http1_only);

        let store = Store::open(&data_dir.join("threads.db"))?;
        let install = Install {
            root: data_dir,
            resource_dir: dir.path().to_path_buf(),
            system_config_dir: cfg_dir.clone(),
            version: "test".to_owned(),
        };
        let core = Core::new(
            Arc::new(State::new(install, store, cfg, None)?),
            Arc::new(NoopEvents),
            Arc::new(NoopPlatform),
        );
        assert!(rustls_provider::http1_only());

        // On Linux, SSL_CERT_FILE is honored by rustls-native-certs so we prove
        // real HTTPS requests through both HttpClient and a cached RoutedClient
        // offer strictly ["http/1.1"] ALPN, succeed, and flip live on reload.
        #[cfg(all(unix, not(target_os = "android"), not(target_vendor = "apple")))]
        {
            use river_pilot_core::providers::RoutedClient;
            use river_pilot_harness::{
                AuthScheme, Credential, Endpoint, HttpClient, ResponsesClient, RetryPolicy,
                responses::Request,
            };

            let endpoint = Endpoint {
                base_url: format!("https://{addr}/v1"),
                auth: AuthScheme::Bearer,
                credential: Credential::Token("test-key".to_owned()),
            };

            // 1. http1Only = true: ALPN offers ONLY ["http/1.1"] and request succeeds.
            let models = HttpClient::new(endpoint, RetryPolicy::default())?
                .models()
                .await?;
            assert_eq!(models.len(), 1);
            assert_eq!(models[0].id, "test-model");
            {
                let recorded = seen_alpn.lock().unwrap();
                assert_eq!(recorded.len(), 1);
                assert_eq!(recorded[0].0, vec![b"http/1.1".to_vec()]);
                assert_eq!(recorded[0].1.as_deref(), Some(b"http/1.1".as_slice()));
            }

            // 2. Cached RoutedClient uses HTTP/1.1 and succeeds.
            let routed = RoutedClient::new(core.clone());
            let send_turn = || async {
                let (tx, _rx) = tokio::sync::mpsc::channel(16);
                routed
                    .stream(
                        &Request {
                            model: "local/test-model".to_owned(),
                            instructions: String::new(),
                            input: Vec::new(),
                            tools: Vec::new(),
                            effort: None,
                            thread: None,
                            tools_read_only: false,
                            force_tools_none: false,
                            web_search: None,
                        },
                        tx,
                    )
                    .await
            };
            let completion = send_turn().await?;
            assert_eq!(completion.items.len(), 1);
            {
                let recorded = seen_alpn.lock().unwrap();
                assert_eq!(recorded.len(), 2);
                assert_eq!(recorded[1].0, vec![b"http/1.1".to_vec()]);
                assert_eq!(recorded[1].1.as_deref(), Some(b"http/1.1".as_slice()));
            }

            // 3. Flip http.toml live to http1Only = false -> same RoutedClient
            //    invalidates its cached client and offers ["h2", "http/1.1"].
            fs_err::write(&sidecar, "http1Only = false\n")?;
            config::reload(&core);
            assert!(!rustls_provider::http1_only());
            let before_h2 = seen_alpn.lock().unwrap().len();
            let turn = send_turn();
            tokio::pin!(turn);
            let wait_alpn = async {
                loop {
                    let notified = alpn_notified.notified();
                    if seen_alpn.lock().unwrap().len() > before_h2 {
                        break;
                    }
                    notified.await;
                }
            };
            tokio::select! {
                _ = &mut turn => {}
                _ = wait_alpn => {}
            }
            {
                let recorded = seen_alpn.lock().unwrap();
                assert!(recorded.len() > before_h2);
                assert_eq!(
                    recorded[before_h2].0,
                    vec![b"h2".to_vec(), b"http/1.1".to_vec()]
                );
                assert_eq!(recorded[before_h2].1.as_deref(), Some(b"h2".as_slice()));
            }

            // 4. Flip http.toml live back to http1Only = true -> same RoutedClient
            //    switches back to strictly ["http/1.1"] and succeeds again.
            fs_err::write(&sidecar, "http1Only = true\n")?;
            config::reload(&core);
            assert!(rustls_provider::http1_only());
            let before_h1 = seen_alpn.lock().unwrap().len();
            let completion = send_turn().await?;
            assert_eq!(completion.items.len(), 1);
            {
                let recorded = seen_alpn.lock().unwrap();
                assert_eq!(recorded.len(), before_h1 + 1);
                assert_eq!(recorded[before_h1].0, vec![b"http/1.1".to_vec()]);
                assert_eq!(
                    recorded[before_h1].1.as_deref(),
                    Some(b"http/1.1".as_slice())
                );
            }
        }

        // Off Linux (macOS/Windows), rustls_provider::http_client_for does not
        // use tls_backend_preconfigured, so tls_danger_accept_invalid_certs
        // verifies ClientHello ALPN over the wire on those platforms too.
        #[cfg(not(all(unix, not(target_os = "android"), not(target_vendor = "apple"))))]
        {
            let h1_client = rustls_provider::http_client_for(true)
                .tls_danger_accept_invalid_certs(true)
                .build()?;
            let body = h1_client
                .get(format!("https://{addr}/v1/models"))
                .send()
                .await?
                .text()
                .await?;
            assert!(body.contains("test-model"), "{body}");
            {
                let recorded = seen_alpn.lock().unwrap();
                assert_eq!(recorded.len(), 1);
                assert_eq!(recorded[0].0, vec![b"http/1.1".to_vec()]);
                assert_eq!(recorded[0].1.as_deref(), Some(b"http/1.1".as_slice()));
            }
            let _ = &alpn_notified;
        }

        // Malformed http.toml on reload preserves the prior live setting.
        fs_err::write(&sidecar, "notValid = true\n")?;
        config::reload(&core);
        assert!(rustls_provider::http1_only());

        // Deleting http.toml resets http1_only back to false live on reload.
        fs_err::remove_file(&sidecar)?;
        config::reload(&core);
        assert!(!rustls_provider::http1_only());

        server_task.abort();
        Ok(())
    })
}

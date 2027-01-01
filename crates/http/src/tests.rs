//! Against servers of the tests' own, with certificates made here.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::ServerConfig;
use rustls::pki_types::PrivateKeyDer;
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep};
use tokio_rustls::TlsAcceptor;

use super::*;

/// A file of the test's own. Removed when dropped.
struct File(PathBuf);

impl File {
    fn new(text: &str) -> Self {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let name = format!("ostro_http_{}_{}.pem", std::process::id(), MADE.fetch_add(1, SeqCst));
        let file = Self(std::env::temp_dir().join(name));
        std::fs::write(&file.0, text).unwrap();
        file
    }
}

impl Drop for File {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

/// The certificate of an authority of the test's own, and a server's that it signed, for `localhost`.
fn certificates() -> (String, TlsAcceptor) {
    let mut params = CertificateParams::new(vec![]).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let authority = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let server = CertificateParams::new(vec!["localhost".into()]).unwrap().signed_by(&key, &authority).unwrap();
    let config = ServerConfig::builder_with_provider(ciphers()).with_safe_default_protocol_versions().unwrap();
    let key = PrivateKeyDer::try_from(key.serialize_der()).unwrap();
    let config = config.with_no_client_auth().with_single_cert(vec![server.der().clone()], key).unwrap();
    (authority.pem(), Arc::new(config).into())
}

/// Says what was asked, answers with `answer`, and then keeps the connection open.
async fn answer(mut stream: impl AsyncRead + AsyncWrite + Unpin, answer: String, asked: mpsc::UnboundedSender<String>) {
    let mut request = Vec::new();
    loop {
        let text = String::from_utf8_lossy(&request).to_lowercase();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
            if body.len() >= length.map_or(0, |length| length.parse().unwrap()) {
                break;
            }
        }
        if stream.read_buf(&mut request).await.unwrap() == 0 {
            return;
        }
    }
    asked.send(String::from_utf8(request).unwrap()).unwrap();
    drop(stream.write_all(answer.as_bytes()).await); // the client may have had enough of it
    drop(stream.flush().await);
    sleep(Duration::from_secs(60)).await;
}

/// The port of a server that gives this answer to every request, and what it is asked.
async fn serve(tls: Option<TlsAcceptor>, with: &str) -> (u16, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (asked, requests) = mpsc::unbounded_channel();
    let with = with.to_owned();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let (tls, with, asked) = (tls.clone(), with.clone(), asked.clone());
            tokio::spawn(async move {
                match tls {
                    None => answer(stream, with, asked).await,
                    // It fails where the client does not trust the certificate.
                    Some(tls) => {
                        if let Ok(stream) = tls.accept(stream).await {
                            answer(stream, with, asked).await;
                        }
                    }
                }
            });
        }
    });
    (port, requests)
}

fn ok(body: &str) -> String {
    format!("HTTP/1.1 200 OK\r\nx-said: yes\r\ncontent-length: {}\r\n\r\n{body}", body.len())
}

fn client() -> Client {
    Client::new(None).unwrap()
}

#[tokio::test]
async fn a_server_is_trusted_by_the_file_of_certificates_and_not_without_it() {
    let (authority, tls) = certificates();
    let (port, mut requests) = serve(Some(tls), &ok("hello")).await;
    let url = format!("https://localhost:{port}/a?b=c");
    // Another authority before it in the file, as in a bundle, and what is no certificate.
    let bundle = format!("# ours\n{}\n{}{authority}", certificates().0, KeyPair::generate().unwrap().public_key_pem());
    let file = File::new(&bundle);
    let trusting = Client::new(Some(&file.0)).unwrap();
    let answer = trusting.get(&url, &[]).await.unwrap();
    assert_eq!((answer.status, &answer.body[..]), (200, &b"hello"[..]));
    assert_eq!(answer.headers["x-said"], "yes");
    assert!(requests.recv().await.unwrap().starts_with("GET /a?b=c HTTP/1.1\r\n"));

    let file = File::new(&certificates().0);
    for client in [client(), Client::new(Some(&file.0)).unwrap()] {
        let refused = client.get(&url, &[]).await.unwrap_err().to_string();
        assert!(refused.contains("certificate"), "{refused}");
    }
    // The right authority, and another name than the certificate's.
    let refused = trusting.get(&format!("https://127.0.0.1:{port}/"), &[]).await.unwrap_err().to_string();
    assert!(refused.contains("certificate"), "{refused}");
    assert!(requests.try_recv().is_err(), "a server that is not trusted was sent a request");
}

#[test]
fn a_file_of_certificates_that_is_wrong_is_refused() {
    let good = certificates().0;
    let cut = &good[..good.len() / 2];
    let garbage = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    for (text, why) in [
        ("", "holds no certificate"),
        ("words", "holds no certificate"),
        (&*KeyPair::generate().unwrap().public_key_pem(), "holds no certificate"),
        (cut, "is not PEM"),
        (&*format!("{good}{cut}"), "is not PEM"),
        (garbage, "certificate 1"),
        (&*format!("{good}{garbage}"), "certificate 2"),
    ] {
        let said = Client::new(Some(&File::new(text).0)).err().unwrap().to_string();
        assert!(said.contains(why), "{text}: {said}");
    }
    assert!(Client::new(Some(Path::new("/nowhere/ca.pem"))).err().unwrap().to_string().contains("No such file"));
}

#[tokio::test]
async fn an_answer_that_does_not_come_or_does_not_end_in_time_is_given_up() {
    let within = Duration::from_millis(200);
    for begun in ["", "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhel"] {
        let (port, _requests) = serve(None, begun).await;
        let started = Instant::now();
        let fault = client().within(within).get(&format!("http://127.0.0.1:{port}"), &[]).await.unwrap_err();
        assert!(matches!(fault, Fault::Late(_)), "{fault}");
        assert!(started.elapsed() >= within && started.elapsed() < 20 * within, "{:?}", started.elapsed());
    }
}

#[tokio::test]
async fn an_answer_that_is_too_long_is_refused_and_not_cut() {
    // The second never ends, and says nothing of its length.
    let endless =
        format!("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n6\r\nhello!\r\n{}", "1\r\n.\r\n".repeat(9));
    for (answer, most) in [(ok("hello!"), 5), (endless, 5)] {
        let (port, _requests) = serve(None, &answer).await;
        let fault = client().at_most(most).get(&format!("http://127.0.0.1:{port}"), &[]).await.unwrap_err();
        assert!(matches!(fault, Fault::TooLong(5)), "{fault}");
    }
    let (port, _requests) = serve(None, &ok("hello")).await;
    assert_eq!(client().at_most(5).get(&format!("http://127.0.0.1:{port}"), &[]).await.unwrap().body, b"hello");
}

#[tokio::test]
async fn a_redirect_is_returned_as_it_is() {
    let (port, mut requests) =
        serve(None, "HTTP/1.1 302 Found\r\nlocation: /elsewhere\r\ncontent-length: 0\r\n\r\n").await;
    let answer = client().get(&format!("http://127.0.0.1:{port}/"), &[]).await.unwrap();
    assert_eq!((answer.status, answer.headers["location"].to_str().unwrap()), (302, "/elsewhere"));
    requests.recv().await.unwrap();
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn a_post_carries_its_json_and_headers() {
    let (port, mut requests) = serve(None, &ok("")).await;
    let url = format!("http://127.0.0.1:{port}");
    client().post_json(&url, &[("authorization", "Bearer x")], &json!({"a": "zo\u{eb}"})).await.unwrap();
    let request = requests.recv().await.unwrap();
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("POST / HTTP/1.1\r\n"), "{head}");
    for header in [&*format!("host: 127.0.0.1:{port}"), "authorization: Bearer x", "content-type: application/json"] {
        assert!(head.lines().any(|line| line == header), "{head}");
    }
    assert_eq!(body, "{\"a\":\"zo\u{eb}\"}");
    let fault = client().get(&url, &[("authorization", "Bearer SECRET\n")]).await.unwrap_err();
    assert!(matches!(fault, Fault::Unsendable(_)) && !fault.to_string().contains("SECRET"), "{fault}");
}

#[tokio::test]
async fn a_form_is_sent_as_forms_are() {
    let (port, mut requests) = serve(None, &ok("")).await;
    let url = format!("http://127.0.0.1:{port}/token");
    let fields =
        [("grant_type", "authorization_code"), ("redirect_uri", "https://a.example.com/b?c=d&e"), ("x", "\u{eb} +")];
    client().post_form(&url, &[("authorization", "Basic x")], &fields).await.unwrap();
    let request = requests.recv().await.unwrap();
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("POST /token HTTP/1.1\r\n"), "{head}");
    for header in ["authorization: Basic x", "content-type: application/x-www-form-urlencoded"] {
        assert!(head.lines().any(|line| line == header), "{head}");
    }
    let sent = "grant_type=authorization_code&redirect_uri=https%3A%2F%2Fa.example.com%2Fb%3Fc%3Dd%26e&x=%C3%AB+%2B";
    assert_eq!(body, sent);
}

#[test]
fn a_url_is_one_of_http_or_https_with_a_host_and_nothing_secret() {
    assert!(is_https("https://sso.example.com/realms/main").unwrap());
    assert!(is_https("https://[::1]:8443").unwrap());
    assert!(!is_https("http://127.0.0.1:8080/keys?a=b").unwrap());
    for wrong in [
        "",
        "sso.example.com",
        "/keys",
        "ftp://sso.example.com",
        "https://",
        "https:///keys",
        "https://SECRET@sso.example.com",
        "https://sso.example.com:SECRET",
        "https://sso.example.com:",
        "https://sso.example.com:65536",
        "https://sso example.com",
    ] {
        let said = is_https(wrong).unwrap_err().to_string();
        assert!(!said.contains("SECRET"), "{said}");
    }
}

//! TLS for mail: the shared trust store from [`pim_commons::tls`], plus SMTP's parameters.

pub use pim_commons::tls::*;

/// lettre's TLS parameters for an SMTP server at `domain`, trusting only [`roots`].
pub fn smtp_tls_parameters(
    domain: &str,
) -> anyhow::Result<lettre::transport::smtp::client::TlsParameters> {
    use lettre::transport::smtp::client::{Certificate, CertificateStore, TlsParameters};
    let mut builder =
        TlsParameters::builder(domain.to_owned()).certificate_store(CertificateStore::None);
    for c in roots() {
        builder = builder.add_root_certificate(Certificate::from_der(c.to_vec())?);
    }
    Ok(builder.build_rustls()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_rustls::rustls;

    /// Real handshakes (no login) with every endpoint the presets use, through the
    /// same TLS setup the app uses. Needs network: `cargo test -- --ignored`.
    #[tokio::test]
    #[ignore = "needs network"]
    async fn provider_endpoints_verify_with_our_roots() {
        use lettre::{AsyncSmtpTransport, Tokio1Executor, transport::smtp::client::Tls};
        init();
        for host in ["imap.mail.me.com", "imap.gmail.com"] {
            let tcp = tokio::net::TcpStream::connect((host, 993))
                .await
                .unwrap();
            tokio_rustls::TlsConnector::from(client_config())
                .connect(rustls::pki_types::ServerName::try_from(host).unwrap(), tcp)
                .await
                .unwrap_or_else(|e| panic!("{host}: {e}"));
        }
        for (host, port, tls) in [
            (
                "smtp.mail.me.com",
                587,
                Tls::Required(smtp_tls_parameters("smtp.mail.me.com").unwrap()),
            ),
            (
                "smtp.gmail.com",
                465,
                Tls::Wrapper(smtp_tls_parameters("smtp.gmail.com").unwrap()),
            ),
        ] {
            let ok = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(host)
                .port(port)
                .tls(tls)
                .build::<Tokio1Executor>()
                .test_connection()
                .await
                .unwrap_or_else(|e| panic!("{host}: {e}"));
            assert!(ok, "{host}");
        }
        http_client()
            .unwrap()
            .get("https://oauth2.googleapis.com/")
            .send()
            .await
            .expect("oauth2.googleapis.com");
    }
}

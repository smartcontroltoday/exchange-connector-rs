//! The only hosts this crate can talk to.
//!
//! An origin can be created only through the checks in this file, and every
//! request is built from an origin, so a production host cannot be configured.

use std::{fmt, net::SocketAddr};

use thiserror::Error;
use url::{Host, Url};

const REST_HOSTS: &[&str] = &["testnet.binance.vision", "api1.testnet.binance.vision"];
const WS_API_HOSTS: &[&str] = &["ws-api.testnet.binance.vision"];
const STREAM_HOSTS: &[&str] = &["stream.testnet.binance.vision"];

/// An address is not on the allowlist.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("endpoint refused: {0}")]
pub struct EndpointError(String);

/// A checked scheme, host and port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Origin {
    scheme: &'static str,
    host: String,
    port: u16,
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}:{}", self.scheme, self.host, self.port)
    }
}

#[derive(Clone, Copy)]
enum Role {
    Rest,
    WsApi,
    Stream,
}

impl Role {
    /// Encrypted scheme, plain scheme, hosts, ports.
    fn rules(self) -> (&'static str, &'static str, &'static [&'static str], &'static [u16]) {
        match self {
            Role::Rest => ("https", "http", REST_HOSTS, &[443]),
            Role::WsApi => ("wss", "ws", WS_API_HOSTS, &[443, 9443]),
            Role::Stream => ("wss", "ws", STREAM_HOSTS, &[443, 9443]),
        }
    }

    fn parse(self, text: &str) -> Result<Origin, EndpointError> {
        let refuse = |why: &str| Err(EndpointError(format!("{text:?}: {why}")));
        let Ok(url) = Url::parse(text) else { return refuse("not a URL") };
        if !url.username().is_empty() || url.password().is_some() {
            return refuse("user info is not allowed");
        }
        if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
            return refuse("give only scheme, host and port; the paths are fixed");
        }
        let (secure, plain, hosts, ports) = self.rules();
        let Some(port) = url.port_or_known_default() else { return refuse("no port") };
        match url.host() {
            Some(Host::Domain(name)) => {
                if url.scheme() != secure {
                    return refuse("testnet hosts need an encrypted scheme");
                }
                if !hosts.contains(&name) {
                    return refuse("not a Binance Spot Testnet host for this API");
                }
                if !ports.contains(&port) {
                    return refuse("not a documented port");
                }
                Ok(Origin { scheme: secure, host: name.to_owned(), port })
            }
            // Loopback is for the mock server. Only IP literals: a name such as
            // "localhost" could be resolved to anything.
            Some(Host::Ipv4(ip)) if ip.is_loopback() && url.scheme() == plain => {
                Ok(Origin { scheme: plain, host: ip.to_string(), port })
            }
            Some(Host::Ipv6(ip)) if ip.is_loopback() && url.scheme() == plain => {
                Ok(Origin { scheme: plain, host: format!("[{ip}]"), port })
            }
            _ => refuse("only the Spot Testnet and plain loopback addresses are allowed"),
        }
    }
}

/// Addresses of the three APIs the connector uses.
///
/// Accepted are the documented Binance Spot Testnet hosts, and loopback IP
/// addresses for a local mock server. Everything else is an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoints {
    pub(crate) rest: Origin,
    pub(crate) ws_api: Origin,
    pub(crate) stream: Origin,
}

impl Endpoints {
    /// The Binance Spot Testnet.
    #[must_use]
    pub fn testnet() -> Self {
        let wss = |host: &str| Origin { scheme: "wss", host: host.to_owned(), port: 443 };
        Self {
            rest: Origin { scheme: "https", host: REST_HOSTS[0].to_owned(), port: 443 },
            ws_api: wss(WS_API_HOSTS[0]),
            stream: wss(STREAM_HOSTS[0]),
        }
    }

    /// A mock venue on this machine.
    ///
    /// # Errors
    /// Fails if an address is not a loopback address.
    pub fn loopback(rest: SocketAddr, ws: SocketAddr) -> Result<Self, EndpointError> {
        let ws = format!("ws://{ws}");
        Self::custom(&format!("http://{rest}"), &ws, &ws)
    }

    /// Chooses each origin separately, for example `https://api1.testnet.binance.vision`.
    /// Only scheme, host and port; the paths are fixed.
    ///
    /// # Errors
    /// Fails for everything that is not on the allowlist.
    pub fn custom(rest: &str, ws_api: &str, stream: &str) -> Result<Self, EndpointError> {
        Ok(Self {
            rest: Role::Rest.parse(rest)?,
            ws_api: Role::WsApi.parse(ws_api)?,
            stream: Role::Stream.parse(stream)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REST: &str = "https://testnet.binance.vision";
    const WS_API: &str = "wss://ws-api.testnet.binance.vision";
    const STREAM: &str = "wss://stream.testnet.binance.vision";

    #[test]
    fn testnet_hosts_are_accepted_and_equal_the_default() {
        assert_eq!(Endpoints::custom(REST, WS_API, STREAM).unwrap(), Endpoints::testnet());
        assert!(Endpoints::custom("https://api1.testnet.binance.vision/", WS_API, STREAM).is_ok());
        let alternative = "wss://ws-api.testnet.binance.vision:9443";
        assert!(Endpoints::custom(REST, alternative, STREAM).is_ok());
    }

    #[test]
    fn production_hosts_are_refused_for_every_api() {
        for host in [
            "api.binance.com",
            "api1.binance.com",
            "api2.binance.com",
            "api3.binance.com",
            "api4.binance.com",
            "api-gcp.binance.com",
            "data-api.binance.vision",
            "data-stream.binance.vision",
            "ws-api.binance.com",
            "stream.binance.com",
            "api.binance.us",
        ] {
            for suffix in ["", ":443", ":9443"] {
                let https = format!("https://{host}{suffix}");
                let wss = format!("wss://{host}{suffix}");
                assert!(Endpoints::custom(&https, WS_API, STREAM).is_err(), "{https}");
                assert!(Endpoints::custom(REST, &wss, STREAM).is_err(), "{wss}");
                assert!(Endpoints::custom(REST, WS_API, &wss).is_err(), "{wss}");
            }
        }
    }

    #[test]
    fn look_alike_addresses_are_refused() {
        for url in [
            "https://testnet.binance.vision.example.com",
            "https://testnet-binance.vision",
            "https://xtestnet.binance.vision",
            "https://testnet.binance.vision@api.binance.com",
            "https://user:pass@testnet.binance.vision",
            "https://api.binance.com/testnet.binance.vision",
            "https://api.binance.com?https://testnet.binance.vision",
            "https://api.binance.com#testnet.binance.vision",
            "https://api.binance.com\\@testnet.binance.vision",
            "https://testnet.binance.vision/api/../..//api.binance.com",
            "https://testnet.binance.vision.",
            "https://testnet.binance.visi\u{43e}n",
            "https://testnet%2ebinance%2evision.example.com",
            "https://testnet.binance.vision:8443",
            "https://testnet.binance.vision:0",
            "http://testnet.binance.vision",
            "https://ws-api.testnet.binance.vision",
            "ftp://testnet.binance.vision",
            "testnet.binance.vision",
            "",
        ] {
            assert!(Endpoints::custom(url, WS_API, STREAM).is_err(), "{url}");
        }
        // The stream host is not the WebSocket API host, and plain ws is refused.
        assert!(Endpoints::custom(REST, STREAM, STREAM).is_err());
        assert!(Endpoints::custom(REST, WS_API, WS_API).is_err());
        assert!(Endpoints::custom(REST, WS_API, "ws://stream.testnet.binance.vision").is_err());
    }

    #[test]
    fn only_literal_loopback_addresses_are_local() {
        let ok = |url: &str| Endpoints::custom(url, WS_API, STREAM).is_ok();
        assert!(ok("http://127.0.0.1:8080"));
        assert!(ok("http://[::1]:8080"));
        for url in [
            "http://localhost:8080",
            "http://127.0.0.1.nip.io",
            "http://10.0.0.1",
            "http://192.168.1.1",
            "http://0.0.0.0:80",
            "http://[::ffff:127.0.0.1]:80",
            "http://169.254.169.254",
            "https://127.0.0.1",
        ] {
            assert!(!ok(url), "{url}");
        }
        assert!(
            Endpoints::loopback(([10, 0, 0, 1], 1).into(), ([127, 0, 0, 1], 1).into()).is_err()
        );
    }
}

// Ported from librespot-java. Relicensed under MIT with permission.

// Known scopes:
//   ugc-image-upload, playlist-read-collaborative, playlist-modify-private,
//   playlist-modify-public, playlist-read-private, user-read-playback-position,
//   user-read-recently-played, user-top-read, user-modify-playback-state,
//   user-read-currently-playing, user-read-playback-state, user-read-private, user-read-email,
//   user-library-modify, user-library-read, user-follow-modify, user-follow-read, streaming,
//   app-remote-control

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::OnceCell;

use serde::Deserialize;
use thiserror::Error;

use crate::Error;

component! {
    TokenProvider : TokenProviderInner {
        tokens: Vec<Token> = vec![],
    }
}

#[derive(Debug, Error)]
pub enum TokenError {
    #[error("no tokens available")]
    Empty,
}

impl From<TokenError> for Error {
    fn from(err: TokenError) -> Self {
        Error::unavailable(err)
    }
}

#[derive(Clone, Debug)]
pub struct Token {
    pub access_token: String,
    pub expires_in: Duration,
    pub token_type: String,
    pub scopes: Vec<String>,
    pub timestamp: SystemTime,
}

type TokenResult = Result<Token, (crate::error::ErrorKind, String)>;

/// One refresh per session and token type. A failed attempt wakes its
/// waiters with the same error, but a subsequent request can retry.
#[derive(Clone, Default)]
pub(crate) struct TokenCache(Arc<OnceCell<TokenResult>>);

impl TokenCache {
    // Called under the component lock. Await only after releasing it.
    pub(crate) fn current(&mut self) -> Self {
        if self
            .0
            .get()
            .is_some_and(|result| !matches!(result, Ok(token) if !token.is_expired()))
        {
            *self = Self::default();
        }
        self.clone()
    }

    pub(crate) async fn get<F: Future<Output = Result<Token, Error>>>(
        &self,
        refresh: impl FnOnce() -> F,
    ) -> Result<&Token, Error> {
        let mut original = None;
        let result = self
            .0
            .get_or_init(|| async {
                refresh().await.map_err(|error| {
                    let info = (error.kind, error.error.to_string());
                    original = Some(error);
                    info
                })
            })
            .await;
        // The initiator keeps the concrete source. Waiters get the same kind and detail.
        result
            .as_ref()
            .map_err(|(kind, detail)| original.unwrap_or_else(|| Error::new(*kind, detail.clone())))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokenData {
    access_token: String,
    expires_in: u64,
    token_type: String,
    scope: Vec<String>,
}

impl TokenProvider {
    fn find_token(&self, scopes: Vec<&str>) -> Option<usize> {
        self.lock(|inner| {
            (0..inner.tokens.len()).find(|&i| inner.tokens[i].in_scopes(scopes.clone()))
        })
    }

    // Not all combinations of scopes and client ID are allowed.
    // Depending on the client ID currently used, the function may return an error for specific scopes.
    // In this case get_token_with_client_id() can be used, where an appropriate client ID can be provided.
    // scopes must be comma-separated
    pub async fn get_token(&self, scopes: &str) -> Result<Token, Error> {
        let client_id = self.session().client_id();
        self.get_token_with_client_id(scopes, &client_id).await
    }

    pub async fn get_token_with_client_id(
        &self,
        scopes: &str,
        client_id: &str,
    ) -> Result<Token, Error> {
        if client_id.is_empty() {
            return Err(Error::invalid_argument("Client ID cannot be empty"));
        }

        if let Some(index) = self.find_token(scopes.split(',').collect()) {
            let cached_token = self.lock(|inner| inner.tokens[index].clone());
            if cached_token.is_expired() {
                self.lock(|inner| inner.tokens.remove(index));
            } else {
                return Ok(cached_token);
            }
        }

        trace!(
            "Requested token in scopes {scopes:?} unavailable or expired, requesting new token."
        );

        let query_uri = format!(
            "hm://keymaster/token/authenticated?scope={}&client_id={}&device_id={}",
            scopes,
            client_id,
            self.session().device_id(),
        );
        let request = self.session().mercury().get(query_uri)?;
        let response = request.await?;
        let data = response.payload.first().ok_or(TokenError::Empty)?.to_vec();
        let token = Token::from_json(String::from_utf8(data)?)?;
        trace!("Got token: {token:#?}");
        self.lock(|inner| inner.tokens.push(token.clone()));
        Ok(token)
    }
}

impl Token {
    const EXPIRY_THRESHOLD: Duration = Duration::from_secs(10);

    pub fn from_json(body: String) -> Result<Self, Error> {
        let data: TokenData = serde_json::from_slice(body.as_ref())?;
        Ok(Self {
            access_token: data.access_token,
            expires_in: Duration::from_secs(data.expires_in),
            token_type: data.token_type,
            scopes: data.scope,
            timestamp: SystemTime::now(),
        })
    }

    pub fn is_expired(&self) -> bool {
        self.timestamp + self.expires_in.saturating_sub(Self::EXPIRY_THRESHOLD) < SystemTime::now()
    }

    pub fn in_scope(&self, scope: &str) -> bool {
        for s in &self.scopes {
            if *s == scope {
                return true;
            }
        }
        false
    }

    pub fn in_scopes(&self, scopes: Vec<&str>) -> bool {
        for s in scopes {
            if !self.in_scope(s) {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::pending, time::UNIX_EPOCH};

    fn token() -> Token {
        Token {
            access_token: "fixture".into(),
            expires_in: Duration::from_secs(3600),
            token_type: "Bearer".into(),
            scopes: Vec::new(),
            timestamp: SystemTime::now(),
        }
    }

    #[tokio::test]
    async fn concurrent_callers_and_later_hits_share_a_single_refresh() {
        let mut cache = TokenCache::default();
        let calls = Cell::new(0);
        let fetch = || async {
            calls.set(calls.get() + 1);
            tokio::task::yield_now().await;
            Ok(token())
        };
        let first = cache.current();
        let second = cache.current();
        let (a, b) = tokio::join!(first.get(fetch), second.get(fetch));
        assert!(std::ptr::eq(a.unwrap(), b.unwrap()));
        assert_eq!(
            cache.current().get(fetch).await.unwrap().access_token,
            "fixture"
        );
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test]
    async fn failures_reach_all_waiters_without_caching_a_failure_for_the_next_request() {
        let mut cache = TokenCache::default();
        let calls = Cell::new(0);
        let fail = || async {
            calls.set(calls.get() + 1);
            tokio::task::yield_now().await;
            Err(Error::unavailable("offline"))
        };
        let first = cache.current();
        let second = cache.current();
        let (a, b) = tokio::join!(first.get(fail), second.get(fail));
        let (a, b) = (a.unwrap_err(), b.unwrap_err());
        assert_eq!(calls.get(), 1);
        assert_eq!(a.kind, b.kind);
        assert_eq!(a.to_string(), b.to_string());
        assert!(cache.current().get(|| async { Ok(token()) }).await.is_ok());
    }

    #[tokio::test]
    async fn a_cancelled_refresh_can_be_restarted_and_expired_tokens_are_replaced() {
        let mut cache = TokenCache::default();
        let first = cache.current();
        let mut task = Box::pin(first.get(pending));
        assert!(
            task.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        drop(task);
        let expired = first
            .get(|| async {
                Ok(Token {
                    timestamp: UNIX_EPOCH,
                    ..token()
                })
            })
            .await
            .unwrap();
        assert!(expired.is_expired());
        let next = cache.current();
        assert!(
            !next
                .get(|| async { Ok(token()) })
                .await
                .unwrap()
                .is_expired()
        );
    }
}

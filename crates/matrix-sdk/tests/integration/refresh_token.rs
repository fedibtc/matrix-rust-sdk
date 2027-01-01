use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use assert_matches::assert_matches;
use futures_util::FutureExt;
use matrix_sdk::{
    Client, HttpError, RefreshTokenError, SessionChange, SessionTokens,
    authentication::{matrix::MatrixSession, oauth::OAuthError},
    config::RequestConfig,
    executor::spawn,
    store::RoomLoadSettings,
    test_utils::{
        client::{
            mock_prev_session_tokens_with_refresh, mock_session_meta,
            mock_session_tokens_with_refresh, oauth::mock_session,
        },
        logged_in_client_with_server,
        mocks::{LoginResponseTemplate200, MatrixMockServer},
        no_retry_test_client_with_server, test_client_builder_with_server,
    },
};
use matrix_sdk_test::{async_test, test_json};
use ruma::{
    api::{
        MatrixVersion,
        client::{
            account::register,
            session::login,
            uiaa::{MatrixUserIdentifier, UserIdentifier},
        },
        error::{ErrorKind, UnknownTokenErrorData},
    },
    assign, owned_device_id, owned_user_id,
};
use serde_json::json;
use strass::assert_let;
use tokio::sync::{broadcast::error::TryRecvError, mpsc};
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{body_partial_json, header, method, path, path_regex},
};

fn session() -> MatrixSession {
    MatrixSession {
        meta: mock_session_meta(),
        tokens: SessionTokens {
            access_token: "1234".to_owned(),
            refresh_token: Some("abcd".to_owned()),
        },
    }
}

fn session_without_refresh_token() -> MatrixSession {
    MatrixSession {
        meta: mock_session_meta(),
        tokens: SessionTokens { access_token: "1234".to_owned(), refresh_token: None },
    }
}

#[async_test]
async fn test_login_username_refresh_token() {
    let server = MatrixMockServer::new().await;
    server
        .mock_login()
        .body_matches_partial_json(json!({"refresh_token": true}))
        .ok_with(
            LoginResponseTemplate200::new(
                "abc123",
                owned_device_id!("GHTYAJCE"),
                owned_user_id!("@cheeky_monkey:matrix.org"),
            )
            .expires_in(Duration::from_millis(432000000))
            .refresh_token("zyx987"),
        )
        .mount()
        .await;

    let client = server.client_builder().unlogged().build().await;

    let res = client
        .matrix_auth()
        .login_username("example", "wordpass")
        .request_refresh_token()
        .send()
        .await
        .unwrap();

    assert!(client.is_active(), "Client should be active");
    res.refresh_token.unwrap();
}

#[async_test]
#[cfg(feature = "sso-login")]
async fn test_login_sso_refresh_token() {
    let (client, server) = no_retry_test_client_with_server().await;

    Mock::given(method("POST"))
        .and(path("/_matrix/client/r0/login"))
        .and(body_partial_json(json!({
            "refresh_token": true,
        })))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(&*test_json::LOGIN_WITH_REFRESH_TOKEN),
        )
        .mount(&server)
        .await;

    let idp = ruma::api::client::session::get_login_types::v3::IdentityProvider::new(
        "some-id".to_owned(),
        "idp-name".to_owned(),
    );
    let res = client
        .matrix_auth()
        .login_sso(|sso_url| async move {
            let sso_url = url::Url::parse(&sso_url).unwrap();

            let (_, redirect) =
                sso_url.query_pairs().find(|(key, _)| key == "redirectUrl").unwrap();

            let mut redirect_url = url::Url::parse(&redirect).unwrap();
            redirect_url.set_query(Some("loginToken=tinytoken"));

            reqwest::get(redirect_url.to_string()).await.unwrap();

            Ok(())
        })
        .identity_provider_id(&idp.id)
        .request_refresh_token()
        .await
        .unwrap();

    assert!(client.is_active(), "Client should be active");
    res.refresh_token.unwrap();
}

#[async_test]
async fn test_register_refresh_token() {
    let (client, server) = no_retry_test_client_with_server().await;

    Mock::given(method("POST"))
        .and(path("/_matrix/client/r0/register"))
        .and(body_partial_json(json!({
            "refresh_token": true,
        })))
        .respond_with(
            // Successful registration response is the same as for login, if
            // `inhibit_login` is `false`.
            ResponseTemplate::new(200).set_body_json(&*test_json::LOGIN_WITH_REFRESH_TOKEN),
        )
        .mount(&server)
        .await;

    let req = assign!(register::v3::Request::new(), {
        username: Some("user".to_owned()),
        password: Some("password".to_owned()),
        auth: None,
        refresh_token: true,
    });

    let res = client.matrix_auth().register(req).await.unwrap();

    res.refresh_token.unwrap();
}

#[async_test]
async fn test_no_refresh_token() {
    let (client, server) = logged_in_client_with_server().await;

    // Refresh token doesn't change.
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(0)
        .mount(&server)
        .await;

    let res = client.refresh_access_token().await;
    assert_matches!(res, Err(RefreshTokenError::RefreshTokenRequired));
}

#[async_test]
async fn test_refresh_token() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let num_save_session_callback_calls = Arc::new(Mutex::new(0));
    client
        .set_session_callbacks(Box::new(|_| panic!("reload session never called")), {
            let num_save_session_callback_calls = num_save_session_callback_calls.clone();
            Box::new(move |_client| {
                *num_save_session_callback_calls.lock().unwrap() += 1;
                Ok(())
            })
        })
        .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    assert_eq!(*num_save_session_callback_calls.lock().unwrap(), 0);
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));

    let tokens = client.session_tokens().unwrap();
    assert_eq!(tokens.access_token, "1234");
    assert_eq!(tokens.refresh_token.as_deref(), Some("abcd"));

    // Refresh token doesn't change.
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .and(body_partial_json(json!({
            "refresh_token": "abcd",
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .up_to_n_times(1)
        .mount(&server)
        .await;

    auth.refresh_access_token().await.unwrap();
    let tokens = client.session_tokens().unwrap();
    assert_eq!(tokens.access_token, "5678");
    assert_eq!(tokens.refresh_token.as_deref(), Some("abcd"));
    assert_eq!(*num_save_session_callback_calls.lock().unwrap(), 1);
    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));

    // Refresh token changes.
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .and(body_partial_json(json!({
            "refresh_token": "abcd",
        })))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN_WITH_REFRESH_TOKEN),
        )
        .mount(&server)
        .await;

    auth.refresh_access_token().await.unwrap();
    let tokens = client.session_tokens().unwrap();
    assert_eq!(tokens.access_token, "9012");
    assert_eq!(tokens.refresh_token.as_deref(), Some("wxyz"));
    assert_eq!(*num_save_session_callback_calls.lock().unwrap(), 2);
    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));

    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

#[async_test]
async fn test_refresh_token_not_handled() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(0)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .mount(&server)
        .await;

    let res = client.whoami().await.unwrap_err();
    assert_matches!(res.client_api_error_kind(), Some(ErrorKind::UnknownToken { .. }));
}

#[async_test]
async fn test_refresh_token_handled_success() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(1)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    client.whoami().await.unwrap();

    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

#[async_test]
async fn test_refresh_token_handled_failure() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(0)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    let res = client.whoami().await;
    assert_let!(Err(HttpError::RefreshToken(RefreshTokenError::MatrixAuth(http_err))) = res);
    assert_matches!(
        http_err.client_api_error_kind(),
        Some(ErrorKind::UnknownToken(UnknownTokenErrorData { soft_logout: true, .. }))
    );

    assert_matches!(
        session_changes.try_recv(),
        Ok(SessionChange::UnknownToken(UnknownTokenErrorData { soft_logout: true, .. }))
    );
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

async fn test_refresh_token_handled_by_reauth_callback_without_refresh_token() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    auth.restore_session(session_without_refresh_token(), RoomLoadSettings::default())
        .await
        .unwrap();

    let num_save_session_callback_calls = Arc::new(Mutex::new(0));
    client
        .set_session_callbacks(Box::new(|_| panic!("reload session never called")), {
            let num_save_session_callback_calls = num_save_session_callback_calls.clone();
            Box::new(move |_client| {
                *num_save_session_callback_calls.lock().unwrap() += 1;
                Ok(())
            })
        })
        .unwrap();

    auth.set_session_reauth_callback(|_| async {
        Ok::<_, std::io::Error>(assign!(
            login::v3::Request::new(login::v3::LoginInfo::Password(login::v3::Password::new(
                UserIdentifier::Matrix(MatrixUserIdentifier::new("example".into())),
                "wordpass".to_owned(),
            ))),
            {
                refresh_token: true,
            }
        ))
    })
    .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(0)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path_regex(r"^/_matrix/client/(r0|v3)/login$"))
        .and(body_partial_json(json!({
            "device_id": "DEVICEID",
            "refresh_token": true,
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "5678",
            "device_id": "DEVICEID",
            "refresh_token": "wxyz",
            "user_id": "@example:localhost",
        })))
        .expect(1)
        .named("`POST /login` reauth")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    client.whoami().await.unwrap();

    assert_eq!(
        client.session_tokens(),
        Some(SessionTokens {
            access_token: "5678".to_owned(),
            refresh_token: Some("wxyz".to_owned()),
        })
    );
    assert_eq!(*num_save_session_callback_calls.lock().unwrap(), 1);
    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

async fn test_refresh_token_handled_by_reauth_callback_without_requesting_refresh_token() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    auth.restore_session(session_without_refresh_token(), RoomLoadSettings::default())
        .await
        .unwrap();

    auth.set_session_reauth_callback(|_| async {
        Ok::<_, std::io::Error>(assign!(
            login::v3::Request::new(login::v3::LoginInfo::Password(login::v3::Password::new(
                UserIdentifier::Matrix(MatrixUserIdentifier::new("example".into())),
                "wordpass".to_owned(),
            ))),
            {
                initial_device_display_name: Some("Reauth device".to_owned()),
                refresh_token: false,
            }
        ))
    })
    .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(0)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path_regex(r"^/_matrix/client/(r0|v3)/login$"))
        .and(|request: &wiremock::Request| {
            let body: serde_json::Value = request.body_json().unwrap();
            assert_eq!(body.get("device_id"), Some(&json!("DEVICEID")));
            assert_eq!(body.get("initial_device_display_name"), Some(&json!("Reauth device")));
            assert!(
                body.get("refresh_token").is_none(),
                "refresh_token=false should be omitted from the wire format"
            );
            true
        })
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "5678",
            "device_id": "DEVICEID",
            "user_id": "@example:localhost",
        })))
        .expect(1)
        .named("`POST /login` reauth without refresh token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    client.whoami().await.unwrap();

    assert_eq!(
        client.session_tokens(),
        Some(SessionTokens { access_token: "5678".to_owned(), refresh_token: None })
    );
    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

async fn test_refresh_token_handled_by_reauth_callback_after_refresh_token_failure() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    auth.restore_session(session(), RoomLoadSettings::default()).await.unwrap();

    auth.set_session_reauth_callback(|_| async {
        Ok::<_, std::io::Error>(assign!(
            login::v3::Request::new(login::v3::LoginInfo::Password(login::v3::Password::new(
                UserIdentifier::Matrix(MatrixUserIdentifier::new("example".into())),
                "wordpass".to_owned(),
            ))),
            {
                refresh_token: true,
            }
        ))
    })
    .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path_regex(r"^/_matrix/client/(r0|v3)/login$"))
        .and(body_partial_json(json!({
            "device_id": "DEVICEID",
            "refresh_token": true,
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "5678",
            "device_id": "DEVICEID",
            "refresh_token": "wxyz",
            "user_id": "@example:localhost",
        })))
        .expect(1)
        .named("`POST /login` reauth")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    client.whoami().await.unwrap();

    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

async fn test_refresh_token_handled_by_reauth_callback_after_expired_refresh_token_failure() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    auth.restore_session(session(), RoomLoadSettings::default()).await.unwrap();

    auth.set_session_reauth_callback(|_| async {
        Ok::<_, std::io::Error>(assign!(
            login::v3::Request::new(login::v3::LoginInfo::Password(login::v3::Password::new(
                UserIdentifier::Matrix(MatrixUserIdentifier::new("example".into())),
                "wordpass".to_owned(),
            ))),
            {
                refresh_token: true,
            }
        ))
    })
    .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(403).set_body_json(json!({
            "errcode": "M_FORBIDDEN",
            "error": "The supplied refresh token has expired",
        })))
        .expect(1)
        .named("`POST /refresh` expired refresh token")
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path_regex(r"^/_matrix/client/(r0|v3)/login$"))
        .and(body_partial_json(json!({
            "device_id": "DEVICEID",
            "refresh_token": true,
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "5678",
            "device_id": "DEVICEID",
            "refresh_token": "wxyz",
            "user_id": "@example:localhost",
        })))
        .expect(1)
        .named("`POST /login` reauth")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    client.whoami().await.unwrap();

    assert_eq!(session_changes.try_recv(), Ok(SessionChange::TokensRefreshed));
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

async fn test_refresh_token_reauth_callback_mismatch() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    auth.restore_session(session_without_refresh_token(), RoomLoadSettings::default())
        .await
        .unwrap();

    auth.set_session_reauth_callback(|_| async {
        Ok::<_, std::io::Error>(assign!(
            login::v3::Request::new(login::v3::LoginInfo::Password(login::v3::Password::new(
                UserIdentifier::Matrix(MatrixUserIdentifier::new("example".into())),
                "wordpass".to_owned(),
            ))),
            {
                refresh_token: true,
            }
        ))
    })
    .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path_regex(r"^/_matrix/client/(r0|v3)/login$"))
        .and(body_partial_json(json!({
            "device_id": "DEVICEID",
            "refresh_token": true,
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "5678",
            "device_id": "OTHERDEVICE",
            "refresh_token": "wxyz",
            "user_id": "@example:localhost",
        })))
        .expect(1)
        .named("`POST /login` reauth mismatch")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(0)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    let res = client.whoami().await;
    assert_let!(
        Err(HttpError::RefreshToken(RefreshTokenError::SessionMismatch {
            expected_user_id,
            expected_device_id,
            got_user_id,
            got_device_id,
        })) = res
    );
    assert_eq!(expected_user_id, "@example:localhost");
    assert_eq!(expected_device_id, "DEVICEID");
    assert_eq!(got_user_id, "@example:localhost");
    assert_eq!(got_device_id, "OTHERDEVICE");

    assert_matches!(
        session_changes.try_recv(),
        Ok(SessionChange::UnknownToken(UnknownTokenErrorData { soft_logout: true, .. }))
    );
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

#[async_test]
async fn test_refresh_token_transient_failure_is_not_a_logout() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(502))
        .expect(1)
        .named("`POST /refresh` bad gateway")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(1)
        .named("`GET /whoami`")
        .mount(&server)
        .await;

    let res = client.whoami().await;
    assert_let!(Err(HttpError::RefreshToken(RefreshTokenError::MatrixAuth(_))) = res);

    // The refresh never reached a verdict, so the session is not over.
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));
}

#[async_test]
async fn test_refresh_token_handled_multi_success() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(&*test_json::REFRESH_TOKEN)
                .set_delay(Duration::from_secs(1)),
        )
        .expect(1)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(3)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(3)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    let (sender, mut receiver) = mpsc::channel::<()>(3);
    let client_clone = client.clone();
    let sender_clone = sender.clone();
    spawn(async move {
        client_clone.whoami().await.unwrap();
        sender_clone.try_send(()).unwrap();
    });
    let client_clone = client.clone();
    let sender_clone = sender.clone();
    spawn(async move {
        client_clone.whoami().await.unwrap();
        sender_clone.try_send(()).unwrap();
    });
    spawn(async move {
        client.whoami().await.unwrap();
        sender.try_send(()).unwrap();
    });

    let mut i = 0;
    while i < 3 {
        if receiver.recv().await.is_some() {
            i += 1;
        }
    }
}

#[async_test]
async fn test_refresh_token_paused() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();
    auth.restore_session(session(), RoomLoadSettings::default()).await.unwrap();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(&*test_json::REFRESH_TOKEN)
                .set_delay(Duration::from_secs(20)),
        )
        .expect(1)
        .named("`POST /refresh` that stalls")
        .up_to_n_times(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 9012"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(1)
        .named("`GET /whoami` token of the other process")
        .mount(&server)
        .await;

    // The pause interrupts a refresh that is still under way after the limit.
    let mut whoami = spawn({
        let client = client.clone();
        async move { client.whoami().await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let limit = Duration::from_secs(1);
    let start = Instant::now();
    let pause = tokio::time::timeout(Duration::from_secs(5), auth.pause_token_refresh(limit))
        .await
        .expect("the pause should wait no longer than the limit");
    assert!(start.elapsed() >= limit);
    assert_eq!(client.access_token().as_deref(), Some("1234"));

    // The request waits for the end of the pause, and then uses the tokens that
    // came meanwhile.
    tokio::time::timeout(Duration::from_millis(500), &mut whoami).await.unwrap_err();
    client.set_session_tokens(SessionTokens {
        access_token: "9012".to_owned(),
        refresh_token: Some("efgh".to_owned()),
    });
    drop(pause);
    whoami.await.unwrap().unwrap();

    // Without new tokens, the refresh starts again.
    server.verify().await;
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(&*test_json::REFRESH_TOKEN)
                .set_delay(Duration::from_millis(500)),
        )
        .expect(2)
        .named("`POST /refresh`")
        .mount(&server)
        .await;
    let refresh = spawn({
        let auth = auth.clone();
        async move { auth.refresh_access_token().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let pause = auth.pause_token_refresh(Duration::ZERO).await;
    assert_eq!(client.access_token().as_deref(), Some("9012"));
    drop(pause);
    refresh.await.unwrap().unwrap();
    assert_eq!(client.access_token().as_deref(), Some("5678"));

    // A refresh that ends within the limit isn't interrupted.
    server.verify().await;
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "access_token": "3456", "refresh_token": "ijkl" }))
                .set_delay(Duration::from_secs(1)),
        )
        .expect(1)
        .named("slow `POST /refresh`")
        .mount(&server)
        .await;
    let refresh = spawn({
        let auth = auth.clone();
        async move { auth.refresh_access_token().await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _pause = auth.pause_token_refresh(Duration::from_secs(20)).await;
    assert_eq!(client.access_token().as_deref(), Some("3456"));
    refresh.await.unwrap().unwrap();
}

/// How often the server got a request for a token refresh.
async fn count_refreshes(server: &wiremock::MockServer) -> usize {
    let requests = server.received_requests().await.unwrap();
    requests.iter().filter(|request| request.url.path().ends_with("/refresh")).count()
}

#[async_test]
async fn test_refresh_token_given_up() {
    for is_shared in [false, true] {
        let (builder, server) = test_client_builder_with_server().await;
        let client = builder
            .request_config(RequestConfig::new().disable_retry())
            .server_versions([MatrixVersion::V1_3])
            .handle_refresh_tokens()
            .build()
            .await
            .unwrap();
        let auth = client.matrix_auth();
        auth.restore_session(session(), RoomLoadSettings::default()).await.unwrap();
        if is_shared {
            client
                .set_session_callbacks(Box::new(|_| Err("unused".into())), Box::new(|_| Ok(())))
                .unwrap();
        }
        Mock::given(method("POST"))
            .and(path("/_matrix/client/v3/refresh"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(&*test_json::REFRESH_TOKEN)
                    .set_delay(Duration::from_secs(1)),
            )
            .mount(&server)
            .await;
        let refresh = || {
            let auth = auth.clone();
            spawn(async move { auth.refresh_access_token().await })
        };
        let is_sent = async |wanted| {
            while count_refreshes(&server).await < wanted {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };

        // Nobody waits any more for a refresh that a pause interrupts: it
        // doesn't start again.
        let given_up = refresh();
        is_sent(1).await;
        given_up.abort();
        drop(auth.pause_token_refresh(Duration::ZERO).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(count_refreshes(&server).await, 1);
        assert_eq!(client.access_token().as_deref(), Some("1234"));

        // Somebody else still waits for it, and takes over after the pause.
        let given_up = refresh();
        is_sent(2).await;
        let mut waiting = refresh();
        tokio::time::sleep(Duration::from_millis(100)).await;
        given_up.abort();
        let pause = auth.pause_token_refresh(Duration::ZERO).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let sent = count_refreshes(&server).await;
        tokio::time::timeout(Duration::from_millis(500), &mut waiting).await.unwrap_err();
        assert_eq!(count_refreshes(&server).await, sent);
        assert_eq!(client.access_token().as_deref(), Some("1234"));
        drop(pause);
        waiting.await.unwrap().unwrap();
        assert_eq!(count_refreshes(&server).await, sent + 1);
        assert_eq!(client.access_token().as_deref(), Some("5678"));

        // Without a pause, it only goes on if another process may refresh the
        // tokens too.
        client.set_session_tokens(session().tokens);
        let sent = count_refreshes(&server).await;
        let given_up = refresh();
        is_sent(sent + 1).await;
        given_up.abort();
        let _pause = auth.pause_token_refresh(Duration::from_secs(20)).await;
        let wanted = if is_shared { "5678" } else { "1234" };
        assert_eq!(client.access_token().as_deref(), Some(wanted));
    }
}

#[async_test]
async fn test_refresh_token_asked_for_while_saving() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();
    auth.restore_session(session(), RoomLoadSettings::default()).await.unwrap();
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .mount(&server)
        .await;

    // The client has the new tokens already while it saves them, but the
    // refresh hasn't ended.
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let save = move |client: Client| {
        assert_eq!(client.access_token().as_deref(), Some("5678"));
        let auth = client.matrix_auth();
        let mut second = Box::pin(async move { auth.refresh_access_token().await });
        assert!((&mut second).now_or_never().is_none());
        let _ = sender.send(second);
        Ok(())
    };
    client.set_session_callbacks(Box::new(|_| Err("unused".into())), Box::new(save)).unwrap();

    auth.refresh_access_token().await.unwrap();
    receiver.recv().await.unwrap().await.unwrap();
    assert_eq!(count_refreshes(&server).await, 1);
}

#[async_test]
async fn test_refresh_token_handled_multi_failure() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT)
                .set_delay(Duration::from_secs(1)),
        )
        .expect(1)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 1234"))
        .respond_with(
            ResponseTemplate::new(401).set_body_json(&*test_json::UNKNOWN_TOKEN_SOFT_LOGOUT),
        )
        .expect(3)
        .named("`GET /whoami` wrong token")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .and(header(http::header::AUTHORIZATION, "Bearer 5678"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::WHOAMI))
        .expect(0)
        .named("`GET /whoami` good token")
        .mount(&server)
        .await;

    let (sender, mut receiver) = mpsc::channel::<()>(3);
    let client_clone = client.clone();
    let sender_clone = sender.clone();
    spawn(async move {
        client_clone.whoami().await.unwrap_err();
        sender_clone.try_send(()).unwrap();
    });
    let client_clone = client.clone();
    let sender_clone = sender.clone();
    spawn(async move {
        client_clone.whoami().await.unwrap_err();
        sender_clone.try_send(()).unwrap();
    });
    spawn(async move {
        client.whoami().await.unwrap_err();
        sender.try_send(()).unwrap();
    });

    let mut i = 0;
    while i < 3 {
        if receiver.recv().await.is_some() {
            i += 1;
        }
    }
}

#[async_test]
async fn test_refresh_token_handled_other_error() {
    let (builder, server) = test_client_builder_with_server().await;
    let client = builder
        .request_config(RequestConfig::new().disable_retry())
        .server_versions([MatrixVersion::V1_3])
        .handle_refresh_tokens()
        .build()
        .await
        .unwrap();
    let auth = client.matrix_auth();

    let session = session();
    auth.restore_session(session, RoomLoadSettings::default()).await.unwrap();

    Mock::given(method("POST"))
        .and(path("/_matrix/client/v3/refresh"))
        .respond_with(ResponseTemplate::new(200).set_body_json(&*test_json::REFRESH_TOKEN))
        .expect(0)
        .named("`POST /refresh`")
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/_matrix/client/v3/account/whoami"))
        .respond_with(ResponseTemplate::new(404).set_body_json(&*test_json::NOT_FOUND))
        .expect(1)
        .named("`GET /whoami`")
        .mount(&server)
        .await;

    client.whoami().await.unwrap_err();
}

#[async_test]
async fn test_oauth_refresh_token_handled_success() {
    let server = MatrixMockServer::new().await;
    // Return an error first so the token is refreshed.
    server
        .mock_who_am_i()
        .expect_access_token("prev-access-token")
        .error_unknown_token(true)
        .expect(1)
        .named("whoami_unknown_token")
        .mount()
        .await;
    server.mock_who_am_i().ok().expect(1).named("whoami_ok").mount().await;

    let oauth_server = server.oauth();
    oauth_server.mock_server_metadata().ok().expect(1..).named("server_metadata").mount().await;
    oauth_server.mock_token().ok().expect(1).named("token").mount().await;

    let client = server
        .client_builder()
        .unlogged()
        .on_builder(|builder| builder.handle_refresh_tokens())
        .build()
        .await;
    let oauth = client.oauth();

    oauth
        .restore_session(
            mock_session(mock_prev_session_tokens_with_refresh()),
            RoomLoadSettings::default(),
        )
        .await
        .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    client.whoami().await.unwrap();

    // We get notified once that the tokens were refreshed.
    assert_eq!(
        session_changes.try_recv(),
        Ok(SessionChange::TokensRefreshed),
        "The session changes should be notified of the tokens refresh"
    );
    assert_eq!(
        session_changes.try_recv(),
        Err(TryRecvError::Empty),
        "There should be no more session changes"
    );
}

#[async_test]
async fn test_oauth_refresh_token_handled_failure() {
    let server = MatrixMockServer::new().await;
    // Return an error first so the token is refreshed.
    server
        .mock_who_am_i()
        .expect_access_token("prev-access-token")
        .error_unknown_token(false)
        .expect(1)
        .named("whoami_unknown_token")
        .mount()
        .await;

    let oauth_server = server.oauth();
    oauth_server.mock_server_metadata().ok().expect(1..).named("server_metadata").mount().await;
    // Return an error to fail the token refresh.
    oauth_server.mock_token().invalid_grant().expect(1).named("token").mount().await;

    let client = server
        .client_builder()
        .unlogged()
        .on_builder(|builder| builder.handle_refresh_tokens())
        .build()
        .await;
    let oauth = client.oauth();

    oauth
        .restore_session(
            mock_session(mock_prev_session_tokens_with_refresh()),
            RoomLoadSettings::default(),
        )
        .await
        .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();

    // The request fails with a refresh token error.
    let res = client.whoami().await;
    assert_let!(
        Err(HttpError::RefreshToken(RefreshTokenError::OAuth(oauth_err))) = res,
        "The request should fail with a refresh token error from the OAuth 2.0 API"
    );
    assert_matches!(
        *oauth_err,
        OAuthError::RefreshToken(_),
        "The OAuth 2.0 error should be a refresh token error"
    );

    // We get notified once that the token is invalid.
    assert_matches!(
        session_changes.try_recv(),
        Ok(SessionChange::UnknownToken(UnknownTokenErrorData { soft_logout: false, .. })),
        "The session changes should be notified that the token is invalid"
    );
    assert_eq!(
        session_changes.try_recv(),
        Err(TryRecvError::Empty),
        "There should be no more session changes"
    );
}

#[async_test]
async fn test_oauth_handle_refresh_tokens() {
    let server = MatrixMockServer::new().await;
    let oauth_server = server.oauth();

    oauth_server.mock_server_metadata().ok().expect(1..).named("server_metadata").mount().await;

    let client = server
        .client_builder()
        .unlogged()
        .on_builder(|builder| builder.handle_refresh_tokens())
        .build()
        .await;

    let oauth = client.oauth();
    oauth
        .restore_session(
            mock_session(mock_prev_session_tokens_with_refresh()),
            RoomLoadSettings::default(),
        )
        .await
        .unwrap();

    let num_save_session_callback_calls = Arc::new(Mutex::new(0));
    client
        .set_session_callbacks(Box::new(|_| panic!("reload session never called")), {
            let num_save_session_callback_calls = num_save_session_callback_calls.clone();
            Box::new(move |_client| {
                *num_save_session_callback_calls.lock().unwrap() += 1;
                Ok(())
            })
        })
        .unwrap();

    let mut session_changes = client.subscribe_to_session_changes();
    assert_eq!(session_changes.try_recv(), Err(TryRecvError::Empty));

    assert_eq!(client.session_tokens(), Some(mock_prev_session_tokens_with_refresh()));

    // Refresh token successfully.
    oauth_server.mock_token().ok().mock_once().named("refresh_token").mount().await;

    oauth.refresh_access_token().await.unwrap();

    // The tokens were updated.
    assert_eq!(
        client.session_tokens(),
        Some(mock_session_tokens_with_refresh()),
        "The session tokens should have been updated with the new values"
    );

    // The save session callback was called once.
    assert_eq!(
        *num_save_session_callback_calls.lock().unwrap(),
        1,
        "The save session callback should have been called once"
    );

    // We get notified once that the tokens were refreshed.
    assert_eq!(
        session_changes.try_recv(),
        Ok(SessionChange::TokensRefreshed),
        "The session changes should be notified of the tokens refresh"
    );
    assert_eq!(
        session_changes.try_recv(),
        Err(TryRecvError::Empty),
        "There should be no more session changes"
    );
}

#[async_test]
async fn test_oauth_handle_refresh_tokens_without_versions() {
    let server = MatrixMockServer::new().await;
    let oauth_server = server.oauth();

    // If we provide an access token, we encounter a failure, likely because the
    // token has expired.
    server
        .mock_versions()
        .expect_access_token("prev-access-token")
        .error_unknown_token(true)
        .expect(1..)
        .named("versions with expired token")
        .mount()
        .await;

    // If we do not provide an access token, all is fine as the endpoint does
    // not require one.
    server
        .mock_versions()
        .expect_missing_access_token()
        .ok()
        .expect(1..)
        .named("unauthenticated versions")
        .mount()
        .await;

    oauth_server.mock_server_metadata().ok().expect(1..).named("server_metadata").mount().await;

    let client = server
        .client_builder()
        .unlogged()
        .no_server_versions()
        .on_builder(|builder| builder.handle_refresh_tokens())
        .build()
        .await;

    let oauth = client.oauth();
    oauth
        .restore_session(
            mock_session(mock_prev_session_tokens_with_refresh()),
            RoomLoadSettings::default(),
        )
        .await
        .unwrap();

    // Ensure that we don't have any supported versions.
    client.reset_supported_versions().await.unwrap();

    assert_eq!(client.session_tokens(), Some(mock_prev_session_tokens_with_refresh()));

    // Refresh token successfully.
    oauth_server.mock_token().ok().mock_once().named("refresh_token").mount().await;
    oauth.refresh_access_token().await.unwrap();

    // The tokens were updated.
    assert_eq!(
        client.session_tokens(),
        Some(mock_session_tokens_with_refresh()),
        "The session tokens should have been updated with the new values"
    );
}

#[async_test]
async fn test_supported_versions_handle_refresh_token() {
    let server = MatrixMockServer::new().await;

    // Request with the expired access token returns an unknown token error.
    server
        .mock_versions()
        .expect_access_token("prev-access-token")
        .error_unknown_token(true)
        .named("versions with expired access token")
        .expect(1)
        .mount()
        .await;

    // Request with the new access token succeeds.
    server
        .mock_versions()
        .expect_default_access_token()
        .ok()
        .named("versions with new access token")
        .expect(1)
        .mount()
        .await;

    // Request without an access token succeeds.
    server
        .mock_versions()
        .expect_missing_access_token()
        .ok()
        .named("unauthenticated versions")
        .expect(1)
        .mount()
        .await;

    let oauth_server = server.oauth();
    oauth_server.mock_server_metadata().ok().expect(1..).named("server_metadata").mount().await;
    oauth_server.mock_token().ok().mock_once().named("refresh_token").mount().await;

    let client = server
        .client_builder()
        .unlogged()
        .no_server_versions()
        .on_builder(|builder| builder.handle_refresh_tokens())
        .build()
        .await;

    // Restore the expired access token.
    let oauth = client.oauth();
    oauth
        .restore_session(
            mock_session(mock_prev_session_tokens_with_refresh()),
            RoomLoadSettings::default(),
        )
        .await
        .unwrap();

    // This call should:
    //
    // 1. Call the GET /versions endpoint with the expired access token.
    // 2. Try to refresh the token:
    //   1. Call the GET /versions endpoint without an access token to get the
    //      server metadata.
    //   2. Call the refresh token endpoint.
    // 3. Call the GET /versions endpoint again with the new access token.
    assert!(client.server_versions().await.unwrap().contains(&MatrixVersion::V1_0));

    // The result was cached.
    assert_matches!(client.supported_versions_cached().await, Ok(Some(_)));
    // The access token was refreshed.
    assert_eq!(client.access_token().as_deref(), Some("1234"));

    // This call hits the cache.
    assert!(client.server_versions().await.unwrap().contains(&MatrixVersion::V1_0));
}

#[async_test]
async fn test_refresh_token_not_handled_supported_versions_not_cached() {
    let server = MatrixMockServer::new().await;

    // Request with the expired access token returns an unknown token error.
    server
        .mock_versions()
        .expect_default_access_token()
        .error_unknown_token(true)
        .named("versions with expired access token")
        .expect(1)
        .mount()
        .await;

    // Request without an access token succeeds.
    server
        .mock_versions()
        .expect_missing_access_token()
        .ok()
        .named("unauthenticated versions")
        .expect(1..)
        .mount()
        .await;

    let client = server.client_builder().no_server_versions().build().await;

    // We need to use an endpoint that doesn't require authentication, so it
    // doesn't try to refresh the token.
    let oauth_server = server.oauth();
    oauth_server.mock_server_metadata().ok().expect(1).named("server_metadata").mount().await;

    // The call succeeds after calling the authenticated and unauthenticated
    // versions endpoints.
    client.oauth().server_metadata().await.unwrap();

    // The supported versions were not cached.
    assert_matches!(client.supported_versions_cached().await, Ok(None));
}

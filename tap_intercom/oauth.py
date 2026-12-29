"""
Resolve Intercom credentials for the tap.

Supports the existing access_token config and Intercom OAuth
authorization-code credentials. After resolution, config['access_token']
is always set so discover and sync keep using the existing Bearer flow.

Intercom OAuth access tokens are long-lived and Intercom does not issue
refresh tokens. A 401 after a successful connection means the user must
authorize the app again.
"""

import argparse
import json
import secrets
import sys
from urllib.parse import parse_qs, urlencode, urlparse

import backoff
import requests
import singer
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout
from simplejson.scanner import JSONDecodeError

LOGGER = singer.get_logger()

TOKEN_URL = 'https://api.intercom.io/auth/eagle/token'
REQUEST_TIMEOUT = 300

AUTHORIZE_HOSTS = {
    'us': 'https://app.intercom.com/oauth',
    'eu': 'https://app.eu.intercom.com/oauth',
    'au': 'https://app.au.intercom.com/oauth',
}


class IntercomOAuthError(Exception):
    """Raised when Intercom OAuth credential handling fails."""


class IntercomOAuthServerError(IntercomOAuthError):
    """Raised when the Intercom token endpoint returns a 5xx response."""


def _present(value):
    """Return a stripped string value, or None when the value is missing."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def _request_timeout(config_request_timeout):
    """Match IntercomClient timeout handling for the token exchange call."""
    if config_request_timeout and float(config_request_timeout):
        return float(config_request_timeout)
    return REQUEST_TIMEOUT


def persist_access_token(config_path, access_token):
    """Write the issued access_token to the config file and drop a used code."""
    with open(config_path, encoding='utf-8') as config_file:
        disk_config = json.load(config_file)

    disk_config['access_token'] = access_token
    disk_config.pop('code', None)

    with open(config_path, 'w', encoding='utf-8') as config_file:
        json.dump(disk_config, config_file, indent=4)
        config_file.write('\n')


def _token_from_payload(payload):
    """Read the access token from Intercom's token response."""
    if not isinstance(payload, dict):
        raise IntercomOAuthError(
            'Intercom OAuth token response did not include an access token.')
    token = _present(payload.get('access_token')) or _present(payload.get('token'))
    if not token:
        raise IntercomOAuthError(
            'Intercom OAuth token response did not include an access token.')
    return token


def _raise_for_token_error(response):
    """Raise a non-retryable OAuth error for a failed token exchange."""
    try:
        payload = response.json()
    except Exception:  # pylint: disable=broad-except
        payload = {}

    message = response.text
    if isinstance(payload, dict):
        errors = payload.get('errors') or []
        if errors and isinstance(errors[0], dict) and errors[0].get('message'):
            message = errors[0].get('message')
        else:
            message = payload.get('message') or payload.get('error') or response.text

    raise IntercomOAuthError(
        'HTTP-error-code: {}, Error: Failed to exchange Intercom OAuth code. {}'.format(
            response.status_code, message))


@backoff.on_exception(backoff.expo, Timeout, max_tries=5, factor=2)
@backoff.on_exception(backoff.expo,
                      (IntercomOAuthServerError, RequestsConnectionError),
                      max_tries=7,
                      factor=3)
def exchange_code_for_token(code, client_id, client_secret, request_timeout=None):
    """
    Exchange an Intercom authorization code for a long-lived access token.

    POST https://api.intercom.io/auth/eagle/token with form-encoded
    code, client_id, and client_secret. The authorization code may end
    with '=' and that character must be preserved.
    """
    LOGGER.info('Exchanging Intercom OAuth authorization code for an access token.')
    response = requests.post(
        TOKEN_URL,
        data={
            'code': code,
            'client_id': client_id,
            'client_secret': client_secret,
        },
        headers={
            'Accept': 'application/json',
        },
        timeout=_request_timeout(request_timeout),
    )

    if response.status_code >= 500:
        raise IntercomOAuthServerError(
            'HTTP-error-code: {}, Error: Intercom OAuth token endpoint failed.'.format(
                response.status_code))

    if response.status_code != 200:
        _raise_for_token_error(response)

    try:
        payload = response.json()
    except JSONDecodeError as err:
        raise IntercomOAuthError(
            'Intercom OAuth token response was not valid JSON.') from err

    return _token_from_payload(payload)


def resolve_credentials(config, config_path=None):
    """
    Resolve either the current access_token config or Intercom OAuth credentials.

    If access_token is already present, it is used as-is. That covers private
    app tokens and previously issued OAuth tokens.

    If access_token is missing, client_id, client_secret, and code are used to
    exchange for a token. The issued token is stored on config and written back
    to config_path when a path is available.
    """
    access_token = _present(config.get('access_token'))
    if access_token:
        config['access_token'] = access_token
        LOGGER.info('Using access_token authentication.')
        return config

    client_id = _present(config.get('client_id'))
    client_secret = _present(config.get('client_secret'))
    code = _present(config.get('code'))

    if client_id and client_secret and code:
        LOGGER.info('Using OAuth authentication.')
        access_token = exchange_code_for_token(
            code,
            client_id,
            client_secret,
            request_timeout=config.get('request_timeout'))
        config['access_token'] = access_token
        config.pop('code', None)
        if config_path:
            persist_access_token(config_path, access_token)
        return config

    if client_id or client_secret or code:
        raise IntercomOAuthError(
            'OAuth config is incomplete. Provide client_id, client_secret, and '
            'either access_token or code. Run tap-intercom-oauth --config '
            '<config.json> to authorize.')

    raise IntercomOAuthError(
        'Config is missing credentials. Provide access_token, or OAuth '
        'client_id, client_secret, and code. Run tap-intercom-oauth --config '
        '<config.json> to authorize.')


def build_authorize_url(client_id, state, redirect_uri=None, region=None):
    """Build the Intercom OAuth authorize URL for the requested region."""
    region_key = (_present(region) or 'us').lower()
    authorize_host = AUTHORIZE_HOSTS.get(region_key)
    if not authorize_host:
        raise IntercomOAuthError(
            'Unsupported Intercom region "{}". Use us, eu, or au.'.format(region))

    params = {
        'client_id': client_id,
        'state': state,
    }
    redirect_uri = _present(redirect_uri)
    if redirect_uri:
        params['redirect_uri'] = redirect_uri

    return '{}?{}'.format(authorize_host, urlencode(params))


def parse_authorization_input(raw_value, expected_state=None):
    """
    Accept either a raw authorization code or a full redirect URL.

    When a URL is pasted, state is verified if expected_state is provided.
    Trailing '=' on the code is preserved.
    """
    raw_value = _present(raw_value)
    if not raw_value:
        raise IntercomOAuthError('No authorization code provided.')

    if '://' not in raw_value and not raw_value.startswith('?'):
        return raw_value

    parsed = urlparse(raw_value if '://' in raw_value else 'https://localhost{}'.format(raw_value))
    query = parse_qs(parsed.query, keep_blank_values=True)
    codes = query.get('code') or []
    code = _present(codes[0]) if codes else None
    if not code:
        raise IntercomOAuthError('Redirect URL did not include an authorization code.')

    if expected_state is not None:
        states = query.get('state') or []
        returned_state = states[0] if states else None
        if returned_state != expected_state:
            raise IntercomOAuthError(
                'OAuth state mismatch. Restart tap-intercom-oauth and try again.')

    return code


def _load_config(config_path):
    """Load a tap config file for the OAuth helper."""
    with open(config_path, encoding='utf-8') as config_file:
        return json.load(config_file)


@singer.utils.handle_top_exception(LOGGER)
def main():
    """
    Interactive helper that runs Intercom OAuth and stores the access token.

    Discover and sync stay non-interactive. This helper is a separate console
    script because singer.utils.parse_args() rejects unknown flags.
    """
    parser = argparse.ArgumentParser(
        description='Authorize tap-intercom with Intercom OAuth and save the access token.')
    parser.add_argument(
        '-c', '--config',
        required=True,
        help='Config file containing client_id and client_secret')
    args = parser.parse_args()

    config = _load_config(args.config)
    client_id = _present(config.get('client_id'))
    client_secret = _present(config.get('client_secret'))
    if not client_id or not client_secret:
        raise IntercomOAuthError(
            'OAuth helper requires client_id and client_secret in the config file.')

    state = secrets.token_urlsafe(16)
    authorize_url = build_authorize_url(
        client_id,
        state,
        redirect_uri=config.get('redirect_uri'),
        region=config.get('region'))

    sys.stderr.write(
        'Open this URL, authorize the Intercom app, then paste the redirect URL or code:\n')
    sys.stderr.write('{}\n'.format(authorize_url))
    sys.stderr.write('Authorization code or redirect URL: ')
    sys.stderr.flush()

    code = parse_authorization_input(sys.stdin.readline(), expected_state=state)
    access_token = exchange_code_for_token(
        code,
        client_id,
        client_secret,
        request_timeout=config.get('request_timeout'))
    persist_access_token(args.config, access_token)
    sys.stderr.write('OAuth complete. access_token saved to config.\n')


if __name__ == '__main__':  # pragma: no cover
    main()

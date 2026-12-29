import io
import json
import os
import tempfile
import unittest
from unittest import mock

import requests
from parameterized import parameterized

from tap_intercom.oauth import (
    IntercomOAuthError,
    IntercomOAuthServerError,
    REQUEST_TIMEOUT,
    TOKEN_URL,
    _present,
    _request_timeout,
    _token_from_payload,
    build_authorize_url,
    exchange_code_for_token,
    main as oauth_main,
    parse_authorization_input,
    persist_access_token,
    resolve_credentials,
)


def get_mock_http_response(status_code, contents):
    """Returns mock response"""
    response = requests.Response()
    response.status_code = status_code
    response._content = contents.encode()
    return response


class TestPresentAndTimeout(unittest.TestCase):

    def test_present_treats_blank_values_as_missing(self):
        self.assertIsNone(_present(None))
        self.assertIsNone(_present(''))
        self.assertIsNone(_present('   '))
        self.assertEqual(_present(' token '), 'token')
        self.assertEqual(_present(123), 123)

    @parameterized.expand([
        ['missing', None, REQUEST_TIMEOUT],
        ['empty', '', REQUEST_TIMEOUT],
        ['zero', 0, REQUEST_TIMEOUT],
        ['zero_string', '0', REQUEST_TIMEOUT],
        ['int', 30, 30.0],
        ['string', '45', 45.0],
    ])
    def test_request_timeout_matches_client_defaults(self, name, value, expected):
        self.assertEqual(_request_timeout(value), expected)


class TestTokenPayload(unittest.TestCase):

    def test_prefers_access_token(self):
        self.assertEqual(
            _token_from_payload({'access_token': 'abc', 'token': 'xyz'}),
            'abc')

    def test_falls_back_to_token(self):
        self.assertEqual(_token_from_payload({'token': 'xyz'}), 'xyz')

    def test_raises_when_token_missing(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            _token_from_payload({'token_type': 'Bearer'})
        self.assertIn('did not include an access token', str(ctx.exception))

    def test_raises_when_payload_is_not_an_object(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            _token_from_payload(['unexpected'])
        self.assertIn('did not include an access token', str(ctx.exception))


class TestExchangeCodeForToken(unittest.TestCase):

    @mock.patch('requests.post')
    def test_exchange_posts_form_encoded_credentials(self, mock_post):
        mock_post.return_value = get_mock_http_response(
            200, json.dumps({'token_type': 'Bearer', 'access_token': 'issued', 'token': 'issued'}))

        token = exchange_code_for_token('auth-code=', 'client-id', 'client-secret', 30)

        self.assertEqual(token, 'issued')
        mock_post.assert_called_once()
        args, kwargs = mock_post.call_args
        self.assertEqual(args[0], TOKEN_URL)
        self.assertEqual(kwargs['data']['code'], 'auth-code=')
        self.assertEqual(kwargs['data']['client_id'], 'client-id')
        self.assertEqual(kwargs['data']['client_secret'], 'client-secret')
        self.assertEqual(kwargs['timeout'], 30.0)
        self.assertEqual(kwargs['headers']['Accept'], 'application/json')

    @mock.patch('requests.post')
    def test_exchange_falls_back_to_token_field(self, mock_post):
        mock_post.return_value = get_mock_http_response(
            200, json.dumps({'token_type': 'Bearer', 'token': 'issued-token'}))

        self.assertEqual(
            exchange_code_for_token('code', 'id', 'secret'),
            'issued-token')

    @mock.patch('requests.post')
    def test_exchange_raises_on_unauthorized_code(self, mock_post):
        mock_post.return_value = get_mock_http_response(
            401, json.dumps({'message': 'Unauthorized Code'}))

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('bad', 'id', 'secret')

        self.assertIn('HTTP-error-code: 401', str(ctx.exception))
        self.assertIn('Unauthorized Code', str(ctx.exception))
        self.assertEqual(mock_post.call_count, 1)

    @mock.patch('requests.post')
    def test_exchange_raises_on_intercom_errors_list(self, mock_post):
        mock_post.return_value = get_mock_http_response(
            401, json.dumps({
                'type': 'error.list',
                'errors': [{'code': 'unauthorized', 'message': 'Unauthorized Code'}],
            }))

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('bad', 'id', 'secret')

        self.assertIn('Unauthorized Code', str(ctx.exception))

    @mock.patch('requests.post')
    def test_exchange_raises_on_error_field(self, mock_post):
        mock_post.return_value = get_mock_http_response(
            400, json.dumps({'error': 'invalid_request'}))

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('bad', 'id', 'secret')

        self.assertIn('invalid_request', str(ctx.exception))

    @mock.patch('requests.post')
    def test_exchange_raises_on_non_object_error_json(self, mock_post):
        mock_post.return_value = get_mock_http_response(400, json.dumps(['bad']))

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('bad', 'id', 'secret')

        self.assertIn('HTTP-error-code: 400', str(ctx.exception))

    @mock.patch('requests.post')
    def test_exchange_raises_on_non_json_error_body(self, mock_post):
        mock_post.return_value = get_mock_http_response(400, 'not-json')

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('bad', 'id', 'secret')

        self.assertIn('HTTP-error-code: 400', str(ctx.exception))
        self.assertIn('not-json', str(ctx.exception))

    @mock.patch('requests.post')
    def test_exchange_raises_on_invalid_success_json(self, mock_post):
        mock_post.return_value = get_mock_http_response(200, 'not-json')

        with self.assertRaises(IntercomOAuthError) as ctx:
            exchange_code_for_token('code', 'id', 'secret')

        self.assertIn('not valid JSON', str(ctx.exception))

    @mock.patch('time.sleep')
    @mock.patch('requests.post')
    def test_exchange_retries_server_errors(self, mock_post, mock_sleep):
        mock_post.return_value = get_mock_http_response(503, json.dumps({}))

        with self.assertRaises(IntercomOAuthServerError):
            exchange_code_for_token('code', 'id', 'secret')

        self.assertEqual(mock_post.call_count, 7)

    @mock.patch('time.sleep')
    @mock.patch('requests.post')
    def test_exchange_retries_timeouts(self, mock_post, mock_sleep):
        mock_post.side_effect = requests.exceptions.Timeout()

        with self.assertRaises(requests.exceptions.Timeout):
            exchange_code_for_token('code', 'id', 'secret')

        self.assertEqual(mock_post.call_count, 5)

    @mock.patch('time.sleep')
    @mock.patch('requests.post')
    def test_exchange_retries_connection_errors(self, mock_post, mock_sleep):
        mock_post.side_effect = requests.exceptions.ConnectionError()

        with self.assertRaises(requests.exceptions.ConnectionError):
            exchange_code_for_token('code', 'id', 'secret')

        self.assertEqual(mock_post.call_count, 7)


class TestResolveCredentials(unittest.TestCase):

    @mock.patch('tap_intercom.oauth.exchange_code_for_token')
    def test_existing_access_token_skips_oauth_exchange(self, mock_exchange):
        config = {
            'access_token': ' current-token ',
            'client_id': 'id',
            'client_secret': 'secret',
            'code': 'unused',
        }

        resolved = resolve_credentials(config)

        self.assertEqual(resolved['access_token'], 'current-token')
        mock_exchange.assert_not_called()

    @mock.patch('tap_intercom.oauth.persist_access_token')
    @mock.patch('tap_intercom.oauth.exchange_code_for_token', return_value='issued')
    def test_oauth_code_is_exchanged_and_persisted(self, mock_exchange, mock_persist):
        config = {
            'client_id': 'id',
            'client_secret': 'secret',
            'code': 'auth-code=',
            'request_timeout': 15,
        }

        resolved = resolve_credentials(config, '/tmp/config.json')

        self.assertEqual(resolved['access_token'], 'issued')
        self.assertNotIn('code', resolved)
        mock_exchange.assert_called_once_with(
            'auth-code=', 'id', 'secret', request_timeout=15)
        mock_persist.assert_called_once_with('/tmp/config.json', 'issued')

    @mock.patch('tap_intercom.oauth.persist_access_token')
    @mock.patch('tap_intercom.oauth.exchange_code_for_token', return_value='issued')
    def test_oauth_exchange_skips_persist_without_config_path(self, mock_exchange, mock_persist):
        config = {
            'client_id': 'id',
            'client_secret': 'secret',
            'code': 'auth-code',
        }

        resolved = resolve_credentials(config)

        self.assertEqual(resolved['access_token'], 'issued')
        mock_persist.assert_not_called()

    def test_incomplete_oauth_config_raises(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            resolve_credentials({'client_id': 'id', 'client_secret': 'secret'})
        self.assertIn('OAuth config is incomplete', str(ctx.exception))
        self.assertIn('tap-intercom-oauth', str(ctx.exception))

    def test_missing_credentials_raise(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            resolve_credentials({'start_date': '2019-01-01T00:00:00Z'})
        self.assertIn('missing credentials', str(ctx.exception))

    def test_blank_access_token_does_not_count_as_present(self):
        with self.assertRaises(IntercomOAuthError):
            resolve_credentials({'access_token': '   '})


class TestPersistAccessToken(unittest.TestCase):

    def test_persist_writes_token_and_removes_code(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = os.path.join(temp_dir, 'config.json')
            with open(config_path, 'w', encoding='utf-8') as config_file:
                json.dump({
                    'client_id': 'id',
                    'client_secret': 'secret',
                    'code': 'auth-code',
                    'start_date': '2019-01-01T00:00:00Z',
                }, config_file)

            persist_access_token(config_path, 'issued')

            with open(config_path, encoding='utf-8') as config_file:
                saved = json.load(config_file)

            self.assertEqual(saved['access_token'], 'issued')
            self.assertNotIn('code', saved)
            self.assertEqual(saved['client_id'], 'id')
            self.assertEqual(saved['start_date'], '2019-01-01T00:00:00Z')


class TestAuthorizeUrlAndParsing(unittest.TestCase):

    @parameterized.expand([
        ['us', 'us', 'https://app.intercom.com/oauth'],
        ['eu', 'eu', 'https://app.eu.intercom.com/oauth'],
        ['au', 'AU', 'https://app.au.intercom.com/oauth'],
        ['default', None, 'https://app.intercom.com/oauth'],
    ])
    def test_build_authorize_url_for_regions(self, name, region, host):
        url = build_authorize_url('client-id', 'state-1', region=region)
        self.assertTrue(url.startswith(host + '?'))
        self.assertIn('client_id=client-id', url)
        self.assertIn('state=state-1', url)

    def test_build_authorize_url_includes_redirect_uri(self):
        url = build_authorize_url(
            'client-id', 'state-1', redirect_uri='https://example.com/callback')
        self.assertIn('redirect_uri=https%3A%2F%2Fexample.com%2Fcallback', url)

    def test_build_authorize_url_rejects_unknown_region(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            build_authorize_url('client-id', 'state-1', region='apac')
        self.assertIn('Unsupported Intercom region', str(ctx.exception))

    def test_parse_raw_code_preserves_trailing_equals(self):
        self.assertEqual(parse_authorization_input(' abc= '), 'abc=')

    def test_parse_redirect_url_and_verify_state(self):
        code = parse_authorization_input(
            'https://example.com/callback?code=abc%3D&state=state-1',
            expected_state='state-1')
        self.assertEqual(code, 'abc=')

    def test_parse_query_string_input(self):
        code = parse_authorization_input(
            '?code=abc=&state=state-1',
            expected_state='state-1')
        self.assertEqual(code, 'abc=')

    def test_parse_rejects_empty_input(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            parse_authorization_input('  ')
        self.assertIn('No authorization code provided', str(ctx.exception))

    def test_parse_rejects_url_without_code(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            parse_authorization_input('https://example.com/callback?state=state-1')
        self.assertIn('did not include an authorization code', str(ctx.exception))

    def test_parse_rejects_state_mismatch(self):
        with self.assertRaises(IntercomOAuthError) as ctx:
            parse_authorization_input(
                'https://example.com/callback?code=abc&state=other',
                expected_state='state-1')
        self.assertIn('OAuth state mismatch', str(ctx.exception))

    def test_parse_url_without_expected_state(self):
        self.assertEqual(
            parse_authorization_input('https://example.com/callback?code=abc'),
            'abc')


class TestOAuthHelperMain(unittest.TestCase):

    def _write_config(self, temp_dir, payload):
        config_path = os.path.join(temp_dir, 'config.json')
        with open(config_path, 'w', encoding='utf-8') as config_file:
            json.dump(payload, config_file)
        return config_path

    @mock.patch('tap_intercom.oauth.secrets.token_urlsafe', return_value='state-1')
    @mock.patch('tap_intercom.oauth.exchange_code_for_token', return_value='issued')
    def test_helper_exchanges_pasted_redirect_and_saves_token(self, mock_exchange, mock_state):
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = self._write_config(temp_dir, {
                'client_id': 'id',
                'client_secret': 'secret',
                'redirect_uri': 'https://example.com/callback',
                'region': 'eu',
            })
            stdin = io.StringIO(
                'https://example.com/callback?code=abc%3D&state=state-1\n')
            stderr = io.StringIO()

            with mock.patch('sys.argv', ['tap-intercom-oauth', '--config', config_path]), \
                    mock.patch('sys.stdin', stdin), \
                    mock.patch('sys.stderr', stderr):
                oauth_main()

            mock_exchange.assert_called_once_with(
                'abc=', 'id', 'secret', request_timeout=None)
            with open(config_path, encoding='utf-8') as config_file:
                saved = json.load(config_file)
            self.assertEqual(saved['access_token'], 'issued')
            self.assertIn('https://app.eu.intercom.com/oauth', stderr.getvalue())
            self.assertIn('OAuth complete', stderr.getvalue())

    def test_helper_requires_client_credentials(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = self._write_config(temp_dir, {'start_date': '2019-01-01T00:00:00Z'})
            with mock.patch('sys.argv', ['tap-intercom-oauth', '--config', config_path]):
                with self.assertRaises(IntercomOAuthError) as ctx:
                    oauth_main()
            self.assertIn('requires client_id and client_secret', str(ctx.exception))

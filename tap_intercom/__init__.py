#!/usr/bin/env python3

import singer
from singer import utils

from tap_intercom.client import IntercomClient
from tap_intercom.discover import discover as _discover
from tap_intercom.oauth import resolve_credentials
from tap_intercom.sync import sync

LOGGER = singer.get_logger()

REQUIRED_CONFIG_KEYS = [
    'start_date',
    'user_agent'
]


def do_discover(client: IntercomClient):

    LOGGER.info('Starting discover')
    catalog = _discover(client=client)
    catalog.dump()
    LOGGER.info('Finished discover')


@utils.handle_top_exception(LOGGER)
def main():
    '''
    Entrypoint function for tap.
    '''
    # Parse command line arguments
    parsed_args = utils.parse_args(REQUIRED_CONFIG_KEYS)

    # Resolve the current access_token config or Intercom OAuth credentials.
    # sync() builds its own client from config['access_token'], so the token
    # must be present on config before discover or sync runs.
    resolve_credentials(
        parsed_args.config,
        getattr(parsed_args, 'config_path', None))

    # Use the Intercom client as a context manager which makes sure __enter__ is called to check the creds
    with IntercomClient(
        access_token=parsed_args.config["access_token"],
        user_agent=parsed_args.config.get("user_agent"),
        config_request_timeout=parsed_args.config.get("request_timeout")
    ) as client:
        # If discover flag was passed, run discovery mode and dump output to stdout
        if parsed_args.discover:
            do_discover(client=client)
        # Otherwise run in sync mode
        else:
            if parsed_args.catalog:
                catalog = parsed_args.catalog
            else:
                catalog = _discover(client=client)
            sync(parsed_args.config, parsed_args.state, catalog)


if __name__ == '__main__':  # pragma: no cover
    main()

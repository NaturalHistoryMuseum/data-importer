from functools import partial
from pathlib import Path
from typing import Any, Optional

import click
import psycopg
from click import Context, Parameter
from rich.console import Console

from dataimporter.lib.config import Config, ConfigLoadError, PortalConfig, load

# environment variable name for config path setting
CONFIG_ENV_VAR = 'DIMP_CONFIG'

# global console for all to use
console: Console = Console(log_time_format='[%Y-%m-%d %H:%M:%S] ')


class ConfigType(click.Path):
    """
    Click type allowing CLI functions to get a config object from a path.
    """

    name = 'config'

    def __init__(self):
        super().__init__(
            exists=True, file_okay=True, dir_okay=False, readable=True, path_type=Path
        )

    def convert(
        self, value: Any, param: Optional[Parameter], ctx: Optional[Context]
    ) -> Config:
        """
        Convert the given value to a Config object.

        :param value: the value passed from Click, hopefully this is a path of some kind
        :param param: the parameter that is using this type to convert its value. May be
            None.
        :param ctx: the current context that arrived at this value. May be None.
        :return: a config object
        """
        if isinstance(value, Config):
            return value

        path: Path = Path(super().convert(value, param, ctx))
        try:
            return load(path)
        except ConfigLoadError as e:
            self.fail(
                f'Failed to load config from {path} due to {e.reason}',
                param,
                ctx,
            )
        except Exception as e:
            self.fail(
                f'Failed to load config from {path} due to {str(e)}',
                param,
                ctx,
            )


# decorator which adds the config click arg to any click command function
with_config = partial(
    click.argument, 'config', type=ConfigType(), envvar=CONFIG_ENV_VAR
)


def get_api_key(portal_config: PortalConfig) -> Optional[str]:
    """
    Get the API key for the admin user and return it, or None if we can't get the key.

    :param portal_config: the portal configuration
    :return: the API key
    """
    if portal_config.api_key is not None:
        return portal_config.api_key

    with psycopg.connect(portal_config.dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                'select apikey from public.user where name = %s;',
                (portal_config.admin_user,),
            )
            row = cursor.fetchone()
            return None if row is None else row[0]

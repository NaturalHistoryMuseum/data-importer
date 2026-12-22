import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

from elasticsearch import Elasticsearch
from pymongo import MongoClient
from yaml import safe_load


def _get_env_override(name, current_value):
    env_var_name = f'DIMP_{name.upper()}'
    return os.getenv(env_var_name, default=current_value)


@dataclass
class ElasticsearchConfig:
    hosts: List[str] = field(default_factory=lambda: ['http://localhost:9200'])
    api_key: Optional[str] = None
    username: str = 'elastic'
    password: Optional[str] = None
    certs: Optional[str] = None

    def __post_init__(self):
        self.api_key = _get_env_override('elasticsearch_api_key', self.api_key)
        self.username = _get_env_override('elasticsearch_username', self.username)
        self.password = _get_env_override('elasticsearch_password', self.password)

    def get_client(self) -> Elasticsearch:
        es_opts = {'hosts': self.hosts}

        # check for auth; prefer API key
        if self.api_key is not None:
            es_opts['api_key'] = self.api_key
        elif self.password is not None:
            es_opts['basic_auth'] = (self.username, self.password)

        # set certs path if provided
        if self.certs is not None:
            es_opts['ca_certs'] = self.certs

        return Elasticsearch(**es_opts)


@dataclass
class MongoConfig:
    host: str = 'localhost'
    port: Optional[int] = None
    database: str = 'sg'
    uri: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    auth_mechanism: Optional[str] = None
    auth_source: Optional[str] = None

    def __post_init__(self):
        self.uri = _get_env_override('mongo_uri', self.uri)
        self.username = _get_env_override('mongo_username', self.username)
        self.password = _get_env_override('mongo_password', self.password)

    def get_client(self) -> MongoClient:
        mongo_opts = {}

        if self.uri is not None:
            mongo_opts['host'] = self.uri
        else:
            mongo_opts['host'] = self.host
            if self.port is not None:
                mongo_opts['port'] = self.port

        # SCRAM auth
        if self.auth_mechanism is not None and self.auth_mechanism.upper().startswith(
            'SCRAM'
        ):
            mongo_opts['username'] = self.username
            mongo_opts['password'] = self.password
            mongo_opts['authMechanism'] = self.auth_mechanism.upper()
            if self.auth_source is not None:
                mongo_opts['authSource'] = self.auth_source

        return MongoClient(**mongo_opts)


@dataclass
class PortalConfig:
    url: str
    api_key: Optional[str] = None
    dsn: Optional[str] = None
    admin_user: str = 'admin'

    def __post_init__(self):
        self.api_key = _get_env_override('portal_api_key', self.api_key)
        self.dsn = _get_env_override('portal_dsn', self.dsn)
        if self.api_key is None and self.dsn is None:
            raise Exception('Portal config needs either API key or database URL.')


@dataclass
class Config:
    data_path: Path
    dumps_path: Path
    specimen_id: str
    artefact_id: str
    indexlot_id: str
    preparation_id: str
    sg_prefix: str
    iiif_base_url: str
    mongo_config: MongoConfig
    es_config: ElasticsearchConfig
    portal_config: PortalConfig
    gbif_username: Optional[str] = None
    gbif_password: Optional[str] = None
    source: Optional[Path] = None
    bo_chunk_size: int = 100
    bo_worker_count: int = 3

    def __post_init__(self):
        # make sure the paths are paths
        if not isinstance(self.data_path, Path):
            self.data_path = Path(self.data_path)
        if not isinstance(self.dumps_path, Path):
            self.dumps_path = Path(self.dumps_path)

    def get_elasticsearch_client(self) -> Elasticsearch:
        return self.es_config.get_client()

    def get_mongo_client(self) -> MongoClient:
        return self.mongo_config.get_client()

    def get_mongo_database_name(self) -> str:
        return self.mongo_config.database

    @property
    def lock_file(self) -> Path:
        """
        Path to the lock file to be used for the data directory.

        :return: the Path to the lock file
        """
        return self.data_path / 'importer.lock'


class ConfigLoadError(Exception):
    def __init__(self, reason: str):
        super().__init__(f'Failed to load config due to {reason}')
        self.reason = reason


def load(path: Path) -> Config:
    """
    Given a path, load the configuration file at it, parse it and return a Config object
    based on its contents.

    :param path: the config file path to load
    :return: a Config object
    """
    try:
        with path.open() as f:
            raw: dict = safe_load(f)

        es_config = ElasticsearchConfig(**raw.pop('elasticsearch', {}))
        mongo_config = MongoConfig(**raw.pop('mongo', {}))
        portal_config = PortalConfig(**raw.pop('portal', {}))
        config = Config(
            **raw,
            mongo_config=mongo_config,
            es_config=es_config,
            portal_config=portal_config,
            source=path,
        )

        return config
    except Exception as e:
        raise ConfigLoadError(str(e))

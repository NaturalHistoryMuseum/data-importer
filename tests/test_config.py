import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from elasticsearch import Elasticsearch
from pymongo import MongoClient

from dataimporter.lib.config import (
    Config,
    ConfigLoadError,
    ElasticsearchConfig,
    MongoConfig,
    PortalConfig,
    load,
)


class TestElasticsearchConfig:
    def test_defaults(self):
        config = ElasticsearchConfig()
        assert config.hosts == ['http://localhost:9200']
        assert config.api_key is None
        assert config.username == 'elastic'
        assert config.password is None
        assert config.certs is None

    def test_env_overrides(self):
        # not all of them
        config_no_override = ElasticsearchConfig(api_key='1234')
        assert config_no_override.api_key == '1234'

        with patch.dict(os.environ, {'DIMP_ELASTICSEARCH_API_KEY': '5678'}):
            config_with_override = ElasticsearchConfig(api_key='1234')
            assert config_with_override.api_key == '5678'

    def test_get_client(self):
        client = ElasticsearchConfig().get_client()
        assert isinstance(client, Elasticsearch)


class TestMongoConfig:
    def test_defaults(self):
        config = MongoConfig()
        assert config.host == 'localhost'
        assert config.port is None
        assert config.database == 'sg'
        assert config.uri is None
        assert config.username is None
        assert config.password is None
        assert config.auth_mechanism is None
        assert config.auth_source is None

    def test_env_overrides(self):
        # not all of them
        config_no_override = MongoConfig(uri='1234')
        assert config_no_override.uri == '1234'

        with patch.dict(os.environ, {'DIMP_MONGO_URI': 'efgh'}):
            config_with_override = MongoConfig(uri='1234')
            assert config_with_override.uri == 'efgh'

    def test_get_client(self):
        client = MongoConfig().get_client()
        assert isinstance(client, MongoClient)


class TestPortalConfig:
    def test_env_overrides(self):
        config_no_override = PortalConfig(url='http://localhost', api_key='1234')
        assert config_no_override.api_key == '1234'

        with patch.dict(os.environ, {'DIMP_PORTAL_API_KEY': 'abcd'}):
            config_with_override = PortalConfig(url='http://localhost', api_key='1234')
            assert config_with_override.api_key == 'abcd'

            config_not_set = PortalConfig(url='http://localhost')
            assert config_not_set.api_key == 'abcd'


class TestConfig:
    def test_str_paths_become_paths(self):
        config = Config(
            '/test/data',
            '/test/dump',
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
        )

        assert isinstance(config.data_path, Path)
        assert isinstance(config.dumps_path, Path)

    def test_get_clients(self):
        config = Config(
            Path('/test/data'),
            Path('/test/dumps'),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MongoConfig(),
            ElasticsearchConfig(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
        )
        assert isinstance(config.get_elasticsearch_client(), Elasticsearch)
        assert isinstance(config.get_mongo_client(), MongoClient)


class TestLoad:
    def test_error(self):
        with pytest.raises(ConfigLoadError):
            load(Path('/not/a/path'))

    def test_valid(self, tmp_path: Path):
        raw_config = """
data_path: '/test/data'
dumps_path: '/test/dumps/'
specimen_id: 'specimen'
artefact_id: 'artefact'
indexlot_id: 'indexlot'
preparation_id: 'preparation'
sg_prefix: 'test'
iiif_base_url: 'https://not.a.real.domain.com/media'
bo_chunk_size: 100
bo_worker_count: 4
elasticsearch:
  hosts:
    - 'http://test_es:9200'
mongo:
  host: test_mongo
  port: 27017
portal:
  url: "http://10.0.11.20"
  api_key: this-is-an-api-key
  dsn: 'postgres://ckan:password@db/ckan'
  admin_user: "admin"
        """
        config_path = tmp_path / 'config.yml'
        config_path.write_text(raw_config)

        config = load(config_path)

        assert config.data_path == Path('/test/data')
        assert config.dumps_path == Path('/test/dumps')
        assert config.specimen_id == 'specimen'
        assert config.artefact_id == 'artefact'
        assert config.indexlot_id == 'indexlot'
        assert config.es_config.hosts == ['http://test_es:9200']
        assert config.mongo_config.host == 'test_mongo'
        assert config.mongo_config.port == 27017
        assert config.portal_config.url == 'http://10.0.11.20'
        assert config.portal_config.api_key == 'this-is-an-api-key'
        assert config.portal_config.dsn == 'postgres://ckan:password@db/ckan'
        assert config.portal_config.admin_user == 'admin'
        assert config.bo_chunk_size == 100
        assert config.bo_worker_count == 4

    def test_invalid_portal(self, tmp_path: Path):
        raw_config = """
data_path: '/test/data'
dumps_path: '/test/dumps/'
specimen_id: 'specimen'
artefact_id: 'artefact'
indexlot_id: 'indexlot'
preparation_id: 'preparation'
sg_prefix: 'test'
iiif_base_url: 'https://not.a.real.domain.com/media'
bo_chunk_size: 100
bo_worker_count: 4
elasticsearch:
  hosts:
    - 'http://test_es:9200'
mongo:
  host: test_mongo
  port: 27017
portal:
  url: "http://10.0.11.20"
                """
        config_path = tmp_path / 'config.yml'
        config_path.write_text(raw_config)

        with pytest.raises(
            ConfigLoadError, match='Portal config needs either API key or database URL.'
        ):
            load(config_path)

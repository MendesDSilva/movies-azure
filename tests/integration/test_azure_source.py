import os

import pytest

from movies_pipeline.bronze import read_source
from movies_pipeline.config import load_config
from movies_pipeline.spark import AZURE_ENV_VARS, create_spark_session


pytestmark = pytest.mark.integration


@pytest.mark.skipif(
    any(not os.environ.get(name) for name in AZURE_ENV_VARS),
    reason="credenciais Azure não disponíveis",
)
def test_can_read_real_source():
    config = load_config("config/pipeline.yaml")
    spark = create_spark_session(config)
    try:
        source = read_source(spark, config)
        assert source.columns == config.pipeline["expected_columns"]
        assert source.count() > 0
    finally:
        spark.stop()

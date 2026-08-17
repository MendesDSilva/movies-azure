# Movies Azure — pipeline medalhão em PySpark

```text
CSV Azure -> Bronze Parquet Azure -> Silver Parquet Azure
          -> Quality -> Gold Parquet Azure -> FIM DO PIPELINE
```

Depois, em uma etapa manual e independente:

```text
Gold Parquet -> Databricks -> Delta -> Power BI
```

> O Databricks não participa do tratamento dos dados deste projeto. Ele será
> utilizado somente após o pipeline, para leitura dos arquivos Gold em Parquet e
> criação das tabelas Delta.

## Pré-requisitos

- WSL2/Ubuntu, Java 17, Python 3.14.4 e PySpark 4.2.0;
- acesso de rede ao Maven e ao ADLS;
- Service Principal com `Storage Blob Data Contributor` no container;
- variáveis `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` e `AZURE_TENANT_ID`
  exportadas no mesmo terminal. Seus valores nunca são impressos.

## Instalação, testes e execução

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/python -m pytest -q
.venv/bin/python -m movies_pipeline.pipeline --config config/pipeline.yaml
```

A execução perfila a fonte real antes da Bronze e aborta se o cabeçalho divergir.
Não existe contagem fixa de entrada. Falhas críticas de qualidade também
interrompem a publicação Gold.

## Saídas Gold

- `.../gold/dim_movie/`
- `.../gold/dim_genre/`
- `.../gold/bridge_movie_genre/`
- `.../gold/marts/mart_movies_by_year/`
- `.../gold/marts/mart_rating_by_genre/`

Cada item é um dataset Parquet e pode conter vários arquivos `part-*`. A carga
full usa substituição controlada em todas as camadas, tornando a repetição
idempotente. Consulte `docs/architecture.md`, `docs/data_dictionary.md` e
`docs/databricks_powerbi.md` para decisões e operação.


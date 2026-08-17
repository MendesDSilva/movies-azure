# Arquitetura

## Fronteira do pipeline

```text
IMDbMovies.csv no ADLS
  -> Bronze Parquet (cópia fiel + metadados)
  -> Silver Parquet (limpeza, tipos, deduplicação e chave)
  -> validações críticas de qualidade
  -> Gold Parquet (dimensões, ponte e marts)
  -> FIM DO PIPELINE
```

O pipeline roda em Python/PySpark no WSL2. A sessão Spark configura uma única vez
o conector `org.apache.hadoop:hadoop-azure:3.5.0` e OAuth ABFS com
`ClientCredsTokenProvider`. Apenas as variáveis de ambiente
`AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` e `AZURE_TENANT_ID` são consumidas.

## Idempotência

Como a fonte é um snapshot estático e `pipeline.mode` é `full`, Bronze, Silver e
cada dataset Gold são gravados com `mode("overwrite")`. A Silver remove
duplicatas pela chave SHA-256 determinística calculada sobre todos os atributos
de negócio limpos; os metadados de execução não participam da chave.

## Decisões de modelagem

`Main Genres` é uma classificação multivalorada explícita. Ela origina
`dim_genre` e `bridge_movie_genre`, cujo grão é um par filme–gênero. Diretor e
roteirista permanecem atributos de `dim_movie`: sem confirmar no perfil real que
seus delimitadores representam listas (e não pontuação de nomes), separá-los
seria uma regra inventada.

Os totais anuais são calculados diretamente em `dim_movie`. O mart por gênero
usa `countDistinct(movie_key)` e não deve ser somado entre gêneros, pois um filme
pode pertencer a vários gêneros. A média ponderada usa `number_of_ratings` como
peso.

## Etapa posterior, fora do ETL

```text
Gold Parquet -> Databricks (somente leitura) -> Delta -> Power BI
```

O arquivo `databricks/create_delta_tables.py` apenas lê e persiste; não contém
limpeza, casts, filtros, joins ou agregações.


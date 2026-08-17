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


# Prompt Codex — Pipeline Movies no Azure

## Objetivo da arquitetura

Criar um projeto de Engenharia de Dados executado pelo Codex/VS Code que leia o arquivo CSV existente no Azure Storage, execute todas as transformações das camadas Bronze, Silver e Gold e grave os resultados no próprio Azure Storage.

O Azure Databricks NÃO será responsável pelo tratamento dos dados.

Depois que o pipeline estiver concluído, o Databricks será utilizado somente para:

1. ler os arquivos Parquet da camada Gold;
2. criar as tabelas Delta;
3. disponibilizar essas tabelas para consulta;
4. permitir consumo posterior pelo Power BI.

Arquitetura:

```text
Azure Storage
IMDbMovies.csv
      ↓
Codex / projeto Python + PySpark
      ↓
Bronze Parquet
      ↓
Silver Parquet
      ↓
Data Quality
      ↓
Gold Parquet
      ↓
Azure Storage
      ↓
Azure Databricks
(somente leitura da Gold)
      ↓
Tabela Delta
      ↓
Power BI
```

---

# PARTE 1 — Recursos existentes

Utilize estas informações:

```text
Resource Group:
mateus-azure-rg

Storage Account:
armengdados

Container:
movies

Diretório do projeto:
projetomovies

Arquivo fonte:
projetomovies/data/IMDbMovies.csv
```

Caminho esperado:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/data/IMDbMovies.csv
```

Estrutura esperada no Storage após a execução:

```text
movies/
└── projetomovies/
    ├── data/
    │   └── IMDbMovies.csv
    │
    ├── bronze/
    │   └── imdb_movies/
    │
    ├── silver/
    │   └── imdb_movies/
    │
    └── gold/
        ├── <tabela_gold_1>/
        ├── <tabela_gold_2>/
        └── marts/
```

O pipeline deverá criar automaticamente os diretórios de saída necessários.

---

# PARTE 2 — Responsabilidade do projeto executado pelo Codex

Atue como um Engenheiro de Dados Python/PySpark e crie um projeto profissional utilizando arquitetura Medalhão.

O projeto deve:

```text
ler CSV no Azure Storage
        ↓
criar Bronze
        ↓
criar Silver
        ↓
executar validações
        ↓
criar Gold
        ↓
salvar todas as camadas no Azure Storage em Parquet
```

O projeto executado pelo Codex termina na camada:

```text
Gold Parquet
```

NÃO crie tabelas Delta durante o pipeline principal.

NÃO execute transformações de negócio no Databricks.

NÃO utilize DuckDB.

---

# 1. Inspeção obrigatória do CSV

Antes de implementar qualquer transformação:

1. leia o arquivo real;
2. identifique:
   - delimitador;
   - encoding;
   - nomes das colunas;
   - schema;
   - tipos aparentes;
   - quantidade de linhas;
   - nulos;
   - duplicados;
   - exemplos de valores;
   - colunas multivaloradas.

Não presuma colunas apenas porque o dataset é IMDb.

Documente as decisões tomadas.

O arquivo fonte é:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/data/IMDbMovies.csv
```

---

# 2. Camada Bronze

Leia o CSV utilizando PySpark.

Preserve os campos originais.

Adicione:

```text
arquivo_origem
data_hora_ingestao
```

Se tecnicamente útil:

```text
pipeline_run_id
```

Não faça tratamento semântico nessa camada.

Salve em Parquet:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/bronze/imdb_movies/
```

A execução deve ser idempotente.

---

# 3. Camada Silver

Leia exclusivamente os arquivos Bronze.

Faça os tratamentos necessários com base no conteúdo real do CSV.

Inclua quando aplicável:

- nomes de colunas em `snake_case`;
- trim de strings;
- strings vazias para NULL;
- conversão correta de tipos;
- tratamento de datas;
- tratamento de números;
- remoção controlada de duplicidades;
- criação de chave técnica determinística;
- manutenção dos metadados da Bronze.

Não invente regras.

Não utilize UDF Python quando funções nativas Spark resolverem.

Salve em Parquet:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/silver/imdb_movies/
```

---

# 4. Qualidade de dados

Crie validações reutilizáveis.

Valide no mínimo:

```text
dataset não vazio
chave técnica não nula
chave técnica única
duplicidades
tipos esperados
colunas obrigatórias
regras de domínio pertinentes
```

Uma falha crítica deve interromper o pipeline.

Registre métricas no log.

---

# 5. Camada Gold

Leia exclusivamente a Silver.

Crie a modelagem analítica adequada ao conteúdo encontrado no CSV.

Podem existir, somente quando os dados justificarem:

```text
dim_filme
dim_diretor
dim_genero
ponte_filme_genero
mart_filmes_por_ano
mart_avaliacao_por_genero
```

Esses nomes são apenas exemplos.

O Codex deve decidir o modelo após inspecionar o dataset real.

---

# 6. Persistência obrigatória da Gold

Todas as tabelas Gold devem ser gravadas como Parquet no Azure Storage.

Exemplo:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/dim_filme/

abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/dim_diretor/

abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/dim_genero/

abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/marts/mart_filmes_por_ano/
```

Cada tabela lógica deve possuir seu próprio diretório.

Não utilize:

```python
repartition(1)
```

ou:

```python
coalesce(1)
```

apenas para gerar um único arquivo Parquet.

Um dataset Parquet pode naturalmente possuir vários arquivos `part-*`.

---

# 7. O Databricks NÃO faz parte do ETL

Este requisito é obrigatório.

O Databricks NÃO deverá executar:

```text
Bronze
Silver
limpeza
deduplicação
casts
regras de negócio
modelagem Gold
agregações da Gold
```

Todos esses procedimentos devem acontecer antes, no pipeline executado pelo projeto criado pelo Codex.

O Databricks receberá dados já preparados.

---

# 8. Papel posterior do Databricks

Crie apenas um arquivo separado com instruções para utilização posterior no Databricks:

```text
databricks/create_delta_tables.py
```

Esse arquivo NÃO será executado automaticamente pelo pipeline.

Ele servirá apenas como referência para uma etapa manual posterior.

A função dele será somente:

```text
Gold Parquet
      ↓
spark.read.parquet(...)
      ↓
write.format("delta")
      ↓
tabela Delta
```

Nenhuma transformação adicional deve ocorrer.

---

# 9. Exemplo conceitual Databricks

O arquivo deverá produzir código equivalente a:

```python
gold_path = (
    "abfss://movies@armengdados.dfs.core.windows.net/"
    "projetomovies/gold/dim_filme/"
)

df = spark.read.parquet(gold_path)

(
    df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("movies.gold.dim_filme")
)
```

Adapte o código para todas as tabelas Gold realmente criadas.

Não faça:

```python
withColumn(...)
filter(...)
dropDuplicates(...)
join(...)
groupBy(...)
```

nessa etapa.

O DataFrame lido da Gold deve ser persistido como Delta sem alteração de negócio.

---

# 10. Separação clara

A arquitetura deve possuir esta fronteira:

```text
PIPELINE DE ENGENHARIA

CSV
 ↓
Bronze
 ↓
Silver
 ↓
Quality
 ↓
Gold Parquet
 ↓
FIM DO PIPELINE
```

Depois:

```text
ETAPA DATABRICKS

Gold Parquet
 ↓
Leitura
 ↓
Delta
 ↓
Power BI
```

---

# 11. Estrutura local do projeto

Crie:

```text
movies_azure/
│
├── config/
│   └── pipeline.yaml
│
├── src/
│   └── movies_pipeline/
│       ├── __init__.py
│       ├── bronze.py
│       ├── silver.py
│       ├── gold.py
│       ├── quality.py
│       ├── config.py
│       ├── logger.py
│       └── pipeline.py
│
├── databricks/
│   └── create_delta_tables.py
│
├── tests/
│   ├── conftest.py
│   ├── test_config.py
│   ├── test_silver.py
│   ├── test_quality.py
│   └── test_gold.py
│
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   └── databricks_powerbi.md
│
├── README.md
├── pyproject.toml
├── .gitignore
└── .env.example
```

---

# 12. Configuração

Crie:

```text
config/pipeline.yaml
```

Estrutura inicial:

```yaml
azure:
  resource_group: mateus-azure-rg
  storage_account: armengdados
  container: movies
  project_root: projetomovies

paths:
  source: "abfss://movies@armengdados.dfs.core.windows.net/projetomovies/data/IMDbMovies.csv"
  bronze: "abfss://movies@armengdados.dfs.core.windows.net/projetomovies/bronze/imdb_movies/"
  silver: "abfss://movies@armengdados.dfs.core.windows.net/projetomovies/silver/imdb_movies/"
  gold: "abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/"

databricks:
  catalog: movies
  schema: gold

pipeline:
  mode: full
```

Os caminhos devem ser centralizados.

Não espalhe caminhos hardcoded pelo código.

---

# 13. Segurança

Não salve no código:

```text
Storage Account Key
SAS Token
Client Secret
Personal Access Token
password
```

Não versione credenciais.

Autenticação deve utilizar mecanismos externos seguros.

---

# 14. Orquestração

O arquivo:

```text
src/movies_pipeline/pipeline.py
```

deve executar:

```text
Source
 ↓
Bronze
 ↓
Silver
 ↓
Quality
 ↓
Gold Parquet
```

Ao concluir a Gold:

```text
PIPELINE FINALIZADO
```

Não continue automaticamente para Delta.

---

# 15. Idempotência

A execução completa deve poder ser repetida sem multiplicar registros.

Documente a estratégia para:

```text
Bronze
Silver
Gold
```

Para este dataset estático, uma carga full com substituição controlada é aceitável.

---

# 16. Logs

Registre:

```text
arquivo fonte
linhas lidas
linhas Bronze
linhas Silver
duplicados removidos
resultado das validações
tabelas Gold criadas
linhas de cada tabela Gold
caminho de cada tabela Gold
```

Não registre segredos.

---

# 17. Testes

Utilize pytest.

Os testes não devem depender do Azure nem do CSV real.

Crie pequenos DataFrames de teste para validar:

```text
normalização
trim
NULL
casts
deduplicação
chave técnica
qualidade
Gold
```

---

# 18. README

O README deve explicar claramente:

```text
CSV Azure
 ↓
Bronze Parquet Azure
 ↓
Silver Parquet Azure
 ↓
Quality
 ↓
Gold Parquet Azure
```

Depois, em uma seção separada:

```text
Gold Parquet
 ↓
Databricks
 ↓
Delta
 ↓
Power BI
```

Deixe explícito:

> O Databricks não participa do tratamento dos dados deste projeto. Ele será utilizado somente após o pipeline, para leitura dos arquivos Gold em Parquet e criação das tabelas Delta.

---

# 19. Documento Databricks + Power BI

Crie:

```text
docs/databricks_powerbi.md
```

Explique os passos posteriores:

```text
1. abrir Azure Databricks;
2. acessar o caminho Gold;
3. ler cada tabela Parquet;
4. criar tabela Delta sem modificar os dados;
5. validar a tabela;
6. disponibilizá-la para consulta;
7. conectar o Power BI.
```

---

# 20. Não fazer

Não:

```text
usar DuckDB
usar Pandas como engine principal
criar Delta dentro do pipeline ETL
fazer transformação no Databricks
fazer modelagem Gold no Databricks
modificar Gold durante a criação Delta
inventar colunas
inventar regras
guardar credenciais
gerar arquivo Parquet único artificialmente
```

---

# 21. Entrega final

Ao terminar, mostre:

```text
árvore do projeto
schema encontrado no CSV
quantidade de linhas
problemas identificados
transformações Silver
regras de qualidade
tabelas Gold criadas
caminho Azure de cada tabela Gold
resultado dos testes
comando para executar o pipeline
```

Depois apresente separadamente:

```text
próxima etapa manual:
ler Gold no Databricks e criar tabelas Delta
```

Não execute a etapa Delta automaticamente.

---

# Regra principal

O projeto desenvolvido pelo Codex deve terminar com os dados Gold disponíveis em Parquet no Azure Storage.

O Azure Databricks será apenas consumidor dessa Gold.

Nenhuma limpeza, transformação ou regra de negócio será realizada posteriormente no Databricks.

No Databricks, o procedimento será somente:

```text
READ GOLD PARQUET
        ↓
CREATE DELTA TABLE
        ↓
POWER BI
```


---

# ADENDO FINAL — AMBIENTE VALIDADO E REGRAS DE EXECUÇÃO

Estas instruções têm prioridade sobre qualquer orientação conflitante acima.

## Ambiente validado

Execute o projeto pelo VS Code/Codex conectado ao WSL2 / Ubuntu, e não pelo Python nativo do Windows.

```text
Java: 17
Python no WSL: 3.14.4
PySpark: 4.2.0
Hadoop: 3.5.0
Conector: org.apache.hadoop:hadoop-azure:3.5.0
```

A leitura e a escrita no ADLS via `abfss://` já foram testadas com sucesso.

## Autenticação

Já existe o Service Principal `sp-movies-pipeline`, com `Storage Blob Data Contributor` no container `movies`.

Use exclusivamente as variáveis de ambiente já configuradas:

```text
AZURE_CLIENT_ID
AZURE_CLIENT_SECRET
AZURE_TENANT_ID
```

Nunca escreva ou imprima o secret. Não coloque credenciais em YAML, código, README, testes ou Git.

A SparkSession local deve incluir:

```python
.config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.5.0")
```

Configure ABFS/OAuth de forma centralizada com `ClientCredsTokenProvider`, usando as três variáveis acima. Não duplique essa configuração entre as camadas.

## Fonte validada

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/data/IMDbMovies.csv
```

O teste prévio encontrou 9.083 registros. Valide novamente durante a execução; não trate essa contagem como regra fixa.

Foram observadas estas colunas:

```text
Title
Summary
Director
Writer
Main Genres
Motion Picture Rating
Runtime
Release Year
Rating
Number of Ratings
Budget
Gross in US & Canada
Gross worldwide
Opening Weekend Gross in US & Canada
```

Também foram observados formatos como `2h 38m`, `6.7/10`, `38K`, `$100,000,000 (estimated)` e valores de opening weekend com data concatenada. Use isso apenas como pista para inspeção. As regras finais devem derivar dos dados reais.

## Fronteira obrigatória

O Codex deve implementar e executar:

```text
CSV ADLS
→ Bronze Parquet
→ Silver Parquet
→ Data Quality
→ Gold Parquet
→ FIM
```

O Databricks NÃO participa do ETL.

Crie apenas um arquivo de referência `databricks/create_delta_tables.py` para uso manual posterior:

```text
Gold Parquet
→ spark.read.parquet(...)
→ write.format("delta")
→ saveAsTable(...)
→ Power BI
```

Não faça limpeza, casts, deduplicação, joins, agregações ou regras de negócio nessa etapa.

## Segurança e Git

Crie `.env.example` com:

```text
AZURE_CLIENT_ID=
AZURE_CLIENT_SECRET=
AZURE_TENANT_ID=
```

Inclua no `.gitignore`:

```text
.env
.venv/
__pycache__/
.pytest_cache/
*.pyc
```

O projeto deve consumir as variáveis do ambiente atual. Não crie um `.env` com valores secretos automaticamente.

## Execução

Antes de implementar:

1. inspecione o workspace;
2. preserve arquivos úteis existentes;
3. valide a presença das variáveis sem mostrar seus valores;
4. valide o source;
5. apresente um plano curto;
6. implemente incrementalmente;
7. rode testes após etapas importantes;
8. execute o pipeline de integração se as credenciais estiverem disponíveis.

Não apenas gere código: execute e valide o que for possível.

## Testes

Use pytest para testes unitários independentes do Azure, com pequenos DataFrames Spark locais.

Teste, quando aplicável:

```text
trim
NULL
snake_case
casts
runtime
rating
number_of_ratings
valores monetários
deduplicação
chave técnica
quality
Gold
```

Separe testes unitários de integração Azure.

## Gold

A Gold deve ser modelada a partir da Silver real. Avalie cardinalidade de campos multivalorados antes de criar dimensões e pontes.

Evite dupla contagem de métricas em relacionamentos many-to-many.

Cada tabela Gold deve ser um dataset Parquet próprio em:

```text
abfss://movies@armengdados.dfs.core.windows.net/projetomovies/gold/
```

Não force arquivo único com `repartition(1)` ou `coalesce(1)`.

## Diretório de teste

O diretório:

```text
projetomovies/teste_write/
```

pode permanecer por enquanto. Não o use como fonte e não o considere parte da arquitetura Medalhão.

## Relatório final

Ao concluir, informe:

1. árvore final do projeto;
2. schema real;
3. contagem da origem;
4. problemas encontrados;
5. transformações Silver e justificativas;
6. regras de qualidade;
7. tabelas Gold e grão;
8. caminhos ADLS;
9. contagens por camada/tabela;
10. resultado dos testes;
11. comando exato para nova execução;
12. arquivos alterados;
13. limitações/pendências;
14. próxima etapa manual no Databricks.

A regra principal permanece: o pipeline termina em Gold Parquet no ADLS.


- `.../gold/marts/mart_rating_by_genre/`

Cada item é um dataset Parquet e pode conter vários arquivos `part-*`. A carga
full usa substituição controlada em todas as camadas, tornando a repetição
idempotente. Consulte `docs/architecture.md`, `docs/data_dictionary.md` e
`docs/databricks_powerbi.md` para decisões e operação.


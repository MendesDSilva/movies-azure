# Dicionário de dados

## Perfil da fonte

A configuração validada informa CSV UTF-8, delimitado por vírgula, com cabeçalho
e campos entre aspas; a leitura usa `multiLine=true` por causa de textos de
sinopse. A Bronze força os campos de origem como `string`, evitando inferências
instáveis. A execução faz novamente o perfil e registra contagem, colunas, nulos,
duplicatas exatas e incidência de vírgulas em campos candidatos a multivalorados.

No terminal desta entrega as variáveis Azure não estavam presentes, portanto a
contagem previamente observada de 9.083 linhas não foi promovida a resultado da
nova execução. Ela também não é usada como regra de qualidade.

## Colunas observadas na fonte

| Origem | Silver | Tipo Silver | Regra |
|---|---|---|---|
| Title | title | string | trim; vazio vira null |
| Summary | summary | string | trim; vazio vira null |
| Director | director | string | trim; vazio vira null |
| Writer | writer | string | trim; vazio vira null |
| Main Genres | main_genres | string | trim; separado apenas na Gold |
| Motion Picture Rating | motion_picture_rating | string | trim; vazio vira null |
| Runtime | runtime_minutes | integer | `2h 38m` vira 158 |
| Release Year | release_year | integer | cast decimal inteiro |
| Rating | rating | double | extrai número de `6.7/10` |
| Number of Ratings | number_of_ratings | long | expande K, M ou B |
| Budget | budget_usd | long | extrai valor em dólar |
| Gross in US & Canada | gross_us_canada_usd | long | extrai valor em dólar |
| Gross worldwide | gross_worldwide_usd | long | extrai valor em dólar |
| Opening Weekend Gross in US & Canada | opening_weekend_gross_us_canada_usd | long | separa valor em dólar |
| Opening Weekend Gross in US & Canada | opening_weekend_date | date | separa data `MMM d, yyyy` |

Também são mantidos `arquivo_origem`, `data_hora_ingestao` e `pipeline_run_id`.
`movie_key` é SHA-256 determinístico dos atributos Silver de negócio.

## Gold e grão

| Dataset | Grão |
|---|---|
| dim_movie | um filme Silver por `movie_key` |
| dim_genre | um nome de gênero distinto |
| bridge_movie_genre | um relacionamento filme–gênero |
| marts/mart_movies_by_year | um ano de lançamento |
| marts/mart_rating_by_genre | um gênero |


# Databricks e Power BI — etapa manual posterior

Esta etapa começa somente após `PIPELINE FINALIZADO`. O Databricks não participa
do tratamento dos dados deste projeto.

1. Abra o Azure Databricks e use um compute com acesso ao container `movies`.
2. Confirme que o catálogo `movies` e o schema `gold` existem.
3. Abra `databricks/create_delta_tables.py` em um notebook ou job manual.
4. Leia cada diretório Gold com `spark.read.parquet(...)`.
5. Grave o DataFrame, sem alteração, com `format("delta")` e `saveAsTable(...)`.
6. Valide contagem e schema das tabelas Delta contra os Parquets Gold.
7. Conceda as permissões de consulta necessárias.
8. No Power BI, conecte ao Azure Databricks, escolha o SQL Warehouse e selecione
   as tabelas `movies.gold.*`.

Não acrescente `withColumn`, `filter`, `dropDuplicates`, `join`, `groupBy` ou
qualquer regra de negócio ao código Databricks. Correções devem ser realizadas
no pipeline e a Gold deve ser publicada novamente.


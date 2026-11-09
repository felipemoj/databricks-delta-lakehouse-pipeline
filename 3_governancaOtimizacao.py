# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
CATALOGO = "lakehouse"

# COMMAND ----------

# MAGIC %md
# MAGIC Tabelas Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL lakehouse.silver.clientes;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY lakehouse.silver.clientes;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED lakehouse.silver.pedidos;

# COMMAND ----------

# MAGIC %md
# MAGIC Unity Catalog permissões

# COMMAND ----------

grants = [
    f"GRANT USE CATALOG ON CATALOG {CATALOGO} TO `account users`",
    f"GRANT USE SCHEMA ON SCHEMA {CATALOGO}.gold TO `account users`",
    f"GRANT SELECT ON SCHEMA {CATALOGO}.gold TO `account users`",
    f"GRANT USE SCHEMA ON SCHEMA {CATALOGO}.silver TO `account users`",
]

for grant in grants:
    try:
        spark.sql(grant)
        print("OK:", grant)
    except Exception as e:
        print("FALHOU:", grant, "->", str(e)[:150])

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA lakehouse.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC Criptografia de Dados pessoais(CPF)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION lakehouse.silver.mask_cpf(cpf STRING)
# MAGIC RETURN CASE
# MAGIC   WHEN is_account_group_member('admins') THEN cpf
# MAGIC   ELSE concat('***.***.***-', right(cpf, 2))
# MAGIC END;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW lakehouse.gold.clientes_mascarados AS
# MAGIC SELECT
# MAGIC   id_cliente,
# MAGIC   nome,
# MAGIC   email,
# MAGIC   lakehouse.silver.mask_cpf(cpf) AS cpf,
# MAGIC   cidade
# MAGIC FROM lakehouse.silver.clientes;
# MAGIC
# MAGIC SELECT * FROM lakehouse.gold.clientes_mascarados LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Testes de governança

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE lakehouse.silver.clientes_demo
# MAGIC TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
# MAGIC AS SELECT * FROM lakehouse.silver.clientes;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE lakehouse.silver.pedidos_demo
# MAGIC TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')
# MAGIC AS SELECT * FROM lakehouse.silver.pedidos;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE lakehouse.silver.clientes_demo
# MAGIC ALTER COLUMN cpf SET MASK lakehouse.silver.mask_cpf;
# MAGIC
# MAGIC SELECT id_cliente, cpf
# MAGIC FROM lakehouse.silver.clientes_demo
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC Time Travel e recuperação

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'atual' AS versao, count(*) AS qtd
# MAGIC FROM lakehouse.silver.clientes
# MAGIC UNION ALL
# MAGIC SELECT 'versao_1' AS versao, count(*)
# MAGIC FROM lakehouse.silver.clientes VERSION AS OF 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM lakehouse.silver.pedidos_demo
# MAGIC WHERE valor > 500;
# MAGIC
# MAGIC SELECT count(*) AS depois_do_delete
# MAGIC FROM lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE lakehouse.silver.pedidos_demo TO VERSION AS OF 0;
# MAGIC
# MAGIC SELECT count(*) AS depois_do_restore
# MAGIC FROM lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %md
# MAGIC Otimização

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE lakehouse.silver.pedidos_demo
# MAGIC ZORDER BY (id_cliente, data_pedido);

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES lakehouse.silver.pedidos_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM lakehouse.silver.pedidos_demo RETAIN 168 HOURS;

# COMMAND ----------

# MAGIC %md
# MAGIC Qualidade dos dados

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   row_expectations.dataset AS tabela,
# MAGIC   row_expectations.name AS expectation,
# MAGIC   SUM(row_expectations.passed_records) AS aprovados,
# MAGIC   SUM(row_expectations.failed_records) AS reprovados
# MAGIC FROM (
# MAGIC   SELECT explode(from_json(
# MAGIC     details:flow_progress.data_quality.expectations,
# MAGIC     'array<struct<name:string,dataset:string,passed_records:int,failed_records:int>>'
# MAGIC   )) AS row_expectations
# MAGIC   FROM event_log(TABLE(lakehouse.silver.clientes_limpos))
# MAGIC   WHERE event_type = 'flow_progress'
# MAGIC     AND details:flow_progress.data_quality.expectations IS NOT NULL
# MAGIC )
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 2;

# COMMAND ----------

# MAGIC %md
# MAGIC Verificando o CDC e o histórico SCD2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   'clientes_atuais' AS origem,
# MAGIC   count(*) AS quantidade
# MAGIC FROM lakehouse.silver.clientes;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   id_cliente,
# MAGIC   nome,
# MAGIC   cidade,
# MAGIC   __START_AT,
# MAGIC   __END_AT
# MAGIC FROM lakehouse.silver.clientes_historico
# MAGIC WHERE id_cliente IN (1, 2, 3, 31, 32)
# MAGIC ORDER BY id_cliente, __START_AT;
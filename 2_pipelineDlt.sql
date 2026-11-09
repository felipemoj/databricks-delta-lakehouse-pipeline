-- Databricks notebook source
CREATE OR REFRESH STREAMING TABLE lakehouse.bronze.clientes
COMMENT 'Dados de clientes recebidos dos arquivos JSON'
AS SELECT
  *,
  current_timestamp() AS ingest_ts,
  _metadata.file_path AS arquivo_origem
FROM STREAM read_files(
  '/Volumes/lakehouse/ecommerce/raw/clientes/',
  format => 'json'
);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lakehouse.bronze.pedidos
COMMENT 'Dados de pedidos recebidos dos arquivos JSON'
AS SELECT
  *,
  current_timestamp() AS ingest_ts,
  _metadata.file_path AS arquivo_origem
FROM STREAM read_files(
  '/Volumes/lakehouse/ecommerce/raw/pedidos/',
  format => 'json'
);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lakehouse.silver.clientes_limpos (
  CONSTRAINT id_nao_nulo
    EXPECT (id_cliente IS NOT NULL) ON VIOLATION DROP ROW,

  CONSTRAINT email_valido
    EXPECT (email RLIKE '^[^@]+@[^@]+\\.[^@]+$') ON VIOLATION DROP ROW,

  CONSTRAINT data_nao_futura
    EXPECT (data_evento <= current_timestamp()) ON VIOLATION DROP ROW,

  CONSTRAINT cpf_11_digitos
    EXPECT (length(cpf) = 11)
)
COMMENT 'Clientes após as validações de qualidade'
AS SELECT
  id_cliente,
  nome,
  email,
  cpf,
  cidade,
  operacao,
  CAST(data_evento AS TIMESTAMP) AS data_evento,
  ingest_ts
FROM STREAM(lakehouse.bronze.clientes);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lakehouse.silver.pedidos (
  CONSTRAINT id_pedido_nao_nulo
    EXPECT (id_pedido IS NOT NULL) ON VIOLATION DROP ROW,

  CONSTRAINT valor_positivo
    EXPECT (valor > 0) ON VIOLATION DROP ROW,

  CONSTRAINT cliente_informado
    EXPECT (id_cliente IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Pedidos após as validações de qualidade'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'pipelines.autoOptimize.zOrderCols' = 'id_cliente,data_pedido'
)
AS SELECT
  id_pedido,
  id_cliente,
  CAST(valor AS DECIMAL(12,2)) AS valor,
  CAST(data_pedido AS TIMESTAMP) AS data_pedido,
  ingest_ts
FROM STREAM(lakehouse.bronze.pedidos);

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lakehouse.silver.clientes
COMMENT 'Estado atual dos clientes após aplicação do CDC'
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'pipelines.autoOptimize.zOrderCols' = 'id_cliente'
);

CREATE FLOW cdc_clientes_scd1 AS AUTO CDC INTO lakehouse.silver.clientes
FROM STREAM(lakehouse.silver.clientes_limpos)
KEYS (id_cliente)
APPLY AS DELETE WHEN operacao = 'DELETE'
SEQUENCE BY data_evento
COLUMNS * EXCEPT (operacao, ingest_ts)
STORED AS SCD TYPE 1;

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE lakehouse.silver.clientes_historico
COMMENT 'Histórico das alterações dos clientes';

CREATE FLOW cdc_clientes_scd2 AS AUTO CDC INTO lakehouse.silver.clientes_historico
FROM STREAM(lakehouse.silver.clientes_limpos)
KEYS (id_cliente)
APPLY AS DELETE WHEN operacao = 'DELETE'
SEQUENCE BY data_evento
COLUMNS * EXCEPT (operacao, ingest_ts)
STORED AS SCD TYPE 2;

-- COMMAND ----------

CREATE TEMPORARY VIEW pedidos_com_cliente AS
SELECT
  p.id_pedido,
  p.id_cliente,
  p.valor,
  p.data_pedido,
  c.cidade
FROM lakehouse.silver.pedidos p
JOIN lakehouse.silver.clientes c USING (id_cliente);

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW lakehouse.gold.vendas_cidade_mes
COMMENT 'Vendas agrupadas por cidade e mês'
AS SELECT
  cidade,
  date_trunc('month', data_pedido) AS mes,
  count(*) AS qtd_pedidos,
  sum(valor) AS receita,
  round(avg(valor), 2) AS ticket_medio
FROM pedidos_com_cliente
GROUP BY cidade, date_trunc('month', data_pedido);

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW lakehouse.gold.top_clientes
COMMENT 'Clientes com maior valor total em pedidos'
AS SELECT
  c.id_cliente,
  c.nome,
  c.cidade,
  count(p.id_pedido) AS qtd_pedidos,
  sum(p.valor) AS total_gasto
FROM lakehouse.silver.clientes c
JOIN lakehouse.silver.pedidos p USING (id_cliente)
GROUP BY c.id_cliente, c.nome, c.cidade;
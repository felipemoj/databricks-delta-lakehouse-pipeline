
# Data Lakehouse Pipeline with Databricks and Delta Lake

**Data Engineering | Databricks | Delta Lake | CDC | SCD | Lakeflow**

[🇧🇷 Português](#versão-em-português) | [🇺🇸 English](#overview)

## Overview

This academic Data Engineering project was developed as part of the postgraduate program in Data Engineering, Big Data and Artificial Intelligence at Instituto Infnet.

The project implements a Data Lakehouse for an e-commerce scenario using Databricks, Delta Lake, and Lakeflow Declarative Pipelines.

It demonstrates incremental data ingestion, data transformation, Change Data Capture (CDC), Slowly Changing Dimensions (SCD), data quality, governance, and analytical processing.

The solution follows the Medallion Architecture, organizing data into Bronze, Silver, and Gold layers.

## Technologies

- Python
- SQL
- Databricks
- Delta Lake
- Lakeflow Declarative Pipelines
- Unity Catalog
- Change Data Capture (CDC)
- Slowly Changing Dimensions (SCD Type 1 and Type 2)

## Architecture

**Synthetic JSON Data → Bronze → Silver → Gold → Analytics**

### Data Generation

The project simulates an e-commerce environment by generating synthetic data across three ingestion batches.

A total of 850 order records are generated to demonstrate incremental processing and data changes.

### Bronze Layer — Ingestion

- Incremental ingestion of JSON files.
- Preservation of source records.
- Organization of raw data within the Lakehouse.
- Preparation of data for downstream transformations.

### Silver Layer — Transformation

- Data cleaning and transformation.
- Change Data Capture (CDC) processing.
- SCD Type 1 for updating existing records.
- SCD Type 2 for preserving historical changes.
- Data quality validation using Expectations.

### Gold Layer — Analytics

- Creation of curated analytical datasets.
- Materialized views for business analysis.
- Aggregation of business metrics.
- Preparation of datasets for analytical queries.

## Data Governance and Optimization

The project demonstrates several Delta Lake and Databricks capabilities:

- Data governance using Unity Catalog.
- CPF masking to protect sensitive information.
- Historical data access using Delta Lake Time Travel.
- Table optimization using `OPTIMIZE` and `Z-ORDER`.
- Data maintenance using `VACUUM`.
- Access management using SQL permissions.

**Security note:** Permission-granting commands included in the project are educational examples. Review their scope before executing them in a shared or production workspace.

## Project Results

**Scope:** This project demonstrates incremental ingestion, CDC and historical tracking using 850 synthetic order records. It is separate from the batch Spark project and is not a large-scale benchmark.

- Three simulated ingestion batches.
- 850 synthetic order records generated.
- Incremental data processing with CDC.
- Historical record management using SCD Type 2.
- Data quality rules with Expectations.
- Analytical datasets and materialized views.

## Repository Structure

```text
databricks-delta-lakehouse-pipeline/
├── 1_gerarDados.py
├── 2_pipelineDlt.sql
├── 3_governancaOtimizacao.py
└── README.md
```

### File Descriptions

**1_gerarDados.py**

Generates synthetic e-commerce data and simulates incremental ingestion batches.

**2_pipelineDlt.sql**

Defines the Lakeflow pipeline, including Bronze, Silver, and Gold layers, data transformations, quality rules, and change tracking.

**3_governancaOtimizacao.py**

Contains governance, access control, data masking, Delta Lake maintenance, and optimization operations.

## How to Run

This project requires a Databricks workspace with Delta Lake, Unity Catalog, and Lakeflow Declarative Pipelines support.

1. Configure a Databricks workspace and the required permissions.
2. Review catalog, schema, and storage paths in the scripts.
3. Execute `1_gerarDados.py` to generate the synthetic datasets.
4. Create and configure a Lakeflow Declarative Pipeline using `2_pipelineDlt.sql`.
5. Run the pipeline to process the Medallion layers.
6. Review and execute the applicable commands from `3_governancaOtimizacao.py`.

**Note:** This project was developed for Databricks. Some configurations and permissions depend on the workspace environment.

---

# Versão em Português

## Visão Geral

Este projeto acadêmico foi desenvolvido durante a pós-graduação em Engenharia de Dados: Big Data e IA do Instituto Infnet.

O projeto implementa um Data Lakehouse para um cenário de e-commerce utilizando Databricks, Delta Lake e Lakeflow Declarative Pipelines.

Seu objetivo é demonstrar ingestão incremental, transformação de dados, Change Data Capture (CDC), Slowly Changing Dimensions (SCD), qualidade de dados, governança e processamento analítico.

A solução utiliza a arquitetura Medallion, dividida nas camadas Bronze, Silver e Gold.

## Tecnologias Utilizadas

- Python
- SQL
- Databricks
- Delta Lake
- Lakeflow Declarative Pipelines
- Unity Catalog
- Change Data Capture (CDC)
- Slowly Changing Dimensions (SCD Type 1 e Type 2)

## Arquitetura

**Dados JSON Sintéticos → Bronze → Silver → Gold → Análises**

### Geração de Dados

O projeto simula um ambiente de e-commerce por meio da geração de dados sintéticos distribuídos em três lotes de ingestão.

São gerados 850 registros de pedidos para demonstrar processamento incremental e alterações nos dados.

### Camada Bronze — Ingestão

- Ingestão incremental de arquivos JSON.
- Preservação dos registros de origem.
- Organização dos dados brutos no Lakehouse.
- Preparação dos dados para transformações posteriores.

### Camada Silver — Transformação

- Limpeza e transformação de dados.
- Processamento de Change Data Capture (CDC).
- Implementação de SCD Type 1 para atualização de registros.
- Implementação de SCD Type 2 para preservação do histórico.
- Validação de qualidade utilizando Expectations.

### Camada Gold — Análise

- Criação de conjuntos de dados analíticos.
- Views materializadas para análise de negócios.
- Agregação de indicadores de negócio.
- Preparação dos dados para consultas analíticas.

## Governança e Otimização

O projeto demonstra funcionalidades de governança e otimização no Databricks:

- Governança de dados utilizando Unity Catalog.
- Mascaramento de CPF para proteção de informações sensíveis.
- Consulta a versões históricas utilizando Delta Lake Time Travel.
- Otimização de tabelas com `OPTIMIZE` e `Z-ORDER`.
- Manutenção de dados utilizando `VACUUM`.
- Gerenciamento de acesso por meio de permissões SQL.

**Observação de segurança:** Os comandos de concessão de permissões são exemplos acadêmicos. Revise seu alcance antes de executá-los em ambientes compartilhados ou de produção.

## Resultados do Projeto

**Escopo:** Este projeto demonstra ingestão incremental, CDC e histórico com 850 registros sintéticos de pedidos. É distinto do projeto Spark em lote e não constitui um benchmark de grande escala.

- Simulação de três lotes de ingestão.
- Geração de 850 registros sintéticos de pedidos.
- Processamento incremental com CDC.
- Gerenciamento de histórico com SCD Type 2.
- Regras de qualidade de dados com Expectations.
- Criação de datasets analíticos e views materializadas.

## Estrutura do Repositório

```text
databricks-delta-lakehouse-pipeline/
├── 1_gerarDados.py
├── 2_pipelineDlt.sql
├── 3_governancaOtimizacao.py
└── README.md
```

### Descrição dos Arquivos

**1_gerarDados.py**

Gera dados sintéticos de e-commerce e simula lotes de ingestão incremental.

**2_pipelineDlt.sql**

Define o pipeline Lakeflow, incluindo as camadas Bronze, Silver e Gold, transformações, regras de qualidade e controle de alterações.

**3_governancaOtimizacao.py**

Contém operações de governança, controle de acesso, mascaramento de dados, manutenção e otimização de tabelas Delta Lake.

## Como Executar

O projeto requer um workspace Databricks com suporte a Delta Lake, Unity Catalog e Lakeflow Declarative Pipelines.

1. Configure o workspace Databricks e as permissões necessárias.
2. Revise os nomes de catálogo, schema e caminhos de armazenamento.
3. Execute `1_gerarDados.py` para gerar os dados sintéticos.
4. Crie e configure um Lakeflow Declarative Pipeline utilizando `2_pipelineDlt.sql`.
5. Execute o pipeline para processar as camadas Medallion.
6. Revise e execute os comandos aplicáveis de `3_governancaOtimizacao.py`.

**Observação:** O projeto foi desenvolvido para Databricks. Algumas configurações e permissões dependem do ambiente utilizado.

---

## Author / Autor

**Felipe Martins de Oliveira Júnior**

Computer Science Graduate | Data Engineering Postgraduate Student

- LinkedIn: https://linkedin.com/in/felipemoj
- GitHub: https://github.com/felipemoj

Academic project developed at Instituto Infnet.

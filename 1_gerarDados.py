# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Configuração do ambiente
CATALOGO = "lakehouse"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.ecommerce")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.ecommerce.raw")

BASE = f"/Volumes/{CATALOGO}/ecommerce/raw"
print(f"Volume de dados: {BASE}")

# COMMAND ----------

import json
import os
import random
from datetime import datetime, timedelta

random.seed(42)

nomes = [
    "Ana", "Bruno", "Camila", "Daniel", "Eduarda", "Felipe",
    "Gabriel", "Helena", "João", "Larissa", "Lucas", "Mariana",
    "Mateus", "Rafael", "Sofia", "Thiago", "Vanessa", "Vinicius"
]

sobrenomes = [
    "Almeida", "Barbosa", "Cardoso", "Costa", "Dias", "Ferreira",
    "Gomes", "Lima", "Mendes", "Monteiro", "Oliveira", "Pereira",
    "Ramos", "Rocha", "Santos", "Silva", "Souza", "Teixeira"
]

cidades = [
    "Aracaju", "Salvador", "Recife", "Maceió", "João Pessoa",
    "Natal", "Fortaleza", "São Paulo", "Rio de Janeiro", "Curitiba",
    "Belo Horizonte"
]


def gerar_cpf():
    return "".join(str(random.randint(0, 9)) for _ in range(11))


def formatar_data(data):
    return data.strftime("%Y-%m-%dT%H:%M:%S")


def gerar_clientes(ids, operacao, data_evento):
    clientes = []

    for cliente_id in ids:
        nome = f"{random.choice(nomes)} {random.choice(sobrenomes)}"
        primeiro_nome = nome.split()[0].lower()

        clientes.append({
            "id_cliente": cliente_id,
            "nome": nome,
            "email": f"{primeiro_nome}{cliente_id}@exemplo.com",
            "cpf": gerar_cpf(),
            "cidade": random.choice(cidades),
            "operacao": operacao,
            "data_evento": formatar_data(data_evento),
        })

    return clientes


def gerar_pedidos(quantidade, id_inicial, maior_cliente, data_evento):
    pedidos = []

    for numero in range(quantidade):
        pedidos.append({
            "id_pedido": id_inicial + numero,
            "id_cliente": random.randint(1, maior_cliente),
            "valor": round(random.uniform(20, 900), 2),
            "data_pedido": formatar_data(
                data_evento - timedelta(days=random.randint(0, 20))
            ),
        })

    return pedidos

def salvar_json(registros, pasta, arquivo):
    caminho = f"{BASE}/{pasta}"
    os.makedirs(caminho, exist_ok=True)

    with open(f"{caminho}/{arquivo}", "w", encoding="utf-8") as f:
        for registro in registros:
            f.write(json.dumps(registro, ensure_ascii=False) + "\n")

    print(f"{pasta}/{arquivo} -> {len(registros)} registros")

# COMMAND ----------

# Primeiro lote: carga inicial
lote1_data = datetime.now() - timedelta(days=2)

clientes = gerar_clientes(range(1, 201), "INSERT", lote1_data)
pedidos = gerar_pedidos(500, 1, 200, lote1_data)

salvar_json(clientes, "clientes", "lote_1.json")
salvar_json(pedidos, "pedidos", "lote_1.json")

# COMMAND ----------

# Conferência rápida dos arquivos gerados
display(dbutils.fs.ls(f"{BASE}/clientes"))
display(dbutils.fs.ls(f"{BASE}/pedidos"))

# COMMAND ----------

# MAGIC %md
# MAGIC Rode o pipeline antes de continuar

# COMMAND ----------

# Segundo lote: alterações e novos clientes
lote2_data = datetime.now() - timedelta(days=1)

clientes_lote2 = (
    gerar_clientes(range(1, 31), "UPDATE", lote2_data)
    + gerar_clientes(range(31, 41), "DELETE", lote2_data)
    + gerar_clientes(range(201, 231), "INSERT", lote2_data)
)

salvar_json(clientes_lote2, "clientes", "lote_2.json")
salvar_json(
    gerar_pedidos(200, 501, 230, lote2_data),
    "pedidos",
    "lote_2.json",
)

# COMMAND ----------

# Terceiro lote: mais algumas alterações
lote3_data = datetime.now() - timedelta(hours=1)

clientes_lote3 = (
    gerar_clientes(range(100, 131), "UPDATE", lote3_data)
    + gerar_clientes(range(41, 46), "DELETE", lote3_data)
    + gerar_clientes(range(231, 261), "INSERT", lote3_data)
)

salvar_json(clientes_lote3, "clientes", "lote_3.json")
salvar_json(
    gerar_pedidos(150, 701, 260, lote3_data),
    "pedidos",
    "lote_3.json",
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM lakehouse.gold.vendas_cidade_mes;
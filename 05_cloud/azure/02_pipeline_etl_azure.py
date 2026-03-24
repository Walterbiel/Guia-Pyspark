# =============================================================
# 02 — Pipeline ETL Completo no Azure Synapse Analytics
# =============================================================
# Este script implementa um pipeline ETL de ponta a ponta
# seguindo a arquitetura Medallion (Bronze → Silver → Gold):
#
#  BRONZE (Raw): dados brutos sem transformação
#      ↓
#  SILVER (Cleaned): dados limpos, tipados, sem duplicatas
#      ↓
#  GOLD (Aggregated): dados prontos para consumo analítico
#
# O pipeline é idempotente: pode ser re-executado sem duplicar dados
# =============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, year, month, to_date, current_timestamp,
    lit, when, isnan, isnull, trim, upper, lower,
    sum, avg, count, round, countDistinct,
    regexp_replace, to_timestamp
)
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType


# ─────────────────────────────────────────────────────────────
# CONFIGURAÇÃO
# ─────────────────────────────────────────────────────────────

# Em Synapse, spark já está disponível
# Em ambiente local para testes:
try:
    _ = spark.version  # testa se spark está disponível (Synapse/Databricks)
except NameError:
    spark = (
        SparkSession.builder
        .appName("Pipeline_ETL_Azure")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

# Configurações do pipeline
# Em produção, substitua pelos caminhos reais do ADLS
STORAGE_ACCOUNT = "meuStorage"
CONTAINER = "lakehouse"

# Para demonstração, usamos caminhos locais
CAMINHO_BRONZE = "/tmp/medallion/bronze"
CAMINHO_SILVER = "/tmp/medallion/silver"
CAMINHO_GOLD   = "/tmp/medallion/gold"

print(f"Spark {spark.version} — Pipeline ETL iniciando...")


# ─────────────────────────────────────────────────────────────
# CAMADA BRONZE — Ingestão Bruta
# Salvar os dados exatamente como vieram da fonte
# Sem transformações, sem limpeza
# Objetivo: ter o dado original sempre disponível para reprocessamento
# ─────────────────────────────────────────────────────────────

print("\n" + "="*60)
print("CAMADA BRONZE — Ingestão")
print("="*60)

# Simular dados brutos de uma API ou sistema transacional
# (em produção, leria de um blob storage, banco de dados, etc.)
dados_brutos = [
    # Dados normais
    (1,  "2024-01-05", "101", "201", "2",   "150.00", "300.00",  "Sudeste",      "Concluído"),
    (2,  "2024-01-07", "102", "202", "1",   " 89.90", "89.90",   "Sul",          "Concluído"),
    (3,  "2024-01-10", "103", "203", "5",   "45.00",  "225.00",  "Nordeste",     "Concluído"),
    # Problemas de qualidade (propositais para demonstrar limpeza)
    (4,  "2024-01-12", "104", "201", "abc", "150.00", "450.00",  "Norte",        "Cancelado"),  # quantidade inválida
    (5,  "2024-01-15", "105", "204", "1",   "299.90", "299.90",  "centro-oeste", "Concluído"),  # região em minúsculo
    (6,  "2024-02-01", "101", "205", "2",   "79.90",  " 159.80", "Sudeste ",     "Concluído"),  # espaços extras
    (7,  "2024-02-05", "102", "206", "1",   "499.90", "499.90",  "Sul",          "PENDENTE"),   # status em maiúsculo
    (8,  "2024-02-10", "103", "201", "4",   "150.00", "600.00",  "Nordeste",     "Concluído"),
    (9,  "2024-02-15", None,  "202", "2",   "89.90",  "179.80",  "Sudeste",      "Concluído"),  # cliente nulo
    (10, "2024-03-01", "107", "203", "3",   "45.00",  "135.00",  "Norte",        "Concluído"),
    # Duplicata (propositalmente)
    (3,  "2024-01-10", "103", "203", "5",   "45.00",  "225.00",  "Nordeste",     "Concluído"),  # duplicata do registro 3
]

# Todos os campos como STRING no Bronze — dados brutos sem tipagem
colunas_bronze = [
    "id_venda", "data_venda", "id_cliente", "id_produto",
    "quantidade", "valor_unitario", "valor_total", "regiao", "status"
]

df_bronze = spark.createDataFrame(dados_brutos, colunas_bronze)

# Adicionar metadados de ingestão
df_bronze = df_bronze.withColumn(
    "dt_ingestao",           # quando foi ingerido
    current_timestamp()
).withColumn(
    "fonte",                 # de onde veio
    lit("sistema_vendas_v2")
)

# Salvar na camada Bronze — sem transformações!
(
    df_bronze
    .write
    .mode("overwrite")
    .format("parquet")           # Bronze geralmente em Parquet ou Delta
    .save(CAMINHO_BRONZE)
)

qtd_bronze = spark.read.parquet(CAMINHO_BRONZE).count()
print(f"✅ Bronze: {qtd_bronze} registros salvos (incluindo dados sujos e duplicatas)")


# ─────────────────────────────────────────────────────────────
# CAMADA SILVER — Limpeza e Padronização
# Aqui fazemos:
# - Remover duplicatas
# - Converter tipos de dados
# - Limpar espaços e padronizar textos
# - Tratar nulos
# - Validar e filtrar registros inválidos
# - Documentar o que foi removido
# ─────────────────────────────────────────────────────────────

print("\n" + "="*60)
print("CAMADA SILVER — Limpeza")
print("="*60)

# Ler da camada Bronze
df_raw = spark.read.parquet(CAMINHO_BRONZE)
total_raw = df_raw.count()
print(f"Bronze: {total_raw} registros (entrada)")

# ─── Passo 1: Remover duplicatas baseado na chave natural ───
df_sem_dup = df_raw.dropDuplicates(["id_venda", "data_venda"])
removidos_dup = total_raw - df_sem_dup.count()
print(f"  Removidas {removidos_dup} duplicata(s)")

# ─── Passo 2: Limpeza de texto (trim + padronização) ───
df_limpo = (
    df_sem_dup
    # Remover espaços das bordas de todas as colunas de texto
    .withColumn("regiao",  trim(col("regiao")))
    .withColumn("status",  trim(col("status")))
    # Padronizar capitalização
    .withColumn("regiao",
        when(lower(trim(col("regiao"))) == "centro-oeste", "Centro-Oeste")
        .when(lower(trim(col("regiao"))) == "sudeste", "Sudeste")
        .when(lower(trim(col("regiao"))) == "sul", "Sul")
        .when(lower(trim(col("regiao"))) == "nordeste", "Nordeste")
        .when(lower(trim(col("regiao"))) == "norte", "Norte")
        .otherwise(trim(col("regiao")))
    )
    .withColumn("status",
        when(lower(trim(col("status"))) == "concluído", "Concluído")
        .when(lower(trim(col("status"))) == "cancelado", "Cancelado")
        .when(lower(trim(col("status"))) == "pendente", "Pendente")
        .otherwise(trim(col("status")))
    )
    .withColumn("valor_total",  trim(col("valor_total")))
    .withColumn("valor_unitario", trim(col("valor_unitario")))
)

# ─── Passo 3: Conversão de tipos ───
df_tipado = (
    df_limpo
    .withColumn("id_venda",      col("id_venda").cast(IntegerType()))
    .withColumn("data_venda",    to_date(col("data_venda"), "yyyy-MM-dd"))
    .withColumn("id_cliente",    col("id_cliente").cast(IntegerType()))
    .withColumn("id_produto",    col("id_produto").cast(IntegerType()))
    .withColumn("quantidade",    col("quantidade").cast(IntegerType()))  # pode virar null se inválido
    .withColumn("valor_unitario",col("valor_unitario").cast(DoubleType()))
    .withColumn("valor_total",   col("valor_total").cast(DoubleType()))
    .withColumn("ano",           year(to_date(col("data_venda"))))
    .withColumn("mes",           month(to_date(col("data_venda"))))
)

# ─── Passo 4: Filtrar registros inválidos ───
df_valido = df_tipado.filter(
    col("id_venda").isNotNull() &           # id é obrigatório
    col("data_venda").isNotNull() &         # data é obrigatória
    col("quantidade").isNotNull() &         # quantidade deve ser numérica
    col("quantidade") > 0 &                # quantidade deve ser positiva
    col("valor_total").isNotNull() &        # valor é obrigatório
    col("valor_total") > 0                  # valor deve ser positivo
)

# ─── Registrar registros rejeitados para auditoria ───
df_rejeitado = df_tipado.filter(
    col("id_venda").isNull() |
    col("data_venda").isNull() |
    col("quantidade").isNull() |
    col("quantidade") <= 0 |
    col("valor_total").isNull() |
    col("valor_total") <= 0
).withColumn("motivo_rejeicao",
    when(col("quantidade").isNull() | (col("quantidade") <= 0), "quantidade_invalida")
    .when(col("valor_total").isNull() | (col("valor_total") <= 0), "valor_invalido")
    .when(col("id_cliente").isNull(), "cliente_nulo")
    .otherwise("outro")
)

qtd_rejeitado = df_rejeitado.count()
qtd_silver = df_valido.count()
print(f"  Rejeitados por qualidade: {qtd_rejeitado}")
print(f"  Silver válido: {qtd_silver} registros")

# Selecionar colunas finais da camada Silver
df_silver = df_valido.select(
    "id_venda", "data_venda", "ano", "mes",
    "id_cliente", "id_produto",
    "quantidade", "valor_unitario", "valor_total",
    "regiao", "status", "dt_ingestao"
)

# Salvar Silver como Delta (ACID, versionamento)
(
    df_silver
    .write
    .mode("overwrite")
    .format("parquet")
    .partitionBy("ano", "mes")
    .save(CAMINHO_SILVER)
)

print(f"✅ Silver: {qtd_silver} registros salvos e particionados por ano/mes")


# ─────────────────────────────────────────────────────────────
# CAMADA GOLD — Agregações e KPIs para Consumo
# Dados prontos para dashboards, relatórios e análises
# ─────────────────────────────────────────────────────────────

print("\n" + "="*60)
print("CAMADA GOLD — Agregações")
print("="*60)

df_silver_lido = spark.read.parquet(CAMINHO_SILVER)

# ─── Gold 1: KPIs por Região e Mês ───
df_gold_regiao_mes = (
    df_silver_lido
    .filter(col("status") == "Concluído")
    .groupBy("ano", "mes", "regiao")
    .agg(
        count("*").alias("total_pedidos"),
        countDistinct("id_cliente").alias("clientes_unicos"),
        round(sum("valor_total"), 2).alias("receita_total"),
        round(avg("valor_total"), 2).alias("ticket_medio"),
        round(sum("quantidade"), 0).alias("itens_vendidos")
    )
    .orderBy("ano", "mes", "regiao")
    .withColumn("dt_processamento", current_timestamp())
)

(
    df_gold_regiao_mes
    .write
    .mode("overwrite")
    .format("parquet")
    .save(f"{CAMINHO_GOLD}/kpis_regiao_mes")
)

print(f"✅ Gold KPIs por Região/Mês: {df_gold_regiao_mes.count()} registros")
df_gold_regiao_mes.show(truncate=False)

# ─── Gold 2: Ranking de clientes (top clientes por receita) ───
df_gold_clientes = (
    df_silver_lido
    .filter(col("status") == "Concluído")
    .groupBy("id_cliente")
    .agg(
        count("*").alias("total_pedidos"),
        round(sum("valor_total"), 2).alias("receita_total"),
        round(avg("valor_total"), 2).alias("ticket_medio")
    )
    .orderBy(col("receita_total").desc())
    .withColumn("dt_processamento", current_timestamp())
)

(
    df_gold_clientes
    .write
    .mode("overwrite")
    .format("parquet")
    .save(f"{CAMINHO_GOLD}/ranking_clientes")
)

print(f"✅ Gold Ranking Clientes: {df_gold_clientes.count()} registros")
df_gold_clientes.show(truncate=False)


# ─────────────────────────────────────────────────────────────
# SUMÁRIO DO PIPELINE
# ─────────────────────────────────────────────────────────────

print("\n" + "="*60)
print("SUMÁRIO DO PIPELINE ETL")
print("="*60)
print(f"Bronze (raw):          {qtd_bronze} registros")
print(f"Silver (cleaned):      {qtd_silver} registros  ({removidos_dup} dups + {qtd_rejeitado} inválidos removidos)")
print(f"Gold KPIs por região:  {df_gold_regiao_mes.count()} registros")
print(f"Gold ranking clientes: {df_gold_clientes.count()} registros")
print("\n✅ Pipeline ETL Azure concluído com sucesso!")

spark.stop() if not hasattr(spark, "_sc") else None

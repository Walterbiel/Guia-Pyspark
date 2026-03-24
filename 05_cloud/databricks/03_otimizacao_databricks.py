# =============================================================
# 03 — Otimizações específicas do Databricks
# =============================================================
# Databricks oferece otimizações além do Apache Spark padrão:
# - Photon Engine: engine de execução escrito em C++
# - Delta Cache: cache de dados em SSD dos workers
# - AQE avançado: Adaptive Query Execution no Databricks Runtime
# - Cluster Auto Scaling e Spot Instances
# - Liquid Clustering: alternativa ao particionamento estático
# =============================================================

from pyspark.sql.functions import col, sum, count, broadcast, round


# ─────────────────────────────────────────────────────────────
# PARTE 1: Photon Engine
# ─────────────────────────────────────────────────────────────

# Photon é o engine de execução nativo do Databricks, escrito em C++
# Em vez de gerar bytecode Java (como o Spark padrão), o Photon
# gera código nativo do sistema operacional — muito mais rápido!

# Verificar se o Photon está ativo no cluster atual
photon_ativo = spark.conf.get("spark.databricks.photon.enabled", "false")
print(f"Photon Engine ativo: {photon_ativo}")

# Para ativar o Photon:
# 1. No Databricks: Edit Cluster → Enable Photon Acceleration
# 2. Requer Databricks Runtime 9.1+

print("""
=== Photon Engine — O que acelera? ===

✅ Aggregations (sum, avg, count)
✅ Joins (especialmente BroadcastHashJoin)
✅ Filter pushdown
✅ Parquet/Delta reads e writes
✅ Sort e OrderBy

⚠️ Não acelera: UDFs Python, MLlib, streaming (parcialmente)

Ganho típico: 2x a 4x mais rápido para workloads analíticos
""")


# ─────────────────────────────────────────────────────────────
# PARTE 2: Delta Cache (I/O Cache)
# ─────────────────────────────────────────────────────────────

# Delta Cache faz cache transparente dos dados lidos do storage
# em SSD local dos workers — automático e mais rápido que reler da nuvem

# Verificar se Delta Cache está ativo
delta_cache = spark.conf.get("spark.databricks.io.cache.enabled", "false")
print(f"Delta Cache ativo: {delta_cache}")

# Ativar manualmente (geralmente já está ativo em clusters Databricks Premium)
spark.conf.set("spark.databricks.io.cache.enabled", "true")

# Ver métricas do cache
# (Execute na Spark UI ou via Ganglia Metrics no cluster)
print("""
=== Delta Cache vs Spark Cache ===

Spark cache() → armazena em RAM, você gerencia manualmente
Delta Cache   → armazena em SSD automaticamente, transparente

Delta Cache é AUTOMÁTICO: a 2ª leitura do mesmo dado é muito mais rápida,
sem você precisar chamar .cache() explicitamente!
""")


# ─────────────────────────────────────────────────────────────
# PARTE 3: Configurações de AQE no Databricks
# ─────────────────────────────────────────────────────────────

# AQE (Adaptive Query Execution) — presente no Spark 3+
# No Databricks, o AQE é mais avançado e vem pré-configurado

# Habilitar AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")

# AQE otimiza automaticamente:
# 1. Coalesce de partições após shuffle (evita muitas partições pequenas)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", str(128 * 1024 * 1024))  # 128MB ideal

# 2. Converte SortMergeJoin para BroadcastHashJoin dinamicamente
#    se descobrir durante execução que uma tabela é pequena
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(30 * 1024 * 1024))  # 30MB

# 3. Otimização de skew (dados desiguais entre partições)
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

print("✅ AQE configurado!")

# Criar dados de exemplo para demonstrar o AQE
dados = [(i, f"categoria_{i % 5}", float(i * 100)) for i in range(1, 101)]
df_grande = spark.createDataFrame(dados, ["id", "categoria", "valor"])

# Groupby com AQE — o Spark vai ajustar as partições automaticamente
resultado = (
    df_grande
    .groupBy("categoria")
    .agg(
        count("*").alias("qtd"),
        round(sum("valor"), 2).alias("total")
    )
)

resultado.explain(mode="formatted")  # observe "AQEShuffleRead" no plano


# ─────────────────────────────────────────────────────────────
# PARTE 4: Liquid Clustering (Databricks 13.3+)
# Alternativa moderna ao partitionBy() estático
# ─────────────────────────────────────────────────────────────

print("""
=== Liquid Clustering vs partitionBy ===

partitionBy('coluna'):
  ✅ Simples e bem suportado
  ❌ Imutável: precisa reescrever para mudar
  ❌ Problemas com alta/baixa cardinalidade
  ❌ Data skew se partições não forem uniformes

Liquid Clustering:
  ✅ Otimiza o layout automaticamente em background
  ✅ Pode ser alterado sem reescrever os dados
  ✅ Funciona bem com qualquer cardinalidade
  ✅ Integrado com OPTIMIZE

Como usar (Databricks 13.3+):
  -- SQL:
  CREATE TABLE vendas_lc
  CLUSTER BY (id_cliente, data_venda)
  AS SELECT * FROM vendas;

  -- OPTIMIZE reclusteriza automaticamente
  OPTIMIZE vendas_lc;
""")

# Exemplo de criação com SQL
try:
    spark.sql("""
        CREATE OR REPLACE TABLE vendas_liquid_cluster
        USING DELTA
        CLUSTER BY (id_cliente, data_venda)
        AS
        SELECT * FROM vendas_db
    """)
    print("✅ Tabela com Liquid Clustering criada!")
except Exception as e:
    print(f"Liquid Clustering requer Databricks 13.3+: {e}")


# ─────────────────────────────────────────────────────────────
# PARTE 5: Boas práticas de cluster sizing
# ─────────────────────────────────────────────────────────────

print("""
=== Boas práticas de cluster no Databricks ===

ESCOLHA DO NODE:
  Development/Teste: Standard_DS3_v2 (4 cores, 14 GB RAM)
  Produção analítica: Memory Optimized (ex: Standard_E16s_v3)
  ML/GPU: GPU instances (NC6, NC12...)

AUTO SCALING:
  Ative sempre para jobs de produção
  Min workers: 2-4 (para disponibilidade)
  Max workers: baseado no pico esperado

SPOT INSTANCES:
  Use para jobs tolerantes a falhas
  60-90% mais barato que on-demand
  Configure via: Advanced Options → Spot Instances

CLUSTER POOLS:
  Pré-aloca instâncias para reduzir cold start
  Ideal quando você tem muitos jobs frequentes

JOBS vs INTERACTIVE:
  Interactive clusters: para desenvolvimento e exploração
  Job clusters: para produção — mais barato, escala e termina automaticamente
""")

print("\n=== Script de Otimizações Databricks concluído! ===")

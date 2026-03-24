# =============================================================
# 02 — Transformações com Delta Lake no Databricks
# =============================================================
# Este script demonstra operações avançadas com Delta Lake
# que são específicas ou otimizadas para o ambiente Databricks:
# - MERGE (UPSERT): atualizar e inserir em uma operação
# - OPTIMIZE: compactar arquivos pequenos
# - Z-ORDER: indexação multi-dimensional para queries rápidas
# - Time Travel: consultar versões anteriores
# - Auto Loader: ingestão incremental e contínua
# =============================================================

from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, lit, sum, count, round


# ─────────────────────────────────────────────────────────────
# PARTE 1: Criar tabela Delta de vendas para os exemplos
# ─────────────────────────────────────────────────────────────

CAMINHO_VENDAS = "/FileStore/dados/vendas_transformacoes"

dados_vendas = [
    (1,  "2024-01-05", 101, 201, 2, 150.0,  300.0,  "Sudeste",      "Concluído"),
    (2,  "2024-01-07", 102, 202, 1,  89.9,   89.9,  "Sul",          "Concluído"),
    (3,  "2024-01-10", 103, 203, 5,  45.0,  225.0,  "Nordeste",     "Concluído"),
    (4,  "2024-01-12", 104, 201, 3, 150.0,  450.0,  "Norte",        "Cancelado"),
    (5,  "2024-01-15", 105, 204, 1, 299.9,  299.9,  "Centro-Oeste", "Concluído"),
    (6,  "2024-02-01", 101, 205, 2,  79.9,  159.8,  "Sudeste",      "Concluído"),
    (7,  "2024-02-05", 102, 206, 1, 499.9,  499.9,  "Sul",          "Pendente"),
    (8,  "2024-02-10", 103, 201, 4, 150.0,  600.0,  "Nordeste",     "Concluído"),
    (9,  "2024-02-15", 106, 202, 2,  89.9,  179.8,  "Sudeste",      "Concluído"),
    (10, "2024-03-01", 107, 203, 3,  45.0,  135.0,  "Norte",        "Concluído"),
]

colunas = ["id_venda", "data_venda", "id_cliente", "id_produto",
           "quantidade", "valor_unitario", "valor_total", "regiao", "status"]

df_vendas = spark.createDataFrame(dados_vendas, colunas)

# Escrever Delta particionado por região para melhor performance
(
    df_vendas
    .write
    .format("delta")
    .mode("overwrite")
    .partitionBy("regiao")    # particiona por região — bom para queries por região
    .save(CAMINHO_VENDAS)
)

# Registrar como tabela SQL
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS vendas_db
    USING DELTA
    LOCATION '{CAMINHO_VENDAS}'
""")

print(f"✅ Tabela Delta criada em {CAMINHO_VENDAS}")
spark.sql("SELECT * FROM vendas_db").show()


# ─────────────────────────────────────────────────────────────
# PARTE 2: MERGE (UPSERT) com Delta Lake
# Padrão CDC (Change Data Capture): aplicar mudanças incrementais
# ─────────────────────────────────────────────────────────────

# Dados de atualização: algumas vendas mudaram de status
# e algumas são novas (incremental)
dados_atualizados = [
    # id_venda 4 existia como 'Cancelado' — vai ser ATUALIZADO para 'Concluído'
    (4,  "2024-01-12", 104, 201, 3, 150.0,  450.0,  "Norte",        "Concluído"),
    # id_venda 7 existia como 'Pendente' — vai ser ATUALIZADO
    (7,  "2024-02-05", 102, 206, 1, 499.9,  499.9,  "Sul",          "Concluído"),
    # id_venda 11 é NOVO — vai ser INSERIDO
    (11, "2024-03-05", 108, 204, 2, 299.9,  599.8,  "Sudeste",      "Concluído"),
    # id_venda 12 é NOVO — vai ser INSERIDO
    (12, "2024-03-10", 109, 205, 1,  79.9,   79.9,  "Sul",          "Concluído"),
]

df_atualizacoes = spark.createDataFrame(dados_atualizados, colunas)

# Carregar a tabela Delta como objeto para operações avançadas
tabela_delta = DeltaTable.forPath(spark, CAMINHO_VENDAS)

# Executar o MERGE
(
    tabela_delta.alias("atual")           # tabela destino (estado atual)
    .merge(
        df_atualizacoes.alias("novos"),   # fonte de atualizações
        "atual.id_venda = novos.id_venda" # condição: mesmo id_venda
    )
    # Quando o id_venda existir em ambos: ATUALIZAR todos os campos
    .whenMatchedUpdateAll()
    # Quando o id_venda existir apenas nos novos: INSERIR
    .whenNotMatchedInsertAll()
    # Quando o id_venda existir na tabela mas NÃO nos novos: NADA (manter)
    .execute()
)

print("\n✅ MERGE concluído!")
print(f"Total de registros após merge: {spark.read.format('delta').load(CAMINHO_VENDAS).count()}")

# Verificar as mudanças
print("\n=== Registros antes Cancelados/Pendentes — agora devem estar Concluídos ===")
spark.sql("""
    SELECT id_venda, status
    FROM vendas_db
    WHERE id_venda IN (4, 7, 11, 12)
    ORDER BY id_venda
""").show()


# ─────────────────────────────────────────────────────────────
# PARTE 3: Time Travel — Auditoria e rollback
# ─────────────────────────────────────────────────────────────

# Ver histórico completo das operações na tabela
print("=== Histórico da tabela Delta ===")
spark.sql("DESCRIBE HISTORY vendas_db").select("version", "timestamp", "operation").show()

# Ler versão anterior (antes do MERGE)
print("\n=== Versão 0 (antes do MERGE) ===")
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load(CAMINHO_VENDAS)
print(f"Versão 0: {df_v0.count()} registros")
df_v0.filter(col("id_venda").isin([4, 7])).select("id_venda", "status").show()

# Ler versão atual
print("=== Versão atual (após MERGE) ===")
df_atual = spark.read.format("delta").load(CAMINHO_VENDAS)
print(f"Versão atual: {df_atual.count()} registros")
df_atual.filter(col("id_venda").isin([4, 7])).select("id_venda", "status").show()


# ─────────────────────────────────────────────────────────────
# PARTE 4: OPTIMIZE — Compactar pequenos arquivos
# No Delta Lake, muitas escritas incrementais criam arquivos pequenos
# OPTIMIZE compacta esses arquivos em arquivos maiores e mais eficientes
# ─────────────────────────────────────────────────────────────

# OPTIMIZE compacta arquivos pequenos na tabela
# Isso melhora a performance de leitura
spark.sql("OPTIMIZE vendas_db")
print("\n✅ OPTIMIZE executado — arquivos compactados!")


# ─────────────────────────────────────────────────────────────
# PARTE 5: Z-ORDER — Indexação multi-dimensional
# Z-ORDER co-localiza dados relacionados no mesmo arquivo
# Acelera queries com filtros por colunas específicas
# ─────────────────────────────────────────────────────────────

# OPTIMIZE + ZORDER: compacta E ordena por coluna
# Queries com WHERE id_cliente = X ficam muito mais rápidas
spark.sql("OPTIMIZE vendas_db ZORDER BY (id_cliente, data_venda)")
print("✅ Z-ORDER aplicado em id_cliente e data_venda!")

# Depois do Z-ORDER, esta query vai ler bem menos dados:
# spark.sql("SELECT * FROM vendas_db WHERE id_cliente = 101").show()


# ─────────────────────────────────────────────────────────────
# PARTE 6: VACUUM — Limpeza de arquivos antigos
# Time Travel mantém versões antigas — VACUUM remove versões velhas
# ─────────────────────────────────────────────────────────────

# Por padrão, o Databricks retém 30 dias de histórico
# VACUUM remove arquivos mais antigos que N horas

# ATENÇÃO: VACUUM com retentionDurationCheck=False é irreversível!
# Apenas execute em produção com cuidado e após validar o histórico necessário

# spark.sql("VACUUM vendas_db RETAIN 168 HOURS")  # manter 7 dias
print("\nVACUUM (comentado para segurança no exemplo)")
print("Execute: VACUUM nome_tabela RETAIN 168 HOURS")

print("\n=== Script de Transformações Databricks concluído! ===")

# =============================================================
# 01 — Configuração do Azure Synapse Analytics com PySpark
# =============================================================
# Este script demonstra como configurar e usar o PySpark
# em um Apache Spark Pool do Azure Synapse Analytics:
# - Acessar o Azure Data Lake Storage Gen2 (ADLS)
# - Autenticar via Managed Identity (recomendado)
# - Ler e escrever dados em diferentes formatos
# - Usar o Synapse Link e tabelas externas
#
# COMO USAR:
# 1. Abra seu Azure Synapse Workspace
# 2. Crie um notebook Python
# 3. Selecione o Apache Spark Pool
# 4. Cole e execute célula por célula
# =============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month


# ─────────────────────────────────────────────────────────────
# PARTE 1: SparkSession no Azure Synapse
# ─────────────────────────────────────────────────────────────

# No Azure Synapse, a SparkSession já existe como 'spark'
# Assim como no Databricks, você NÃO cria manualmente.

# FORA do Synapse (scripts externos com Livy ou API):
# Você precisa criar a SparkSession manualmente (veja o final do script)

# Verificar o ambiente
print(f"Spark versão: {spark.version}")

# No Synapse, você pode ver as configurações do pool
try:
    executor_memory = spark.conf.get("spark.executor.memory")
    executor_cores = spark.conf.get("spark.executor.cores")
    print(f"Executor memory: {executor_memory}")
    print(f"Executor cores: {executor_cores}")
except:
    print("Configurações do pool não acessíveis via conf")


# ─────────────────────────────────────────────────────────────
# PARTE 2: Acessar o Azure Data Lake Storage Gen2
# Existem 3 formas de autenticação:
# 1. Managed Identity (mais seguro, recomendado)
# 2. Service Principal (para pipelines externos)
# 3. Account Key (apenas para desenvolvimento, NÃO use em produção)
# ─────────────────────────────────────────────────────────────

# Configurações do seu Azure Storage (SUBSTITUA com seus valores)
STORAGE_ACCOUNT = "meuStorageAccount"    # nome do Storage Account
CONTAINER = "dados"                       # nome do container no ADLS
CAMINHO_BASE = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

# ─── OPÇÃO 1: Managed Identity (recomendado para Synapse) ───
# No Synapse, se o Managed Identity do workspace tiver acesso ao ADLS,
# NÃO precisa configurar nada — o acesso é automático!
print(f"\nCaminho base do ADLS: {CAMINHO_BASE}")

# ─── OPÇÃO 2: Service Principal ───
# Use quando precisar de controle granular de permissões
SERVICE_PRINCIPAL_ID = "seu-service-principal-id"
SERVICE_PRINCIPAL_SECRET = "seu-secret"  # use Key Vault em produção!
TENANT_ID = "seu-tenant-id"

# spark.conf.set(
#     f"fs.azure.account.auth.type.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     "OAuth"
# )
# spark.conf.set(
#     f"fs.azure.account.oauth.provider.type.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
# )
# spark.conf.set(
#     f"fs.azure.account.oauth2.client.id.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     SERVICE_PRINCIPAL_ID
# )
# spark.conf.set(
#     f"fs.azure.account.oauth2.client.secret.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     SERVICE_PRINCIPAL_SECRET
# )
# spark.conf.set(
#     f"fs.azure.account.oauth2.client.endpoint.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/token"
# )

# ─── OPÇÃO 3: Account Key (apenas desenvolvimento!) ───
# spark.conf.set(
#     f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
#     "sua-chave-de-acesso-aqui"  # NUNCA commite isso no Git!
# )


# ─────────────────────────────────────────────────────────────
# PARTE 3: Leitura e escrita no ADLS Gen2
# O protocolo abfss:// é específico do Azure Data Lake Gen2
# ─────────────────────────────────────────────────────────────

# Criar dados de exemplo para salvar no ADLS
dados_vendas = [
    (1,  "2024-01-05", 101, 201, 2, 150.0, 300.0,  "Sudeste",      "Concluído"),
    (2,  "2024-01-07", 102, 202, 1,  89.9,  89.9,  "Sul",          "Concluído"),
    (3,  "2024-01-10", 103, 203, 5,  45.0, 225.0,  "Nordeste",     "Concluído"),
    (4,  "2024-02-01", 104, 201, 3, 150.0, 450.0,  "Norte",        "Cancelado"),
    (5,  "2024-02-15", 105, 204, 1, 299.9, 299.9,  "Centro-Oeste", "Concluído"),
]

colunas = ["id_venda", "data_venda", "id_cliente", "id_produto",
           "quantidade", "valor_unitario", "valor_total", "regiao", "status"]

df_vendas = spark.createDataFrame(dados_vendas, colunas)

# Adicionar colunas de particionamento
df_para_salvar = (
    df_vendas
    .withColumn("ano", year(col("data_venda").cast("date")))
    .withColumn("mes", month(col("data_venda").cast("date")))
)

# ─── Escrita no ADLS como Parquet particionado ───
# Caminho usa abfss:// para ADLS Gen2
caminho_parquet = f"{CAMINHO_BASE}/vendas/parquet"

# Em ambiente de demonstração, simulamos o caminho
# Em produção, use o caminho real do ADLS
try:
    (
        df_para_salvar
        .write
        .mode("overwrite")
        .partitionBy("ano", "mes")       # particionar para Partition Pruning
        .parquet(caminho_parquet)
    )
    print(f"✅ Parquet escrito em: {caminho_parquet}")
except Exception as e:
    print(f"Escrita no ADLS requer configuração: {e}")
    # Para demonstração local, salvar em caminho relativo
    df_para_salvar.write.mode("overwrite").parquet("/tmp/vendas_synapse_demo")
    print("Salvo localmente para demonstração")

# ─── Leitura do ADLS ───
# try:
#     df_lido = spark.read.parquet(caminho_parquet)
#     print(f"\nLidos: {df_lido.count()} registros")
#     df_lido.show(5)
# except:
#     print("Leitura requer acesso ao ADLS configurado")


# ─────────────────────────────────────────────────────────────
# PARTE 4: Usar o Azure Key Vault para segredos
# Em produção, NUNCA coloque credenciais no código!
# ─────────────────────────────────────────────────────────────

print("""
=== Como usar o Azure Key Vault com Synapse ===

1. Crie um Key Vault no Azure Portal
2. Adicione os segredos (chaves, senhas, tokens)
3. No Synapse: Manage → Linked Services → New → Azure Key Vault
4. No código Python:

from notebookutils import mssparkutils

# Buscar segredo do Key Vault
segredo = mssparkutils.credentials.getSecretWithLS(
    linkedService="meu-key-vault",    # nome do Linked Service
    secret="nome-do-segredo"           # chave no Key Vault
)

# Usar o segredo para configurar conexão
spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    segredo
)
""")


# ─────────────────────────────────────────────────────────────
# PARTE 5: Usar tabelas do Synapse Lake Database
# ─────────────────────────────────────────────────────────────

# No Synapse, você pode criar tabelas no Lake Database
# que são acessíveis tanto pelo Spark quanto pelo Serverless SQL Pool

try:
    # Criar banco de dados no catálogo do Synapse
    spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse")

    # Registrar uma tabela Delta no Lake Database
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS lakehouse.vendas
        USING DELTA
        COMMENT 'Tabela de vendas — fonte de verdade'
        AS
        SELECT
            id_venda,
            data_venda,
            id_cliente,
            valor_total,
            regiao,
            status
        FROM vendas_temp
    """)
    print("✅ Tabela criada no Lake Database!")
except Exception as e:
    print(f"Criação de tabela: {e}")

print("\n=== Configuração Azure Synapse concluída! ===")
print("Próximo: 02_pipeline_etl_azure.py")

# =============================================================
# 01 — Configuração e Setup no Databricks
# =============================================================
# Este script demonstra como trabalhar com o ambiente Databricks:
# - Usar a SparkSession já disponível
# - Acessar o DBFS (Databricks File System)
# - Usar dbutils para operações no workspace
# - Montar um Azure Data Lake (opcional, para contas Azure)
# - Criar tabelas Delta no Hive Metastore do Databricks
#
# COMO USAR:
# 1. Crie um cluster no Databricks (Community Edition)
# 2. Crie um novo notebook Python
# 3. Cole o conteúdo deste arquivo no notebook
# 4. Execute célula por célula (Cmd + Enter)
# =============================================================


# ─────────────────────────────────────────────────────────────
# PARTE 1: SparkSession no Databricks
# ─────────────────────────────────────────────────────────────

# NO DATABRICKS: spark, sc e dbutils já estão disponíveis globalmente!
# Você NÃO precisa criar a SparkSession manualmente.
# Apenas use 'spark' diretamente.

# ERRADO (não precisa no Databricks):
# from pyspark.sql import SparkSession
# spark = SparkSession.builder.appName("...").getOrCreate()

# CERTO (use diretamente):
# spark.read.csv(...)

# Verificar a versão do Spark e as configurações do cluster
print(f"Spark versão: {spark.version}")
print(f"Runtime Databricks: {spark.conf.get('spark.databricks.clusterUsageTags.sparkVersion', 'N/A')}")


# ─────────────────────────────────────────────────────────────
# PARTE 2: DBFS — Databricks File System
# ─────────────────────────────────────────────────────────────

# O DBFS é um sistema de arquivos distribuído do Databricks.
# Por baixo, os arquivos ficam em armazenamento cloud (S3, ADLS, GCS).
# Você acessa via caminhos que começam com /dbfs/ ou dbfs:/

# Listar arquivos no FileStore (área de upload da UI)
# dbutils é um utilitário específico do Databricks
print("\n=== Conteúdo do FileStore ===")
try:
    arquivos = dbutils.fs.ls("/FileStore/")
    for arq in arquivos:
        print(f"  {arq.name} — {arq.size:,} bytes")
except Exception as e:
    print(f"FileStore vazio ou erro: {e}")

# Criar uma pasta no DBFS
dbutils.fs.mkdirs("/FileStore/dados/")
print("\nPasta /FileStore/dados/ criada!")

# ─────────────────────────────────────────────────────────────
# PARTE 3: Criar dados de exemplo e salvar no DBFS
# ─────────────────────────────────────────────────────────────

# Criar DataFrame com dados de exemplo
dados_vendas = [
    (1, "2024-01-05", 101, 201, 2, 150.0, 300.0,  "Sudeste",     "Concluído"),
    (2, "2024-01-07", 102, 202, 1, 89.9,   89.9,   "Sul",         "Concluído"),
    (3, "2024-01-10", 103, 203, 5, 45.0,  225.0,   "Nordeste",    "Concluído"),
    (4, "2024-01-12", 104, 201, 3, 150.0, 450.0,   "Norte",       "Cancelado"),
    (5, "2024-01-15", 105, 204, 1, 299.9, 299.9,   "Centro-Oeste","Concluído"),
]

colunas = ["id_venda", "data_venda", "id_cliente", "id_produto",
           "quantidade", "valor_unitario", "valor_total", "regiao", "status"]

df_vendas = spark.createDataFrame(dados_vendas, colunas)

# No Databricks, caminhos Delta ficam no DBFS
CAMINHO_DELTA = "/FileStore/dados/vendas_delta"

# Escrever como Delta no DBFS
(
    df_vendas
    .write
    .format("delta")          # formato Delta Lake (nativo no Databricks)
    .mode("overwrite")
    .save(CAMINHO_DELTA)
)

print(f"\n✅ Tabela Delta salva em: {CAMINHO_DELTA}")

# Verificar os arquivos criados
print("\n=== Arquivos na tabela Delta ===")
for arq in dbutils.fs.ls(CAMINHO_DELTA):
    print(f"  {arq.name}")


# ─────────────────────────────────────────────────────────────
# PARTE 4: Criar tabela no Hive Metastore (SQL acessível)
# ─────────────────────────────────────────────────────────────

# No Databricks, você pode registrar um caminho Delta como tabela SQL
# Isso permite usar spark.sql("SELECT * FROM vendas") de qualquer notebook

# Criar banco de dados se não existir
spark.sql("CREATE DATABASE IF NOT EXISTS meu_banco")

# Registrar a tabela no catálogo
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS meu_banco.vendas
    USING DELTA
    LOCATION '{CAMINHO_DELTA}'
""")

print("\n✅ Tabela 'meu_banco.vendas' criada no Hive Metastore!")

# Consultar via SQL
resultado = spark.sql("SELECT regiao, SUM(valor_total) as total FROM meu_banco.vendas GROUP BY regiao")
display(resultado)  # display() é exclusivo do Databricks — renderiza tabela visual


# ─────────────────────────────────────────────────────────────
# PARTE 5: Montagem de Azure Data Lake Storage (opcional)
# Necessário quando os dados estão no ADLS e não no DBFS interno
# ─────────────────────────────────────────────────────────────

# DESCOMENTE E CONFIGURE SE TIVER ACESSO AO AZURE:

# # Nome do seu storage account e container no Azure
# STORAGE_ACCOUNT = "meuStorageAccount"
# CONTAINER = "dados"
# # Chave de acesso ou SAS Token do storage
# CHAVE_ACESSO = dbutils.secrets.get(scope="azure-secrets", key="storage-key")

# # Configurar autenticação no Spark
# spark.conf.set(
#     f"fs.azure.account.key.{STORAGE_ACCOUNT}.blob.core.windows.net",
#     CHAVE_ACESSO
# )

# # Montar o container como se fosse uma pasta local
# dbutils.fs.mount(
#     source=f"wasbs://{CONTAINER}@{STORAGE_ACCOUNT}.blob.core.windows.net",
#     mount_point="/mnt/dados",          # caminho local no Databricks
#     extra_configs={
#         f"fs.azure.account.key.{STORAGE_ACCOUNT}.blob.core.windows.net": CHAVE_ACESSO
#     }
# )
# print("✅ Azure Data Lake montado em /mnt/dados")

# # Agora pode usar caminhos /mnt/ para acessar o ADLS
# df = spark.read.parquet("/mnt/dados/vendas/")


# ─────────────────────────────────────────────────────────────
# PARTE 6: Usar dbutils.secrets para gerenciar credenciais
# Nunca coloque credenciais no código! Use Secrets do Databricks.
# ─────────────────────────────────────────────────────────────

# Exemplo de como usar segredos (necessário configurar no Databricks UI):
# secret_valor = dbutils.secrets.get(scope="meu_scope", key="minha_chave")

# Para criar um scope de segredos no Databricks CLI:
# databricks secrets create-scope --scope meu_scope
# databricks secrets put --scope meu_scope --key minha_chave

print("\n=== Configuração do Databricks concluída! ===")
print("Próximo: 02_transformacoes_databricks.py")

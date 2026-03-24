# Azure Synapse Analytics — Guia de Configuração e Uso

> Como usar PySpark no Azure Synapse Analytics com Apache Spark Pools.

---

## 🚀 O que é Azure Synapse Analytics?

Azure Synapse Analytics é a plataforma de analytics da Microsoft que combina:
- **SQL Pools** (Data Warehouse com SQL)
- **Spark Pools** (processamento distribuído com PySpark)
- **Pipelines** (orquestração de dados, similar ao ADF)
- **Link com Power BI, Azure ML, ADLS Gen2**

Para projetos PySpark, usamos os **Apache Spark Pools**.

---

## 📋 Pré-requisitos Azure

1. Conta Azure ativa (tem free tier com créditos iniciais)
2. Azure Synapse Analytics Workspace criado
3. Apache Spark Pool configurado
4. Azure Data Lake Storage Gen2 (ADLS) para armazenar dados

---

## ⚙️ Criar um Apache Spark Pool

### Via Portal Azure:
1. Abra seu Synapse Workspace
2. Vá em **Manage** → **Apache Spark Pools**
3. Clique em **New**
4. Configure:
   - **Name**: sparkpool01
   - **Node size family**: Memory Optimized
   - **Node size**: Small (4 vCores, 32 GB) — para estudo
   - **Autoscale**: Habilitado (min 3, max 10 nodes)
   - **Auto-pause**: 15 minutos de inatividade
5. Clique em **Create**

---

## 🔐 Autenticação e Acesso ao ADLS

No Azure, os dados geralmente ficam no **Azure Data Lake Storage Gen2**.

### Opção 1: Linked Service (recomendada para Synapse)
```python
# No Synapse, o ADLS já fica linkado ao workspace
# Acesse via abfss (Azure Blob File System Secure)
caminho = "abfss://container@storageaccount.dfs.core.windows.net/pasta/arquivo.csv"
df = spark.read.csv(caminho, header=True)
```

### Opção 2: Service Principal (recomendada para scripts externos)
```python
# Configure as credenciais no Spark
spark.conf.set(f"fs.azure.account.auth.type.{storage}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage}.dfs.core.windows.net",
               "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
```

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_configuracao_azure_synapse.py` | Configuração do Spark Pool, acesso ao ADLS |
| `02_pipeline_etl_azure.py` | Pipeline ETL completo com Delta Lake no Azure |

---

## 💡 Diferenças do ambiente local

```python
# LOCAL: SparkSession manual com master local
spark = SparkSession.builder.master("local[*]").getOrCreate()

# AZURE SYNAPSE: SparkSession já inicializada pelo Synapse
# A variável "spark" já existe no contexto do notebook
# Acesso ao ADLS via abfss://

df = spark.read.parquet("abfss://dados@mystorage.dfs.core.windows.net/vendas/")
```

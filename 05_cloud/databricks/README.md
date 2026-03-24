# Databricks — Guia de Configuração e Uso

> Como criar seu ambiente, configurar clusters e rodar PySpark no Databricks.

---

## 🚀 O que é Databricks?

Databricks é uma plataforma unificada de dados e IA construída sobre o Apache Spark. Ela foi criada pelos mesmos fundadores do Spark e oferece:

- Clusters Spark gerenciados (sem precisar instalar nada)
- Notebooks colaborativos (similar ao Jupyter)
- Delta Lake integrado
- MLflow para experimentos de ML
- Auto Scaling (adiciona/remove máquinas automaticamente)

---

## 🆓 Databricks Community Edition

Para fins de estudo, use a **Community Edition** (gratuita):
1. Acesse: https://community.cloud.databricks.com
2. Clique em "Try Databricks"
3. Escolha "Community Edition" (não precisa de cartão de crédito)
4. Crie sua conta

**Limitações da Community Edition:**
- 1 cluster por vez
- Cluster desliga após 2h de inatividade
- 15GB de armazenamento
- Sem suporte a produção

---

## ⚙️ Criando um Cluster no Databricks

### Via Interface:
1. No menu lateral, clique em **Compute**
2. Clique em **Create cluster**
3. Configure:
   - **Cluster name**: meu-cluster-pyspark
   - **Databricks Runtime**: 14.x (inclui Spark 3.5, Python 3.10)
   - **Single node** (para estudo)
4. Clique em **Create cluster**

### Via API (automatizado):
```python
# Veja o arquivo 01_configuracao_databricks.py
```

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_configuracao_databricks.py` | SparkSession, DBFS, montagem de storage |
| `02_transformacoes_databricks.py` | Transformações com Delta Lake no Databricks |
| `03_otimizacao_databricks.py` | Z-Ordering, OPTIMIZE, Photon Engine |

---

## 💡 Diferenças do ambiente local

```python
# LOCAL: você cria a SparkSession manualmente
spark = SparkSession.builder.appName("app").master("local[*]").getOrCreate()

# DATABRICKS: a SparkSession já existe!
# spark, sc, dbutils estão disponíveis automaticamente
# Basta usar spark diretamente

df = spark.read.csv("/FileStore/dados/vendas.csv")
```

---

## 📁 DBFS — Databricks File System

O DBFS é o sistema de arquivos do Databricks. Para fazer upload de arquivos:

1. No menu lateral: **Data** → **Add data** → **Upload file**
2. Seus arquivos ficam em `/FileStore/`

```python
# Listar arquivos no DBFS
display(dbutils.fs.ls("/FileStore/"))

# Caminho para ler arquivos
df = spark.read.csv("/FileStore/tables/vendas.csv", header=True)
```

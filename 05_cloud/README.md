# 05 — PySpark na Cloud

> Leve seus jobs Spark para ambientes gerenciados na nuvem: Databricks e Azure Synapse.

---

## 📌 O que você vai aprender

- Diferenças entre rodar Spark localmente e na cloud
- Como usar o Databricks (plataforma Spark gerenciada)
- Como usar o Azure Synapse Analytics com PySpark
- Boas práticas de cloud: segredos, montagem de storage, Delta Lake

---

## ☁️ Por que usar Spark na Cloud?

```
LOCAL                          CLOUD
─────────────────────────────────────────────────────
Limitado à RAM/CPU local       Escala horizontalmente
Dados em disco local           Dados no storage (ADLS, S3)
Sem tolerância a falhas        Executores são recriados
Difícil colaborar              Notebooks compartilhados
Jobs manuais                   Orquestração automática
```

---

## 🔀 Plataformas Cobertas

### Databricks
- Plataforma criada pelos fundadores do Apache Spark
- Interface de notebooks colaborativa
- Clusters gerenciados com Auto Scaling
- Delta Lake nativo e otimizado
- Free tier: Databricks Community Edition

### Azure Synapse Analytics
- Plataforma da Microsoft integrada ao ecossistema Azure
- Suporte nativo a PySpark (Apache Spark Pools)
- Integração com Azure Data Lake Storage (ADLS)
- Conectado ao Power BI, Azure ML, Azure Data Factory

---

## 📂 Estrutura desta seção

```
05_cloud/
├── README.md                          ← Este arquivo
├── databricks/
│   ├── README.md                      ← Guia completo do Databricks
│   ├── 01_configuracao_databricks.py  ← Setup de cluster e SparkSession
│   ├── 02_transformacoes_databricks.py ← Transformações com Delta Lake
│   └── 03_otimizacao_databricks.py    ← Otimizações específicas do Databricks
└── azure/
    ├── README.md                      ← Guia completo do Azure Synapse
    ├── 01_configuracao_azure_synapse.py ← Configuração do Synapse Spark Pool
    └── 02_pipeline_etl_azure.py       ← Pipeline ETL completo no Azure
```

---

## 🔗 Próxima seção

➡️ [06 — Casos de Uso Práticos](../06_casos_uso/README.md)

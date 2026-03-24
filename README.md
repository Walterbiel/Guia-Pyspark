# 🔥 Guia Completo de PySpark — Local e Cloud

> Repositório didático e completo para aprender Apache Spark com Python (PySpark), do ambiente local até ambientes cloud como **Databricks** e **Azure Synapse Analytics**.

---

## 📌 Sumário

- [Visão Geral](#visão-geral)
- [Objetivo](#objetivo)
- [Arquitetura do Projeto](#arquitetura-do-projeto)
- [Estrutura de Pastas](#estrutura-de-pastas)
- [Tecnologias Utilizadas](#tecnologias-utilizadas)
- [Pré-requisitos](#pré-requisitos)
- [Como Instalar](#como-instalar)
- [Como Executar](#como-executar)
- [Módulos do Guia](#módulos-do-guia)
- [Progressão de Aprendizado](#progressão-de-aprendizado)
- [Boas Práticas Aplicadas](#boas-práticas-aplicadas)
- [Possíveis Melhorias](#possíveis-melhorias)
- [Autor](#autor)

---

## 🧭 Visão Geral

Apache Spark é um dos frameworks mais usados para processamento de grandes volumes de dados no mundo. Com PySpark, você usa a interface Python para escrever jobs Spark de forma simples e poderosa.

Este repositório cobre tudo que você precisa saber para trabalhar com PySpark:
- Como configurar o ambiente (local e cloud)
- Como ler e escrever dados em diferentes formatos
- Como transformar dados com as principais operações
- Como otimizar jobs para performance
- Como aplicar tudo isso em pipelines ETL reais

---

## 🎯 Objetivo

Fornecer um guia prático, didático e progressivo para:
- Quem está começando com PySpark e precisa entender os conceitos fundamentais
- Quem já sabe o básico e quer aprofundar em transformações e otimizações
- Quem precisa entender as diferenças entre ambiente local e cloud
- Engenheiros de Dados, Analistas e Cientistas de Dados que trabalham com Big Data

---

## 🏗️ Arquitetura do Projeto

```
Dados Brutos (CSV, JSON, Parquet)
         │
         ▼
┌────────────────────┐
│   SparkSession     │  ← Ponto de entrada do Spark
└────────┬───────────┘
         │
         ▼
┌────────────────────┐
│    Leitura         │  ← Carrega dados para DataFrames
└────────┬───────────┘
         │
         ▼
┌────────────────────┐
│  Transformações    │  ← Select, Filter, Join, GroupBy, Window, UDF
└────────┬───────────┘
         │
         ▼
┌────────────────────┐
│   Otimização       │  ← Partition, Cache, Broadcast, Explain
└────────┬───────────┘
         │
         ▼
┌────────────────────┐
│    Escrita         │  ← Salva resultados (Parquet, Delta, CSV)
└────────────────────┘
```

---

## 📁 Estrutura de Pastas

```
12 - PySpark/
│
├── README.md                        ← Este arquivo (visão geral do projeto)
├── requirements.txt                 ← Dependências Python
├── .gitignore                       ← Arquivos ignorados pelo Git
│
├── 01_ambiente_local/               ← Configuração e primeiro contato local
│   ├── README.md
│   ├── 01_instalacao_configuracao.ipynb
│   └── 02_primeiro_spark_session.ipynb
│
├── 02_leitura_escrita/              ← Como ler e escrever dados
│   ├── README.md
│   ├── 01_leitura_escrita_csv.ipynb
│   ├── 02_leitura_escrita_json.ipynb
│   ├── 03_leitura_escrita_parquet.ipynb
│   ├── 04_leitura_escrita_delta.ipynb
│   └── dados/
│       ├── vendas.csv
│       ├── clientes.json
│       └── produtos.csv
│
├── 03_transformacoes/               ← Principais transformações no Spark
│   ├── README.md
│   ├── 01_select_filter.ipynb
│   ├── 02_groupby_agregacoes.ipynb
│   ├── 03_joins.ipynb
│   ├── 04_window_functions.ipynb
│   └── 05_udfs.ipynb
│
├── 04_otimizacao/                   ← Técnicas de performance e otimização
│   ├── README.md
│   ├── 01_particionamento.ipynb
│   ├── 02_caching.ipynb
│   ├── 03_broadcast_join.ipynb
│   └── 04_explain_plan.ipynb
│
├── 05_cloud/                        ← Uso do PySpark em ambientes cloud
│   ├── README.md
│   ├── databricks/
│   │   ├── README.md
│   │   ├── 01_configuracao_databricks.py
│   │   ├── 02_transformacoes_databricks.py
│   │   └── 03_otimizacao_databricks.py
│   └── azure/
│       ├── README.md
│       ├── 01_configuracao_azure_synapse.py
│       └── 02_pipeline_etl_azure.py
│
└── 06_casos_uso/                    ← Casos práticos reais
    ├── README.md
    ├── 01_pipeline_etl.ipynb
    └── 02_analise_dados.ipynb
```

---

## 🛠️ Tecnologias Utilizadas

| Tecnologia | Versão | Papel no Projeto |
|---|---|---|
| Python | 3.9+ | Linguagem principal |
| PySpark | 3.5+ | Framework de processamento distribuído |
| Apache Spark | 3.5+ | Engine de processamento (backend) |
| Java (JDK) | 11 | Requisito do Apache Spark |
| Jupyter Notebook | - | Interface interativa para exemplos locais |
| Delta Lake | 3.x | Formato de tabela transacional |
| Pandas | 2.x | Comparações e conversões |
| Databricks | - | Plataforma cloud para Spark |
| Azure Synapse | - | Plataforma cloud da Microsoft |

---

## 📋 Pré-requisitos

### Ambiente Local
- Python 3.9 ou superior instalado
- Java JDK 11 instalado e configurado no PATH
- pip ou conda para gerenciamento de pacotes
- Jupyter Notebook ou VS Code com extensão Jupyter

### Ambiente Cloud
- Conta no Databricks (Community Edition é gratuita)
- Conta na Azure com acesso ao Azure Synapse Analytics

---

## 📦 Como Instalar

### 1. Clone o repositório
```bash
git clone https://github.com/Walterbiel/pyspark-guia-completo.git
cd "12 - PySpark"
```

### 2. Crie um ambiente virtual
```bash
# Usando venv
python -m venv .venv

# Ativar no Windows
.venv\Scripts\activate

# Ativar no Mac/Linux
source .venv/bin/activate
```

### 3. Instale as dependências
```bash
pip install -r requirements.txt
```

### 4. Verifique o Java
```bash
java -version
# Deve mostrar: openjdk version "11.x.x" ou similar
```

### 5. Teste a instalação do PySpark
```bash
python -c "import pyspark; print(pyspark.__version__)"
```

---

## ▶️ Como Executar

### Jupyter Notebook (Local)
```bash
jupyter notebook
```
Abra qualquer arquivo `.ipynb` nas pastas numeradas.

### Scripts Python (Cloud)
Os scripts `.py` nas pastas `05_cloud/` são feitos para rodar diretamente no Databricks ou Azure Synapse. Veja os READMEs específicos de cada plataforma.

---

## 📚 Módulos do Guia

### [01 - Ambiente Local](./01_ambiente_local/README.md)
Como instalar e configurar o PySpark na sua máquina. Criação da primeira SparkSession.

### [02 - Leitura e Escrita](./02_leitura_escrita/README.md)
Como carregar e salvar dados nos formatos mais usados: CSV, JSON, Parquet e Delta Lake.

### [03 - Transformações](./03_transformacoes/README.md)
As operações mais importantes do PySpark: select, filter, groupBy, join, window functions e UDFs.

### [04 - Otimização](./04_otimizacao/README.md)
Técnicas para deixar seus jobs mais rápidos: particionamento, caching, broadcast join e explain plan.

### [05 - Cloud](./05_cloud/README.md)
Como usar o PySpark no Databricks e no Azure Synapse Analytics.

### [06 - Casos de Uso](./06_casos_uso/README.md)
Exemplos práticos e completos: pipeline ETL e análise de dados.

---

## 📈 Progressão de Aprendizado

```
🟢 INICIANTE
  └── 01_ambiente_local → Configure tudo e rode seu primeiro Spark
  └── 02_leitura_escrita → Aprenda a carregar e salvar dados

🟡 INTERMEDIÁRIO
  └── 03_transformacoes → Domine as transformações essenciais
  └── 04_otimizacao → Entenda performance e boas práticas

🔴 AVANÇADO
  └── 05_cloud → Leve seus jobs para a nuvem
  └── 06_casos_uso → Construa pipelines reais de ponta a ponta
```

---

## ✅ Boas Práticas Aplicadas

- **Nomenclatura clara**: pastas e arquivos numerados em ordem de aprendizado
- **Progressão lógica**: do simples para o complexo
- **Código comentado**: cada linha importante tem explicação
- **Dados reais simulados**: CSV e JSON com dados fictícios brasileiros
- **Separação por ambiente**: local e cloud em pastas distintas
- **READMEs específicos**: cada módulo tem sua própria documentação

---

## 🚀 Possíveis Melhorias

- [ ] Adicionar módulo de Spark Streaming
- [ ] Adicionar exemplos com Kafka como fonte de dados
- [ ] Criar exemplos com MLlib (Machine Learning no Spark)
- [ ] Adicionar testes automatizados com pytest + pyspark
- [ ] Criar exemplos com AWS EMR (Amazon)
- [ ] Adicionar exemplos de integração com bancos de dados (JDBC)
- [ ] Criar dashboard de monitoramento de jobs Spark

---

## 👤 Autor

**Walter Gonzaga**

| Canal | Link |
|-------|------|
| YouTube | [@gonzagadosdados](https://www.youtube.com/@gonzagadosdados) |
| Instagram | [@walter.codadados](https://www.instagram.com/walter.codadados) |
| LinkedIn | [walter-gonzaga](https://www.linkedin.com/in/walter-gonzaga) |
| GitHub | [Walterbiel](https://github.com/Walterbiel) |

---

> ⭐ Se este repositório te ajudou, deixe uma estrela! Isso ajuda outros a encontrarem o conteúdo.

# 01 — Configuração do Ambiente Local

> Configure o PySpark na sua máquina e rode seu primeiro job Spark em minutos.

---

## 📌 O que você vai aprender

- Por que o Spark precisa do Java
- Como instalar o PySpark localmente
- O que é uma SparkSession e por que ela é o ponto de entrada
- Como criar seu primeiro DataFrame
- Como validar que tudo está funcionando

---

## 🧩 Conceitos Fundamentais

### O que é Apache Spark?

Apache Spark é um framework de computação distribuída criado para processar grandes volumes de dados em paralelo. Ele divide os dados em partes (partições) e as processa em vários núcleos ou máquinas ao mesmo tempo.

```
Cluster Spark
├── Driver (coordenador — onde seu código roda)
└── Executors (trabalhadores — onde os dados são processados)
    ├── Executor 1
    ├── Executor 2
    └── Executor N
```

Localmente, o Spark roda em modo "single node": seu computador é ao mesmo tempo o Driver e o único Executor.

### O que é PySpark?

PySpark é a API Python do Apache Spark. Em vez de escrever código em Scala (linguagem nativa do Spark), você escreve em Python e o PySpark traduz suas operações para o motor do Spark.

### O que é SparkSession?

`SparkSession` é o ponto de entrada para qualquer aplicação Spark. Ela:
- Conecta seu código ao motor do Spark
- Gerencia configurações do cluster
- Fornece acesso a DataFrames, SQL e Streaming

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_instalacao_configuracao.ipynb` | Como instalar Java, PySpark e verificar o ambiente |
| `02_primeiro_spark_session.ipynb` | Como criar SparkSession, DataFrames básicos e ações |

---

## ⚙️ Pré-requisitos

### 1. Java JDK 11

O Spark é escrito em Scala/Java, então precisa da JVM para rodar.

**Windows:**
```
https://adoptium.net/temurin/releases/?version=11
```
Baixe o instalador `.msi` e execute.

**Linux/Mac (com Homebrew):**
```bash
brew install openjdk@11
```

**Verificar instalação:**
```bash
java -version
# Deve exibir: openjdk version "11.x.x"
```

**Configurar variável de ambiente (Windows):**
```
JAVA_HOME = C:\Program Files\Eclipse Adoptium\jdk-11.x.x-hotspot
```

### 2. Python 3.9+

```bash
python --version
# Deve exibir: Python 3.9.x ou superior
```

### 3. PySpark

```bash
pip install pyspark==3.5.1
```

---

## ▶️ Como executar os notebooks

```bash
# Na raiz do projeto
jupyter notebook

# Depois navegue até: 01_ambiente_local/
# Abra o notebook desejado
```

---

## ✅ Verificação rápida

Se o código abaixo rodar sem erros, seu ambiente está configurado:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TesteLocal") \
    .master("local[*]") \
    .getOrCreate()

print(f"Spark versão: {spark.version}")

# Criar DataFrame simples
dados = [("Alice", 30), ("Bob", 25), ("Carlos", 35)]
df = spark.createDataFrame(dados, ["nome", "idade"])
df.show()

# Encerrar sessão
spark.stop()
```

Resultado esperado:
```
Spark versão: 3.5.x
+------+-----+
|  nome|idade|
+------+-----+
| Alice|   30|
|   Bob|   25|
|Carlos|   35|
+------+-----+
```

---

## 🔗 Próxima seção

➡️ [02 — Leitura e Escrita de Dados](../02_leitura_escrita/README.md)

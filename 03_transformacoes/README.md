# 03 — Transformações

> Domine as operações mais importantes do PySpark para manipular e transformar dados.

---

## 📌 O que você vai aprender

- Selecionar e renomear colunas com `select`
- Filtrar linhas com `filter` e `where`
- Agrupar e agregar dados com `groupBy`
- Combinar DataFrames com `join`
- Calcular métricas com Window Functions (sem groupBy)
- Criar funções personalizadas com UDFs

---

## 🧩 Tipos de Operações no Spark

### Transformações x Ações

```
TRANSFORMAÇÕES (lazy — não executam imediatamente):
  select(), filter(), groupBy(), join(), withColumn()...
  → Spark apenas monta o plano de execução (DAG)

AÇÕES (eager — disparam a execução):
  show(), count(), collect(), write()...
  → Spark executa TUDO que foi planejado
```

Isso é chamado de **Lazy Evaluation** — uma das grandes vantagens do Spark, pois ele otimiza o plano antes de executar.

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_select_filter.ipynb` | Selecionar colunas, criar novas, filtrar com condições |
| `02_groupby_agregacoes.ipynb` | Agrupar dados, sum, avg, count, pivot |
| `03_joins.ipynb` | Inner, Left, Right, Full join, anti join |
| `04_window_functions.ipynb` | Row Number, Rank, Lag, Lead, Running Total |
| `05_udfs.ipynb` | Criar funções customizadas em Python para o Spark |

---

## 🗺️ Mapa de Transformações

```
DataFrame original
│
├── select()         → Escolher/renomear colunas
├── filter()         → Filtrar linhas por condição
├── withColumn()     → Criar ou modificar coluna
├── groupBy()        → Agrupar + agregar
│   └── agg()
├── join()           → Combinar com outro DataFrame
├── window()         → Calcular sobre janelas de linhas
└── udf()            → Aplicar função Python personalizada
```

---

## 🔗 Próxima seção

➡️ [04 — Otimização](../04_otimizacao/README.md)

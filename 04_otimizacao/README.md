# 04 — Otimização de Performance

> Aprenda a identificar gargalos e aplicar técnicas para deixar seus jobs Spark mais rápidos.

---

## 📌 O que você vai aprender

- Como o particionamento afeta a performance
- Quando e como usar `cache()` e `persist()`
- Por que `broadcast join` é muito mais rápido para tabelas pequenas
- Como ler e interpretar o Explain Plan do Spark

---

## 🧩 Por que otimizar?

Em ambiente local com dados pequenos, qualquer código parece rápido. Mas com milhões de linhas em produção, decisões erradas podem fazer um job demorar horas em vez de minutos.

### Os 3 grandes vilões de performance:

```
1. SHUFFLE (embaralhamento de dados)
   → Quando o Spark precisa mover dados entre executores
   → Causado por: join, groupBy, orderBy
   → Solução: reduzir shuffles, usar broadcast, particionar melhor

2. PARTIÇÕES MAL CONFIGURADAS
   → Poucas partições = executores ociosos
   → Muitas partições = overhead de coordenação
   → Regra geral: 128MB a 256MB por partição

3. RECOMPUTAÇÃO
   → Se você usa o mesmo DataFrame várias vezes sem cache
   → O Spark recalcula tudo do zero cada vez
   → Solução: cache() ou persist()
```

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_particionamento.ipynb` | repartition, coalesce, partitionBy na escrita |
| `02_caching.ipynb` | cache(), persist(), unpersist() e quando usar |
| `03_broadcast_join.ipynb` | broadcast() e quando ele evita shuffle |
| `04_explain_plan.ipynb` | Como ler explain(), Logical vs Physical Plan |

---

## 🔗 Próxima seção

➡️ [05 — Cloud (Databricks e Azure)](../05_cloud/README.md)

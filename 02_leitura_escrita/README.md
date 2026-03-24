# 02 — Leitura e Escrita de Dados

> Aprenda a carregar e salvar dados nos formatos mais usados em projetos de dados reais.

---

## 📌 O que você vai aprender

- Como ler e escrever CSV com controle de schema
- Como trabalhar com JSON aninhado
- Por que Parquet é o formato preferido em Big Data
- O que é Delta Lake e como ele resolve problemas do Parquet

---

## 🧩 Conceitos: Formatos de Dados

| Formato | Tipo | Vantagens | Desvantagens |
|---------|------|-----------|--------------|
| **CSV** | Texto | Simples, universal | Sem schema, lento em escala |
| **JSON** | Texto | Flexível, suporta aninhamento | Pesado, sem schema |
| **Parquet** | Binário colunar | Rápido, comprimido, tem schema | Não editável manualmente |
| **Delta Lake** | Binário colunar + log | ACID, versionamento, schema evolution | Requer Delta Engine |

### Por que colunar é mais rápido?

```
CSV (orientado por linha):
linha1: id=1, nome=Ana, valor=100
linha2: id=2, nome=Bob, valor=200
→ Para somar "valor", precisa ler TUDO

Parquet (orientado por coluna):
coluna id:    [1, 2, 3...]
coluna nome:  [Ana, Bob, Carlos...]
coluna valor: [100, 200, 300...]
→ Para somar "valor", lê SOMENTE a coluna valor
```

---

## 📂 Arquivos desta seção

| Arquivo | O que ensina |
|---------|-------------|
| `01_leitura_escrita_csv.ipynb` | Ler CSV com/sem schema, opções, escrever particionado |
| `02_leitura_escrita_json.ipynb` | Ler JSON simples e aninhado, explode |
| `03_leitura_escrita_parquet.ipynb` | Ler/escrever Parquet, compressão, schema |
| `04_leitura_escrita_delta.ipynb` | Delta Lake: ACID, upsert, time travel |

## 📊 Dados de exemplo

```
dados/
├── vendas.csv    → 30 registros de vendas com região, status e valores
├── clientes.json → 24 clientes com informações de segmento e localização
└── produtos.csv  → 10 produtos com categoria e preço
```

---

## 🔗 Próxima seção

➡️ [03 — Transformações](../03_transformacoes/README.md)

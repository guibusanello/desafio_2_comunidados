# Desafio 2 — Pipeline + Data Warehouse (Modelagem Dimensional)

> Projeto de dados completo para uma empresa fictícia de e-commerce de eletrônicos,
> cobrindo ingestão, qualidade de dados, transformação e modelagem dimensional
> no Databricks com Delta Lake.

---

## Índice

1. [Contexto](#1-contexto)
2. [Arquitetura](#2-arquitetura)
3. [Estrutura do Projeto](#3-estrutura-do-projeto)
4. [Fontes de Dados](#4-fontes-de-dados)
5. [Qualidade dos Dados](#5-qualidade-dos-dados)
6. [Camada RAW](#6-camada-raw)
7. [Camada STAGING](#7-camada-staging)
8. [Camada DW — Modelo Dimensional](#8-camada-dw--modelo-dimensional)
9. [Métricas de Negócio](#9-métricas-de-negócio)
10. [Como Reproduzir](#10-como-reproduzir)

---

## 1. Contexto

Empresa de e-commerce de eletrônicos com operações em 10 cidades brasileiras.
O objetivo é construir um pipeline de dados completo — da ingestão dos arquivos CSV
até um Data Warehouse dimensional — capaz de responder perguntas de negócio sobre
faturamento, devoluções e posição de estoque.

---

## 2. Arquitetura

```
Arquivos CSV (vendas, estoque, devoluções)
            ↓
       Camada RAW
  (dados brutos em Delta)
            ↓
     Camada STAGING
  (dados tratados e enriquecidos)
            ↓
       Camada DW
  (modelo dimensional Star Schema)
            ↓
   Métricas de Negócio (SQL)
```

**Tecnologias utilizadas:**
- Databricks (Community Edition)
- Delta Lake
- PySpark + Spark SQL
- Unity Catalog (Hive Metastore no Community Edition)

---

## 3. Estrutura do Projeto

```
desafio_2_comunidados/
├── raw/
│   ├── arquivos/               ← Volume com os CSVs originais
│   ├── vendas                  ← Tabela Delta
│   ├── estoque                 ← Tabela Delta
│   └── devolucoes              ← Tabela Delta
├── staging/
│   ├── vendas                  ← Dados tratados + enriquecidos
│   ├── estoque                 ← Dados tratados
│   └── devolucoes              ← Dados tratados
└── dw/
    ├── dim_produto
    ├── dim_cliente
    ├── dim_tempo
    ├── dim_localidade
    ├── dim_canal_venda
    ├── dim_pagamento
    ├── fato_vendas
    ├── fato_devolucoes
    └── fato_estoque
```

**Notebooks:**
- `desafio_2_comunidados_staging_dw` — ingestão, qualidade de dados, STAGING e DW
- `desafio_2_comunidados_metricas` — métricas de negócio

---

## 4. Fontes de Dados

| Arquivo | Registros | Descrição |
|---|---|---|
| `desafio2_vendas.csv` | ~3.000 | Pedidos de venda com dados de produto, cliente, localidade, canal e pagamento |
| `desafio2_estoque.csv` | 15 | Posição de estoque por produto com custos e centro de distribuição |
| `desafio2_devolucoes.csv` | ~210 | Devoluções com motivo e status |

**Período dos dados:** fevereiro a dezembro de 2025.

**Dicionário de dados:**

*vendas:* `pedido_id`, `data_pedido`, `cliente_id`, `produto_id`, `produto`, `categoria`, `marca`, `quantidade`, `preco_unitario`, `desconto`, `frete`, `valor_total`, `canal_venda`, `forma_pagamento`, `cidade`, `estado`, `status_pedido`

*estoque:* `produto_id`, `produto`, `categoria`, `marca`, `fornecedor`, `estoque_inicial`, `entradas_periodo`, `estoque_atual`, `estoque_minimo`, `custo_unitario`, `centro_distribuicao`

*devolucoes:* `devolucao_id`, `pedido_id`, `data_devolucao`, `cliente_id`, `produto_id`, `quantidade_devolvida`, `valor_devolvido`, `motivo_devolucao`, `status_devolucao`

---

## 5. Qualidade dos Dados

Antes de construir as camadas de transformação, foi realizada uma investigação
de qualidade coluna por coluna nas três tabelas.

**Resultados:**

| Verificação | Resultado |
|---|---|
| Valores nulos (vendas) | Nenhum |
| Pedidos com ID duplicado | Nenhum |
| Intervalo de datas válido | 2025-01-01 a 2025-12-31 |
| Consistência do valor_total | Sem inconsistências |
| Variações de escrita em cidade/estado | Nenhuma |
| Nulos em estoque | Nenhum |
| Estoque atual > inicial + entradas | Nenhum produto |
| Produtos abaixo do estoque mínimo | Nenhum |
| Nulos em devoluções | Nenhum |
| cliente_id em devoluções sem match em vendas | Nenhum |
| pedido_id em devoluções sem match em vendas | Nenhum |

**Conclusão:** os dados vieram consistentes e sem problemas críticos de qualidade.
O foco da camada STAGING foi em enriquecimento e derivação de variáveis,
não em limpeza.

---

## 6. Camada RAW

Dados brutos carregados dos CSVs sem nenhuma transformação.

```python
# Exemplo de ingestão
df_vendas = spark.read \
  .option("header", "true") \
  .option("inferSchema", "true") \
  .csv("/Volumes/desafio_2_comunidados/raw/arquivos/desafio2_vendas.csv")

df_vendas.write \
  .format("delta") \
  .mode("overwrite") \
  .saveAsTable("desafio_2_comunidados.raw.vendas")
```

**Tabelas criadas:** `raw.vendas`, `raw.estoque`, `raw.devolucoes`

---

## 7. Camada STAGING

Dados tratados e enriquecidos para alimentar o modelo dimensional.

### Transformações aplicadas

**staging.vendas:**
- Join com `raw.estoque` para trazer `fornecedor` e `centro_distribuicao`
- Derivação de atributos de data: `dia`, `mes`, `ano`, `trimestre`, `dia_semana`
- Geração de chaves surrogate com `DENSE_RANK()`: `canal_venda_id`, `pagamento_id`

```sql
CREATE OR REPLACE TABLE staging.vendas AS
SELECT
  v.pedido_id,
  v.data_pedido,
  EXTRACT(YEAR FROM v.data_pedido)    AS ano,
  EXTRACT(MONTH FROM v.data_pedido)   AS mes,
  EXTRACT(DAY FROM v.data_pedido)     AS dia,
  EXTRACT(QUARTER FROM v.data_pedido) AS trimestre,
  DAYOFWEEK(v.data_pedido)            AS dia_semana,
  v.cliente_id,
  v.produto_id,
  v.produto,
  v.categoria,
  v.marca,
  v.quantidade,
  v.preco_unitario,
  v.desconto,
  v.frete,
  v.valor_total,
  v.canal_venda,
  DENSE_RANK() OVER(ORDER BY v.canal_venda)     AS canal_venda_id,
  v.forma_pagamento,
  DENSE_RANK() OVER(ORDER BY v.forma_pagamento) AS pagamento_id,
  v.cidade,
  v.estado,
  v.status_pedido,
  e.fornecedor,
  e.centro_distribuicao
FROM desafio_2_comunidados.raw.vendas v
LEFT JOIN desafio_2_comunidados.raw.estoque e
  ON v.produto_id = e.produto_id;
```

**staging.estoque:** seleção das colunas necessárias para `dim_produto` e `fato_estoque`.

**staging.devolucoes:** cópia direta — dados já consistentes na RAW.

---

## 8. Camada DW — Modelo Dimensional

Arquitetura Star Schema com 6 dimensões e 3 tabelas fato.

### Diagrama do modelo

![Modelo Dimensional](docs/diagrama_modelo_dimensional.png)

> Diagrama gerado com [dbdiagram.io](https://dbdiagram.io).
> Para visualizar o modelo interativo, importe o DBML disponível na pasta `docs/`.

### Dimensões

**dim_produto**
```sql
CREATE OR REPLACE TABLE dw.dim_produto AS
SELECT produto_id, produto, categoria, marca,
       fornecedor, estoque_atual, estoque_minimo, centro_distribuicao
FROM desafio_2_comunidados.staging.estoque;
```

| Coluna | Tipo | Descrição |
|---|---|---|
| produto_id | INT | Chave primária |
| produto | STRING | Nome do produto |
| categoria | STRING | Categoria do produto |
| marca | STRING | Marca |
| fornecedor | STRING | Fornecedor |
| estoque_atual | INT | Quantidade em estoque |
| estoque_minimo | INT | Estoque mínimo aceitável |
| centro_distribuicao | STRING | CD responsável |

---

**dim_cliente**
```sql
CREATE OR REPLACE TABLE dw.dim_cliente AS
SELECT DISTINCT cliente_id
FROM desafio_2_comunidados.staging.vendas;
```

---

**dim_tempo**
```sql
CREATE OR REPLACE TABLE dw.dim_tempo AS
SELECT DISTINCT
  data_pedido AS data,
  dia, mes, ano, trimestre, dia_semana,
  dia_semana IN (1,7) AS fim_de_semana
FROM desafio_2_comunidados.staging.vendas;
```

| Coluna | Tipo | Descrição |
|---|---|---|
| data | DATE | Chave primária |
| dia | INT | Dia do mês |
| mes | INT | Mês |
| ano | INT | Ano |
| trimestre | INT | Trimestre (1–4) |
| dia_semana | INT | 1=domingo, 7=sábado |
| fim_de_semana | BOOLEAN | True se sábado ou domingo |

---

**dim_localidade**
```sql
CREATE OR REPLACE TABLE dw.dim_localidade AS
SELECT DISTINCT
  DENSE_RANK() OVER (ORDER BY estado, cidade) AS localidade_id,
  cidade, estado
FROM desafio_2_comunidados.staging.vendas;
```

---

**dim_canal_venda**
```sql
CREATE OR REPLACE TABLE dw.dim_canal_venda AS
SELECT DISTINCT
  DENSE_RANK() OVER(ORDER BY canal_venda) AS canal_venda_id,
  canal_venda
FROM desafio_2_comunidados.staging.vendas;
```

---

**dim_pagamento**
```sql
CREATE OR REPLACE TABLE dw.dim_pagamento AS
SELECT DISTINCT
  DENSE_RANK() OVER(ORDER BY forma_pagamento) AS forma_pagamento_id,
  forma_pagamento
FROM desafio_2_comunidados.staging.vendas;
```

---

### Tabelas Fato

**fato_vendas**
```sql
CREATE OR REPLACE TABLE dw.fato_vendas AS
SELECT
  v.pedido_id, v.data_pedido, v.cliente_id, v.produto_id,
  v.canal_venda_id, v.pagamento_id, l.localidade_id,
  v.quantidade, v.preco_unitario, v.desconto,
  v.frete, v.valor_total, v.status_pedido
FROM staging.vendas v
JOIN dim_localidade l ON v.cidade = l.cidade AND v.estado = l.estado;
```

| Coluna | Tipo | Descrição |
|---|---|---|
| pedido_id | INT | Chave primária |
| data_pedido | DATE | FK → dim_tempo |
| cliente_id | INT | FK → dim_cliente |
| produto_id | INT | FK → dim_produto |
| canal_venda_id | INT | FK → dim_canal_venda |
| pagamento_id | INT | FK → dim_pagamento |
| localidade_id | INT | FK → dim_localidade |
| quantidade | INT | Quantidade vendida |
| preco_unitario | DOUBLE | Preço unitário |
| desconto | DOUBLE | Desconto aplicado |
| frete | DOUBLE | Valor do frete |
| valor_total | DOUBLE | Valor total do pedido |
| status_pedido | STRING | Status do pedido |

---

**fato_devolucoes**

| Coluna | Tipo | Descrição |
|---|---|---|
| devolucao_id | INT | Chave primária |
| pedido_id | INT | FK → fato_vendas |
| cliente_id | INT | FK → dim_cliente |
| produto_id | INT | FK → dim_produto |
| data_devolucao | DATE | FK → dim_tempo |
| quantidade_devolvida | INT | Quantidade devolvida |
| valor_devolvido | DOUBLE | Valor devolvido |
| motivo_devolucao | STRING | Motivo da devolução |
| status_devolucao | STRING | Status da devolução |

---

**fato_estoque**

| Coluna | Tipo | Descrição |
|---|---|---|
| produto_id | INT | FK → dim_produto |
| estoque_inicial | INT | Estoque no início do período |
| entradas_periodo | INT | Entradas no período |
| estoque_atual | INT | Posição atual |
| estoque_minimo | INT | Mínimo aceitável |
| custo_unitario | DOUBLE | Custo por unidade |

---

## 9. Métricas de Negócio

Todas as queries rodam sobre o schema `desafio_2_comunidados.dw`.

### Faturamento por mês
```sql
SELECT t.mes, t.ano,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_tempo t
JOIN fato_vendas v ON t.data = v.data_pedido
GROUP BY mes, ano
ORDER BY ano, mes;
```

### Faturamento por produto
```sql
SELECT p.produto_id, p.produto,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_produto p
JOIN fato_vendas v ON p.produto_id = v.produto_id
GROUP BY p.produto_id, p.produto
ORDER BY faturamento DESC;
```

### Faturamento por categoria
```sql
SELECT p.categoria,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_produto p
JOIN fato_vendas v ON p.produto_id = v.produto_id
GROUP BY p.categoria
ORDER BY faturamento DESC;
```

### Faturamento por estado
```sql
SELECT l.estado,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_localidade l
JOIN fato_vendas v ON l.localidade_id = v.localidade_id
GROUP BY l.estado
ORDER BY faturamento DESC;
```

### Vendas por canal
```sql
SELECT c.canal_venda,
  COUNT(v.pedido_id)           AS qtd_pedidos,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_canal_venda c
JOIN fato_vendas v ON c.canal_venda_id = v.canal_venda_id
GROUP BY c.canal_venda
ORDER BY faturamento DESC;
```

### Vendas por forma de pagamento
```sql
SELECT fp.forma_pagamento,
  COUNT(v.pedido_id)           AS qtd_pedidos,
  ROUND(SUM(v.valor_total), 2) AS faturamento
FROM dim_pagamento fp
JOIN fato_vendas v ON fp.forma_pagamento_id = v.pagamento_id
GROUP BY fp.forma_pagamento
ORDER BY faturamento DESC;
```

### Percentual de devoluções (por valor)
```sql
WITH devolucoes AS (
  SELECT SUM(valor_devolvido) AS valor_total_devolucoes FROM fato_devolucoes
),
faturamento AS (
  SELECT SUM(valor_total) AS valor_total FROM fato_vendas
)
SELECT ROUND((valor_total_devolucoes / valor_total) * 100, 2) AS percentual_devolucoes
FROM devolucoes, faturamento;
-- Resultado: 7,07%
```

### Percentual de devoluções (por quantidade de pedidos)
```sql
WITH devolucoes AS (
  SELECT COUNT(pedido_id) AS qtd_total_devolucoes FROM fato_devolucoes
),
pedidos AS (
  SELECT COUNT(pedido_id) AS qtd_total_pedidos FROM fato_vendas
)
SELECT ROUND((qtd_total_devolucoes / qtd_total_pedidos) * 100, 2) AS percentual_devolucoes
FROM devolucoes, pedidos;
-- Resultado: 7%
```

### Valor perdido com devoluções
```sql
SELECT ROUND(SUM(valor_devolvido), 2) AS valor_total_devolucoes
FROM fato_devolucoes;
```

### Faturamento líquido
```sql
WITH devolucoes AS (
  SELECT SUM(valor_devolvido) AS valor_total_devolucoes FROM fato_devolucoes
),
faturamento AS (
  SELECT SUM(valor_total) AS valor_total FROM fato_vendas
)
SELECT ROUND(valor_total - valor_total_devolucoes, 2) AS faturamento_liquido
FROM devolucoes, faturamento;
```

### Produtos abaixo do estoque mínimo
```sql
SELECT p.produto, p.categoria, p.marca, p.fornecedor,
       p.centro_distribuicao, e.estoque_atual, e.estoque_minimo
FROM dim_produto p
JOIN fato_estoque e ON p.produto_id = e.produto_id
WHERE e.estoque_atual < e.estoque_minimo
ORDER BY e.estoque_atual;
-- Resultado: nenhum produto abaixo do mínimo no período analisado
```

---

## 10. Como Reproduzir

**Pré-requisitos:**
- Conta no Databricks (Community Edition ou superior)
- Arquivos CSV: `desafio2_vendas.csv`, `desafio2_estoque.csv`, `desafio2_devolucoes.csv`

**Passo a passo:**

1. Criar o catalog e schemas:
```sql
USE CATALOG desafio_2_comunidados;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
```

2. Criar o volume e fazer upload dos CSVs:
```sql
CREATE VOLUME IF NOT EXISTS desafio_2_comunidados.raw.arquivos;
```

3. Executar o notebook `desafio_2_comunidados_staging_dw` — cria as camadas RAW, STAGING e DW completas.

4. Executar o notebook `desafio_2_comunidados_metricas` — roda todas as métricas de negócio.

---

*Projeto desenvolvido como parte do Desafio 2 da comunidade Comunidados.*
*Período: 2025 | Plataforma: Databricks Community Edition*

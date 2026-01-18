# Desafio Técnico - Analytics Engineer

---

## Solução — Exercício 1 (SQL)

1. **Quais são os 50 maiores produtores em faturamento ($) de 2021?**  
2. **Quais são os 2 produtos que mais faturaram ($) de cada produtor?**

---

## ✅ Premissas e interpretação dos dados

### Tabelas envolvidas

- **purchase (compra)**
  - Contém dados do pedido e a data de confirmação do pagamento (`release_date`)
  - Chaves para relacionamento com o item: `prod_item_id` + `prod_item_partition`

- **product_item (item)**
  - Contém informações do produto comprado e valor por item (`purchase_value`)
  - Também possui `prod_item_id` + `prod_item_partition`

### Como calcular faturamento?

Para este exercício, o faturamento foi calculado como:

- **Faturamento = SUM(product_item.purchase_value * product_item.item_quantity)**  
  Somando o valor do(s) item(ns) das compras com pagamento confirmado.

> Observação: apesar do diagrama apresnetar a coluna purchase_total_value na tabela purchase, como não foi encontrado na imagem o calculado foi baseado no valor * item

---

## 🔗 Join entre as tabelas

O relacionamento correto é feito por:

```sql
purchase.prod_item_id        = product_item.prod_item_id
AND purchase.prod_item_partition = product_item.prod_item_partition
```

Isso garante que o item correto seja relacionado com a compra correta, respeitando o particionamento do lake (evita casar registros errados com a mesma chave em partições diferentes).

---

## 1) ✅ Top 50 produtores em faturamento em 2021

### Estratégia
1. Filtrar apenas transações pagas (`release_date IS NOT NULL`)
2. Restringir o período para 2021 (melhor prática usando intervalo de datas)
3. Somar faturamento por `producer_id`
4. Ordenar desc e limitar em 50

### SQL

```sql
WITH soma AS (

  SELECT
    prc.producer_id,
    SUM(item.purchase_value * item.item_quantity) AS total_value
  FROM purchase AS prc
  INNER JOIN product_item AS item
    ON prc.prod_item_partition = item.prod_item_partition
   AND prc.prod_item_id        = item.prod_item_id
  WHERE prc.release_date IS NOT NULL
    AND prc.order_date >= DATE '2021-01-01'
    AND prc.order_date <  DATE '2022-01-01'
  GROUP BY prc.producer_id
)

SELECT
  producer_id,
  total_value
FROM soma
ORDER BY total_value DESC
LIMIT 50;
```

---

## 2) ✅ Top 2 produtos com maior faturamento por produtor

### Estratégia
1. Agregar faturamento por (`producer_id`, `product_id`)
2. Rankear produtos dentro de cada produtor
3. Filtrar apenas os 2 maiores

### SQL

```sql
WITH soma AS (

  SELECT
    prc.producer_id,
    item.product_id,
    SUM(item.purchase_value * item.item_quantity) AS total_value
  FROM purchase AS prc
  INNER JOIN product_item AS item
    ON prc.prod_item_partition = item.prod_item_partition
   AND prc.prod_item_id        = item.prod_item_id
  WHERE prc.release_date IS NOT NULL
  GROUP BY prc.producer_id, item.product_id
),

ranked AS (

  SELECT
    producer_id,
    product_id,
    total_value,
    RANK() OVER (PARTITION BY producer_id ORDER BY total_value DESC) AS rk
  FROM soma
)

SELECT
  producer_id,
  product_id,
  total_value
FROM ranked
WHERE rk <= 2
ORDER BY producer_id, total_value DESC;
```

## ✅ Resultado esperado

- Query 1 retorna uma lista com:
  - `producer_id`
  - `total_value` (faturamento total de 2021)

- Query 2 retorna, para cada produtor:
  - os **2 produtos** com maior faturamento
  - com seus respectivos valores agregados

---

## Solução — Exercício 2 <br> GMV Diário por Subsidiária (Snapshot Histórico Imutável)

**ETL de GMV (Gross Merchandising Value)** com **rastreamento diário (snapshot)** e **modelagem histórica imutável**, permitindo análises consistentes ao longo do tempo — mesmo com eventos chegando de forma assíncrona e com reenvios retroativos.

> **Definição de GMV:** soma do valor transacionado considerando apenas compras cujo pagamento foi efetuado (**release_date preenchida**) e **não canceladas**.

---

## 🎯 Objetivo do Desafio

Construir um processo de dados que entregue:

✅ GMV diário por subsidiária  
✅ Modelagem histórica imutável (snapshot “as-of”)
✅ Rastreabilidade diária (granularidade por dia)  
✅ Facilidade para usuários com pouco SQL consumirem os dados  
✅ Tratamento e sinalização de qualidade de dados (campos faltantes)

---

## ✅ Estratégia de Modelagem (histórico imutável)

O projeto adota uma abordagem de **snapshots diários**:

- Cada execução do job gera uma fotografia (snapshot) com `snapshot_date = D-1`
- A tabela final guarda o GMV diário **por subsidiária**, calculado com base nos registros **ativos “as-of snapshot_date”**
- O passado fica “congelado” porque **somente dados com `transaction_date <= snapshot_date` entram no snapshot daquele dia**

### 🔒 Por que isso garante que o passado não muda?

Se um evento atrasado/reprocessado for reenviado hoje (ex: em 2026) mas ele representa um dado antigo (ex: compra de 2023), ele terá:

- `transaction_date` **de hoje** (data de ingestão no lake)

Logo, ele **não entra** no snapshot de `2023-03-31`, pois o filtro as-of bloqueia eventos ingeridos depois daquele dia.

---

## 🏗️ Arquitetura Lakehouse (Bronze → Silver → Gold)

### **Bronze (raw / append)**
Eventos como chegaram:
- `purchase`
- `product_item`
- `purchase_extra_info`

### **Silver (“latest as-of”)**
Deduplicação por chave + `transaction_datetime` pegando **o último estado conhecido até o snapshot_date**.

### **Gold (snapshot diário imutável) ✅**
Tabela final com GMV diário por subsidiária, particionada por `snapshot_date`.

---

## ⚙️ ETL (gmv-daily.py)

O script principal:

📌 **Arquivo:** `gmv-daily.py`  
Ele executa os passos:

1) **Lê os dados** do S3 (parquet)  
2) Aplica **latest_as_of** por chave (dedup “as-of”)  
3) Faz join entre as tabelas (purchase + product_item + extra_info)  
4) Enriquecimento:
   - `snapshot_date`
   - `gmv_date = release_date`
   - `subsidiary` (com fallback `"missing"`)
   - `purchase_total_value` (calculado)  
5) Regra de GMV:
   - `release_date` obrigatório (pagamento confirmado)  
6) Agrega por `snapshot_date`, `gmv_date`, `subsidiary` e calcula métricas de qualidade  
7) Escreve o resultado particionado por `snapshot_date`  

---

## 🧾 Parâmetros do Job (airflow_job_daily_gmv.py)

O ETL suporta execução parametrizada via argumento:

- `--snapshot-date YYYY-MM-DD`
- Se não for passado, o padrão é **D-1**

---

## 🗃️ Tabela Final (DDL no Redshift)

A tabela final foi desenhada para ser fácil de consultar e garantir histórico por snapshot.

```sql
CREATE TABLE IF NOT EXISTS gold.gmv_daily_snapshots (
  snapshot_date              DATE,    
  gmv_date                   DATE,
  subsidiary                 VARCHAR(50),
  gmv_value                  DECIMAL(18,2), 
  missing_subsidiary_qtd     BIGINT, 
  missing_value_qtd          BIGINT, 
  updated_at                 TIMESTAMP
)
DISTSTYLE AUTO
SORTKEY (snapshot_date);
```

### 📌 O que significa cada coluna?

- `snapshot_date`: “data do as-of” (data do processamento D-1)
- `gmv_date`: dia real do GMV (baseado em `release_date`)
- `subsidiary`: subsidiária da compra (com fallback `missing`)
- `gmv_value`: soma do GMV
- `missing_subsidiary_qtd`: número de compras sem subsidiária
- `missing_value_qtd`: número de registros sem valor
- `updated_at`: timestamp do processamento

---

## 🧪 Exemplo do Dataset Final (Populado)

O snapshot final segue este padrão:

| snapshot_date | gmv_date   | subsidiary    | gmv_value | missing_subsidiary_qtd | missing_value_qtd | updated_at                  |
|--------------|------------|---------------|----------:|------------------------:|------------------:|-----------------------------|
| 2023-03-10   | 2023-01-20 | nacional      |  500.0000 |                       0 |                 0 | 2026-01-18 17:42:51.526333 |
| 2023-03-10   | 2023-02-28 | nacional      | 4000.0000 |                       0 |                 0 | 2026-01-18 17:42:51.526333 |
| 2025-01-16   | 2023-02-28 | internacional | 4000.0000 |                       0 |                 0 | 2026-01-18 17:42:51.526333 |
| 2025-01-16   | 2023-03-01 | internacional |      NULL |                       0 |                 1 | 2026-01-18 17:42:51.526333 |
| 2025-01-16   | 2023-03-01 | missing       |  270.0000 |                       1 |                 0 | 2026-01-18 17:42:51.526333 |
| 2025-01-16   | 2023-03-01 | nacional      |  550.0000 |                       0 |                 0 | 2026-01-18 17:42:51.526333 |


> Esse exemplo foi baseado no notebook de resultados anexado (`desafio_interativo.ipynb`) e reflete o comportamento esperado de snapshots em datas diferentes.

---

## 🔎 Consulta Final (GMV Diário por Subsidiária — Dados Correntes)

A consulta abaixo retorna o **último snapshot disponível**, ou seja, o “estado corrente” do GMV hoje:

```sql
WITH last_snapshot AS (
  SELECT MAX(snapshot_date) AS snapshot_date
  FROM gold.gmv_daily_snapshots
)
SELECT
  gmv_date,
  subsidiary,
  gmv_value
FROM gold.gmv_daily_snapshots
WHERE snapshot_date = (SELECT snapshot_date FROM last_snapshot)
ORDER BY gmv_date, subsidiary;
```

📌 Essa query é ideal para:
- dashboards (BI)
- análises de performance diária
- uso por pessoas com SQL básico

> Poderia ser criado uma VW em cima dessa query facilitando o consumo final pelo analistas:
> ```sql
> SELECT gmv_date, subsidiary, gmv_value FROM gold.vw_gmv_daily_current
> ```
---

## 🧼 Qualidade de Dados (DQ)

Este projeto prioriza qualidade e rastreabilidade com colunas específicas:

- `missing_subsidiary_qtd`: quantas linhas caíram na subsidiária `"missing"`
- `missing_value_qtd`: quantas linhas estão com valor ausente/nulo

Esses campos permitem:
- monitorar integridade dos dados ao longo do tempo
- atuar em correções nas fontes

---

## 🧰 Tech Stack (usada na solução)

### Storage / Lake
- **S3** como delta lake

### Processamento
- **Apache Spark (PySpark) no EMR**
- Deduplicação e agregação distribuída

### Tabela de consumo
- **Redshift** como camada final de consumo analítico (Gold)

### Orquestração
- **Apache Airflow**
  - DAG diária D-1
  - dispara step Spark no EMR

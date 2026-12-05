# Data Lakehouse Medallion com Apache Spark (PySpark)

Pipeline completo de Engenharia de Dados implementado em **PySpark** seguindo a arquitetura **Medallion (Bronze, Silver e Gold)** sobre o dataset sintético de e-commerce brasileiro (*Brazilian Synthetic E-Commerce Public Dataset*). O projeto abrange desde a ingestão distribuída de múltiplos arquivos CSV mensais até a publicação de tabelas analíticas e bases de *features* para Machine Learning validadas por testes bloqueantes (*fail-fast*).

---

## Arquitetura e Estrutura do Repositório

O projeto organiza dados e notebooks seguindo uma convenção uniforme de diretórios (`fatos/` e `dimensoes/`) e sufixos por camada (`_br` na Bronze e `_sv` na Silver):

```text
dataeng_spark_medallion/
├── 01_bronze/
│   └── Aula_DataLake_Camada_Bronze_Batch_28_11_2026.ipynb   # Ingestão bruta em Parquet + linhagem
├── 02_silver/
│   └── Aula_DataLake_Camada_Silver.ipynb                    # Tipagem, limpeza, deduplicação e auditoria
├── 03_gold/
│   └── Aula_DataLake_Camada_Gold.ipynb                      # Agregações de negócio, features ML e testes fail-fast
└── README.md
```

---

## Camadas do Pipeline

### 1. Camada Bronze (`01_bronze/`)
* **Objetivo:** Persistir os dados brutos exatamente como chegam da origem em formato **Parquet**, garantindo rastreabilidade e tolerância a variações de esquema.
* **Destaques técnicos:**
  * Leitura em lote de 8 tabelas (5 fatos e 3 dimensões) separadas em `/bronze/fatos/*_br` e `/bronze/dimensoes/*_br`.
  * Tratamento de *schema drift* entre partições mensais de `orders` (adição tardia da coluna `delivery_mode`) via definição explícita de `StructType`.
  * Leitura resiliente de textos multilinha com aspas escapadas em `order_reviews`.
  * Inclusão da coluna de linhagem `_arquivo_origem` (`F.input_file_name()`) para auditoria de ingestão.

### 2. Camada Silver (`02_silver/`)
* **Objetivo:** Entregar dados limpos, tipados, íntegros e auditados, documentando a justificativa de cada decisão (manter, corrigir, remover ou sinalizar).
* **Principais tratamentos aplicados:**
  * **Tipagem estrita:** Conversão de datas para `timestamp`, identificadores/medidas para `int` (via `double -> int` em `products` para compatibilidade com valores `.0` no Spark 4) e valores monetários para `decimal(10,2)`, com **0 nulos novos** gerados no *cast*.
  * **Deduplicação:** Remoção de **9.553 cópias idênticas** em `orders` via `Window` (`row_number()` ordenado por `_arquivo_origem`), preservando a primeira chegada (`1.963.077` pedidos únicos).
  * **Domínio e nulos:** Padronização de `5.887` siglas de UF em `customers` (`trim` + `upper`), anulação/sinalização de `945` notas fora da faixa `1..5` (`nota_invalida`) em `order_reviews` e sinalização de `2.205` itens sem preço (`preco_ausente`) em `order_items`.
  * **Coerência temporal e dados atrasados:** Anulação/sinalização de `3.969` aprovações anteriores à compra (`aprovacao_invalida`) e sinalização de `19.725` pedidos ingeridos com 1 mês de defasagem (`chegou_atrasado`).
  * **Integridade referencial:** Auditoria via `left_anti` join confirmando **0 registros órfãos** entre fatos e dimensões.
  * **Particionamento:** Escrita idempotente (`overwrite`) com `orders_sv` particionada por `ano` e `mes` (`98` partições), utilizando `.repartition("ano", "mes")` antes da gravação para evitar *small files*.

### 3. Camada Gold (`03_gold/`)
* **Objetivo:** Disponibilizar tabelas prontas para consumo analítico e modelagem preditiva, publicadas somente após aprovação em testes automatizados de qualidade (*fail-fast* com `assert`).
* **Tabelas publicadas:**

| Tabela | Granularidade | Registros | Descrição e Pergunta de Negócio |
| :--- | :--- | ---: | :--- |
| `gold_vendas_mensais` | `ano`, `mes`, `uf` | 2.646 | **Como estão as vendas por mês e por estado?** Consolida receita, frete, pedidos, itens, ticket médio (`decimal(12,2)`) e contagem de itens sem preço. |
| `gold_desempenho_vendedor` | `seller_id` | 4.959 | **Quais vendedores entregam melhor?** Pré-agrega por `(seller_id, order_id)` para calcular receita, nota média e taxa de atraso sem viés de pedidos multi-itens. |
| `gold_features_pedido` | `order_id` (`delivered`) | 1.903.984 | **Dá para prever atraso de entrega?** Base de *features* (financeiras, geográficas, `delivery_mode`, prazo estimado e sazonalidade) com alvo binário `atrasou`. |

---

## Tecnologias Utilizadas

* **Linguagem & Processamento:** Python 3, PySpark (Apache Spark 4.0)
* **Armazenamento:** Apache Parquet (particionamento dinâmico e compressão colunar)
* **Ambiente:** Google Colab & GitHub

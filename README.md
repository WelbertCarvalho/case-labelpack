# LabelPack — relatório de vendas de outubro

O relatório que a Marina recebeu mostra **R$ 15.610.708,85**, 16,05% abaixo do financeiro (R$ 18.594.600,09).
Três falhas no script explicam essa diferença. Corrigido, outubro fecha em **R$ 18.310.698,28**.
A diferença que resta é de R$ 283.901,81 (1,53%), compatível com a falta do arquivo de 31/10.

## Estrutura

| Caminho | Conteúdo |
| --- | --- |
| `material_original/` | Arquivos do case, sem alteração |
| `notebooks/case_labelpack.py` | Pipeline corrigido em PySpark (Databricks Free Edition) |
| `sql/conferencia.sql` | Queries que conferem cada camada contra os valores esperados |
| `prints/` | Prints da execução |

## 1. Diagnóstico

Impacto medido aplicando uma correção por vez sobre o cálculo original. Detalhe por região em `monitoramento.labelpack_impacto_por_problema`.

| # | Problema | Evidência | Impacto |
| --- | --- | --- | --- |
| 1 | Status em minúsculo descartado | Filtro exato `== "FATURADO"`; 217 vendas faturadas vêm como `faturado` | **-R$ 3.864.656,53** |
| 2 | Reenvio do dia 15 somado duas vezes | `vendas_20261015_reenvio.csv` é cópia exata do arquivo do dia 15 (48 pedidos) | **+R$ 750.983,59** |
| 3 | Cliente com duas regiões | 6 clientes com duas linhas no cadastro; o `merge` conta a venda nas duas regiões | **+R$ 413.683,51** |

O problema 1 escondeu os outros dois: a perda era maior que a duplicação.

Sem problemas em: venda sem cliente, valores inválidos, data do pedido diferente do arquivo, pedidos repetidos fora do reenvio. As mudanças de cadastro são anteriores a outubro, então a região mais recente é a vigente na venda.

## 2. Pipeline corrigido

- Status com `upper(trim())`; só `FATURADO` e `CANCELADO` são aceitos.
- Um registro por `pedido_id`; o reenvio substitui o original.
- Uma região por cliente, a do cadastro mais recente.
- Venda sem região reprova a execução.
- Valores em `decimal(18,2)`. O relatório original não é sobrescrito.

| Schema | Tabelas |
| --- | --- |
| `bronze` | `labelpack_vendas`, `labelpack_clientes` (como chegaram, com arquivo e hora de carga) |
| `silver` | `labelpack_vendas`, `labelpack_clientes` (limpas, sem duplicidade) |
| `gold` | `labelpack_fato_vendas`, `labelpack_dim_cliente`, `labelpack_receita_regiao` (relatório) |
| `monitoramento` | `labelpack_controles`, `labelpack_reconciliacao`, `labelpack_impacto_por_problema` |

## 3. Relatório corrigido e diferença restante

| Região | Original | Corrigido | Financeiro | Diferença |
| --- | ---: | ---: | ---: | ---: |
| Sudeste | 7.563.634,05 | 8.653.010,61 | 8.776.479,92 | -123.469,31 |
| Sul | 3.528.544,19 | 4.181.202,13 | 4.258.724,02 | -77.521,89 |
| Nordeste | 2.188.821,09 | 2.591.981,27 | 2.591.981,27 | 0,00 |
| Centro-Oeste | 1.302.828,64 | 1.582.849,10 | 1.665.759,71 | -82.910,61 |
| Norte | 1.026.880,88 | 1.301.655,17 | 1.301.655,17 | 0,00 |
| **Total** | **15.610.708,85** | **18.310.698,28** | **18.594.600,09** | **-283.901,81** |

Nordeste e Norte batem centavo a centavo, então a regra de cálculo é a mesma do financeiro. A diferença restante provavelmente é o dia 31/10: não há arquivo nem venda com essa data, e o valor equivale a um dia de vendas (média diária de R$ 610 mil). A confirmação depende da empresa (pergunta 1).

## 4. Controles

O resultado de cada execução fica em `monitoramento.labelpack_controles`.

| Controle | Ação |
| --- | --- |
| Um arquivo por dia do mês | Bloqueia |
| Data do pedido igual à do arquivo e dentro do mês | Bloqueia |
| Status dentro do domínio | Bloqueia |
| Status fora do padrão do ERP (minúsculo, espaços) | Avisa |
| Pedido repetido por reenvio | Avisa |
| Pedido repetido entre arquivos diários | Bloqueia |
| Cliente com mais de uma região | Avisa |
| Venda sem região | Bloqueia |
| Diferença acima de 0,5% por região contra o financeiro | Bloqueia |

Com o widget `bloquear_em_falha = sim`, o Job falha e o relatório não é enviado. Outubro hoje seria bloqueado pelo dia 31 e pela reconciliação.

Fora do código: o ERP deve sinalizar reenvios, o relatório deve mostrar a data de corte e o processo precisa de um responsável.

## 5. Resposta para a Marina

> Olá, Marina. Tudo bem?
>
> O número certo é o do financeiro, com uma ressalva. O relatório tinha três falhas.
> A maior: parte das vendas chegava com o texto "faturado" em letra minúscula, e o processo ignorava essas vendas. Foram R$ 3,86 milhões fora do relatório.
> Em sentido contrário, o arquivo do dia 15 chegou duas vezes e foi somado duas vezes (+R$ 751 mil).
> E seis clientes com mudança de região no cadastro eram contados nas duas regiões (+R$ 414 mil).
> Corrigido, outubro fica em R$ 18,31 milhões, contra R$ 18,59 milhões do financeiro.
> Os R$ 284 mil restantes estão no Sudeste, no Sul e no Centro-Oeste. Tudo indica que é o dia 31, cujo arquivo não chegou. O ideal é que seja confirmado com o TI e o financeiro.
> Para novembro, o processo passa a conferir se todos os dias chegaram, se algum arquivo veio repetido e se o total bate com o financeiro. Se algo não bater, teremos mapeado qual o problema com muito mais agilidade.

## 6. Recomendação para o Databricks

**Entrada:**

1. **API do ERP (preferencial).** Elimina os arquivos e, com eles, o dia que não chega e o reenvio duplicado. Carga incremental pela data de alteração; bronze modelada conforme cada endpoint.
2. **Auto Loader, se não houver API.** Lê cada arquivo uma vez, detecta arquivos novos, registra a origem de cada linha e absorve mudanças de layout.

**Desenho:**

- **Camadas:** bronze como chegou, silver limpa e sem duplicidade, gold com fato, dimensão e o relatório agregado.
- **Qualidade:** Lakeflow Declarative Pipelines com expectations que param a carga.
- **Clientes:** SCD2, para usar a região vigente na data da venda.
- **Publicação:** Job com reconciliação antes do envio; se falhar, o relatório não sai e o time é alertado.
- **Governança:** tabelas gerenciadas no Unity Catalog, acesso da área comercial só à gold.
- **Migração:** rodar em paralelo com o processo atual até os números baterem.

## 7. Perguntas para a LabelPack

1. O ERP gerou o arquivo de 31/10? O financeiro inclui esse dia?
2. Um reenvio substitui o original ou complementa?
3. Por que o ERP manda status em minúsculo? Existem outros status?
4. A região da venda é a do cliente na data da venda ou a atual?
5. O financeiro usa data do pedido ou do faturamento? Cancelamentos posteriores alteram o mês?
6. Qual tolerância a área comercial aceita?
7. O ERP tem API que substitua o envio de arquivos?

## 8. Como executar do zero

1. No Databricks Free Edition, crie o volume `workspace.default.case_labelpack` e faça upload do `case_LabelPack_dados.zip`.
2. Descompacte com o código do `LEIA-ME.md`.
3. Importe `notebooks/case_labelpack.py` (Workspace > Import).
4. Rode todas as células em compute serverless.
5. Rode `sql/conferencia.sql`: a coluna `ok` deve ser `true` em todas as linhas.

O notebook cria os schemas `bronze`, `silver`, `gold` e `monitoramento` no catálogo `workspace`.

## 9. Uso de IA

Usei o Cursor com Claude Opus 5.5 para montar as consultas de inventário e escrever a primeira versão do notebook e deste README. Rodei o diagnóstico no Databricks, conferi os números com uma soma independente dos CSVs e revisei as regras de negócio e a resposta para a Marina.

## Summary in English

The report was 16% below finance because the script dropped sales with a lowercase status (-R$ 3.86M). It also double-counted a resent file (+R$ 0.75M) and customers with two regions (+R$ 0.41M). The corrected October total is R$ 18.31M. The remaining R$ 284k gap (1.5%) matches the missing October 31 file and must be confirmed with the company. The notebook now blocks publication when a daily file is missing, a status is unknown, an order is duplicated, a sale has no region, or a region differs from finance by more than 0.5%.

-- Conferência dos números do case LabelPack.
-- Rodar no Databricks (SQL editor ou notebook SQL) depois de executar notebooks/case_labelpack.py.
-- Cada query traz o valor esperado e uma coluna ok, que deve ser true em todas as linhas.


-- 1. Bronze: volume carregado
-- Esperado: 1.168 linhas de vendas (1.120 pedidos distintos), 31 arquivos e 186 linhas de clientes (180 distintos).
SELECT 'vendas_linhas' AS item, COUNT(*) AS valor, 1168 AS esperado, COUNT(*) = 1168 AS ok
FROM workspace.bronze.labelpack_vendas
UNION ALL
SELECT 'vendas_pedidos_distintos', COUNT(DISTINCT pedido_id), 1120, COUNT(DISTINCT pedido_id) = 1120
FROM workspace.bronze.labelpack_vendas
UNION ALL
SELECT 'vendas_arquivos', COUNT(DISTINCT arquivo), 31, COUNT(DISTINCT arquivo) = 31
FROM workspace.bronze.labelpack_vendas
UNION ALL
SELECT 'clientes_linhas', COUNT(*), 186, COUNT(*) = 186
FROM workspace.bronze.labelpack_clientes
UNION ALL
SELECT 'clientes_distintos', COUNT(DISTINCT cliente_id), 180, COUNT(DISTINCT cliente_id) = 180
FROM workspace.bronze.labelpack_clientes;


-- 2. Bronze: reprodução do relatório original
-- Mesma lógica do pipeline_atual.py: status exato, todos os arquivos, join com o cadastro duplicado.
-- Esperado: igual ao relatorio_vendas_outubro.csv, total R$ 15.610.708,85.
WITH original AS (
  SELECT c.regiao, SUM(CAST(v.valor_total AS DECIMAL(18, 2))) AS receita
  FROM workspace.bronze.labelpack_vendas v
  LEFT JOIN workspace.bronze.labelpack_clientes c ON v.cliente_id = c.cliente_id
  WHERE v.status = 'FATURADO'
  GROUP BY c.regiao
),
esperado AS (
  SELECT * FROM VALUES
    ('Sudeste', 7563634.05), ('Sul', 3528544.19), ('Nordeste', 2188821.09),
    ('Centro-Oeste', 1302828.64), ('Norte', 1026880.88)
    AS t(regiao, receita)
)
SELECT e.regiao, o.receita, e.receita AS esperado, o.receita = e.receita AS ok
FROM esperado e
LEFT JOIN original o ON e.regiao = o.regiao
UNION ALL
SELECT 'TOTAL', SUM(receita), 15610708.85, SUM(receita) = 15610708.85
FROM original;


-- 3. Silver: regras aplicadas
-- Esperado: 1.120 pedidos sem repetição, só FATURADO e CANCELADO, 180 clientes com uma linha cada.
SELECT 'vendas_linhas' AS item, COUNT(*) AS valor, 1120 AS esperado, COUNT(*) = 1120 AS ok
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'pedidos_repetidos', COUNT(*) - COUNT(DISTINCT pedido_id), 0, COUNT(*) = COUNT(DISTINCT pedido_id)
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'status_fora_do_dominio', COUNT_IF(status NOT IN ('FATURADO', 'CANCELADO')), 0,
       COUNT_IF(status NOT IN ('FATURADO', 'CANCELADO')) = 0
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'faturados', COUNT_IF(status = 'FATURADO'), 1058, COUNT_IF(status = 'FATURADO') = 1058
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'cancelados', COUNT_IF(status = 'CANCELADO'), 62, COUNT_IF(status = 'CANCELADO') = 62
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'pedidos_do_reenvio', COUNT_IF(reenvio), 48, COUNT_IF(reenvio) = 48
FROM workspace.silver.labelpack_vendas
UNION ALL
SELECT 'clientes_linhas', COUNT(*), 180, COUNT(*) = 180
FROM workspace.silver.labelpack_clientes
UNION ALL
SELECT 'clientes_repetidos', COUNT(*) - COUNT(DISTINCT cliente_id), 0, COUNT(*) = COUNT(DISTINCT cliente_id)
FROM workspace.silver.labelpack_clientes;


-- 4. Silver: região vigente dos 6 clientes duplicados
-- Esperado: a região de cada um é a da linha de 2026-09-18.
SELECT s.cliente_id, s.regiao, s.data_atualizacao,
       s.data_atualizacao = DATE'2026-09-18' AS ok
FROM workspace.silver.labelpack_clientes s
WHERE s.cliente_id IN ('1014', '1016', '1026', '1166', '1168', '1173')
ORDER BY s.cliente_id;


-- 5. Gold: fato e dimensão consistentes com a silver
-- Esperado: fato com os mesmos 1.120 pedidos, dimensão com 180 clientes e nenhuma venda sem cliente.
SELECT 'fato_linhas' AS item, COUNT(*) AS valor, 1120 AS esperado, COUNT(*) = 1120 AS ok
FROM workspace.gold.labelpack_fato_vendas
UNION ALL
SELECT 'dim_cliente_linhas', COUNT(*), 180, COUNT(*) = 180
FROM workspace.gold.labelpack_dim_cliente
UNION ALL
SELECT 'vendas_sem_cliente', COUNT(*), 0, COUNT(*) = 0
FROM workspace.gold.labelpack_fato_vendas f
LEFT ANTI JOIN workspace.gold.labelpack_dim_cliente d ON f.cliente_id = d.cliente_id;


-- 6. Gold: relatório corrigido
-- Esperado: total R$ 18.310.698,28 e a mesma soma calculada direto do fato.
WITH esperado AS (
  SELECT * FROM VALUES
    ('Sudeste', 8653010.61), ('Sul', 4181202.13), ('Nordeste', 2591981.27),
    ('Centro-Oeste', 1582849.10), ('Norte', 1301655.17)
    AS t(regiao, receita)
),
pelo_fato AS (
  SELECT d.regiao, SUM(f.valor_total) AS receita
  FROM workspace.gold.labelpack_fato_vendas f
  JOIN workspace.gold.labelpack_dim_cliente d ON f.cliente_id = d.cliente_id
  WHERE f.status = 'FATURADO'
  GROUP BY d.regiao
)
SELECT e.regiao, g.receita_faturada, p.receita AS receita_pelo_fato, e.receita AS esperado,
       g.receita_faturada = e.receita AND p.receita = e.receita AS ok
FROM esperado e
LEFT JOIN workspace.gold.labelpack_receita_regiao g ON e.regiao = g.regiao
LEFT JOIN pelo_fato p ON e.regiao = p.regiao
UNION ALL
SELECT 'TOTAL', SUM(receita_faturada), NULL, 18310698.28, SUM(receita_faturada) = 18310698.28
FROM workspace.gold.labelpack_receita_regiao;


-- 7. Monitoramento: impacto de cada correção
-- O sinal é o efeito da correção no relatório: retirar duplicidade reduz, recuperar o minúsculo aumenta.
-- Esperado: -413.683,51 (clientes), -750.983,59 (reenvio), +3.864.656,53 (status). Soma: +2.699.989,43.
WITH esperado AS (
  SELECT * FROM VALUES
    ('cliente_com_duas_regioes', -413683.51),
    ('reenvio_do_dia_15', -750983.59),
    ('status_em_minusculo', 3864656.53)
    AS t(problema, impacto)
),
medido AS (
  SELECT problema, SUM(impacto) AS impacto
  FROM workspace.monitoramento.labelpack_impacto_por_problema
  GROUP BY problema
)
SELECT e.problema, m.impacto, e.impacto AS esperado, m.impacto = e.impacto AS ok
FROM esperado e
LEFT JOIN medido m ON e.problema = m.problema
UNION ALL
SELECT 'TOTAL', SUM(impacto), 2699989.43, SUM(impacto) = 2699989.43
FROM medido;


-- 8. Monitoramento: reconciliação com o financeiro
-- Esperado: Nordeste e Norte com diferença zero; total de -283.901,81.
WITH esperado AS (
  SELECT * FROM VALUES
    ('Sudeste', -123469.31), ('Sul', -77521.89), ('Nordeste', 0.00),
    ('Centro-Oeste', -82910.61), ('Norte', 0.00)
    AS t(regiao, diferenca)
)
SELECT e.regiao, r.receita_original, r.receita_corrigida, r.receita_financeiro,
       r.diferenca, e.diferenca AS esperado, r.diferenca = e.diferenca AS ok
FROM esperado e
LEFT JOIN workspace.monitoramento.labelpack_reconciliacao r ON e.regiao = r.regiao
UNION ALL
SELECT 'TOTAL', SUM(receita_original), SUM(receita_corrigida), SUM(receita_financeiro),
       SUM(diferenca), -283901.81, SUM(diferenca) = -283901.81
FROM workspace.monitoramento.labelpack_reconciliacao;


-- 9. Monitoramento: controles da última execução
-- Esperado: FALHA só em arquivo_diario_completo e reconciliacao_financeiro;
-- AVISO em status_no_padrao_do_erp, pedido_unico e cliente_com_uma_regiao; OK no restante.
WITH ultima AS (
  SELECT * FROM workspace.monitoramento.labelpack_controles
  WHERE executado_em = (SELECT MAX(executado_em) FROM workspace.monitoramento.labelpack_controles)
),
esperado AS (
  SELECT * FROM VALUES
    ('arquivo_diario_completo', 'FALHA'),
    ('data_do_pedido_igual_ao_arquivo', 'OK'),
    ('pedido_dentro_do_mes', 'OK'),
    ('status_conhecido', 'OK'),
    ('status_no_padrao_do_erp', 'AVISO'),
    ('pedido_unico', 'AVISO'),
    ('pedido_repetido_sem_reenvio', 'OK'),
    ('cliente_com_uma_regiao', 'AVISO'),
    ('venda_com_regiao', 'OK'),
    ('reconciliacao_financeiro', 'FALHA')
    AS t(controle, resultado)
)
SELECT e.controle, u.resultado, e.resultado AS esperado, u.detalhe, u.valor,
       u.resultado = e.resultado AS ok
FROM esperado e
LEFT JOIN ultima u ON e.controle = u.controle;

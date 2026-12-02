# Databricks notebook source
# MAGIC %md
# MAGIC # LabelPack — receita faturada por região, outubro de 2026
# MAGIC
# MAGIC Lê os arquivos do volume, mede cada problema, gera o relatório corrigido e grava os controles.
# MAGIC O relatório original continua intacto no volume.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F

BASE = "/Volumes/workspace/default/case_labelpack/case_LabelPack"
CATALOGO = "workspace"
BRONZE, SILVER, GOLD, MONITORAMENTO = (
    f"{CATALOGO}.{schema}" for schema in ("bronze", "silver", "gold", "monitoramento")
)
ANO, MES = 2026, 10
MES_REFERENCIA = f"{ANO}-{MES:02d}"
STATUS_VALIDOS = ["FATURADO", "CANCELADO"]
TOLERANCIA_PCT = 0.5

dbutils.widgets.dropdown("bloquear_em_falha", "nao", ["nao", "sim"])

for schema in (BRONZE, SILVER, GOLD, MONITORAMENTO):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: arquivos como chegaram, com o nome do arquivo

# COMMAND ----------

bronze_vendas = (
    spark.read.option("header", True)
    .csv(f"{BASE}/vendas/*.csv")
    .withColumn("arquivo", F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1))
    .withColumn("carregado_em", F.current_timestamp())
)
bronze_clientes = spark.read.option("header", True).csv(f"{BASE}/clientes.csv")

bronze_vendas.write.mode("overwrite").saveAsTable(f"{BRONZE}.labelpack_vendas")
bronze_clientes.write.mode("overwrite").saveAsTable(f"{BRONZE}.labelpack_clientes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inventário

# COMMAND ----------

display(
    bronze_vendas.groupBy("arquivo")
    .agg(
        F.count("*").alias("linhas"),
        F.countDistinct("pedido_id").alias("pedidos_distintos"),
        F.min("data_pedido").alias("data_min"),
        F.max("data_pedido").alias("data_max"),
        F.round(F.sum(F.col("valor_total").cast("double")), 2).alias("valor_total"),
    )
    .orderBy("arquivo")
)
display(
    bronze_vendas.groupBy("status")
    .agg(F.count("*").alias("linhas"), F.round(F.sum(F.col("valor_total").cast("double")), 2).alias("valor_total"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Evidências

# COMMAND ----------

display(
    bronze_clientes.groupBy("cliente_id")
    .agg(F.count("*").alias("linhas"), F.collect_list("regiao").alias("regioes"))
    .filter("linhas > 1")
)

dia15 = bronze_vendas.filter(F.col("arquivo") == "vendas_20261015.csv").drop("arquivo", "carregado_em")
reenvio = bronze_vendas.filter(F.col("arquivo") == "vendas_20261015_reenvio.csv").drop("arquivo", "carregado_em")
print("só no dia 15:", dia15.exceptAll(reenvio).count(), "| só no reenvio:", reenvio.exceptAll(dia15).count())

dias_esperados = spark.sql(
    f"SELECT explode(sequence(make_date({ANO}, {MES}, 1), last_day(make_date({ANO}, {MES}, 1)))) AS dia"
)
dias_recebidos = bronze_vendas.select(
    F.to_date(F.regexp_extract("arquivo", r"vendas_(\d{8})", 1), "yyyyMMdd").alias("dia")
).distinct()
dias_sem_arquivo = dias_esperados.join(dias_recebidos, "dia", "left_anti")
display(dias_sem_arquivo)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: regra explícita de status, reenvio e região

# COMMAND ----------


def tipar_vendas(df):
    return (
        df.withColumn("status_original", F.col("status"))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("quantidade", F.col("quantidade").cast("int"))
        .withColumn("valor_total", F.col("valor_total").cast("decimal(18,2)"))
        .withColumn("data_pedido", F.to_date("data_pedido"))
        .withColumn("reenvio", F.col("arquivo").contains("_reenvio"))
    )


def um_por_pedido(df):
    """O reenvio substitui o arquivo original do mesmo pedido."""
    janela = Window.partitionBy("pedido_id").orderBy(F.desc("reenvio"), F.desc("arquivo"))
    return df.withColumn("rn", F.row_number().over(janela)).filter("rn = 1").drop("rn")


vendas_tipadas = tipar_vendas(bronze_vendas)
silver_vendas = um_por_pedido(vendas_tipadas)

silver_clientes = (
    bronze_clientes
    .withColumn("data_atualizacao", F.to_date("data_atualizacao"))
    .withColumn("rn", F.row_number().over(Window.partitionBy("cliente_id").orderBy(F.desc("data_atualizacao"))))
    .filter("rn = 1")
    .drop("rn")
)

silver_vendas.write.mode("overwrite").saveAsTable(f"{SILVER}.labelpack_vendas")
silver_clientes.write.mode("overwrite").saveAsTable(f"{SILVER}.labelpack_clientes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Impacto de cada problema
# MAGIC
# MAGIC Parte do cálculo do script original e aplica uma correção por vez.

# COMMAND ----------


def receita_por_regiao(vendas, clientes):
    return (
        vendas.join(clientes.select("cliente_id", "regiao"), "cliente_id", "left")
        .groupBy("regiao")
        .agg(F.sum("valor_total").alias("receita"))
    )


status_exato = vendas_tipadas.filter(F.col("status_original") == "FATURADO")
etapas = [
    ("relatorio_original", receita_por_regiao(status_exato, bronze_clientes)),
    ("cliente_com_duas_regioes", receita_por_regiao(status_exato, silver_clientes)),
    ("reenvio_do_dia_15", receita_por_regiao(um_por_pedido(status_exato), silver_clientes)),
    ("status_em_minusculo", receita_por_regiao(silver_vendas.filter("status = 'FATURADO'"), silver_clientes)),
]

acumulado = None
for ordem, (nome, df) in enumerate(etapas):
    df = df.withColumn("ordem", F.lit(ordem)).withColumn("problema", F.lit(nome))
    acumulado = df if acumulado is None else acumulado.unionByName(df)

impacto = (
    acumulado
    .withColumn("impacto", F.col("receita") - F.lag("receita").over(Window.partitionBy("regiao").orderBy("ordem")))
    .filter("ordem > 0")
    .select("problema", "regiao", "impacto", "ordem")
)
impacto.write.mode("overwrite").saveAsTable(f"{MONITORAMENTO}.labelpack_impacto_por_problema")

display(
    impacto.groupBy("ordem", "problema")
    .pivot("regiao")
    .agg(F.sum("impacto"))
    .withColumn("total", sum(F.coalesce(F.col(c), F.lit(0)) for c in ["Centro-Oeste", "Nordeste", "Norte", "Sudeste", "Sul"]))
    .orderBy("ordem")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: fato de vendas, dimensão de clientes e relatório corrigido
# MAGIC
# MAGIC O fato e a dimensão atendem outros recortes (produto, cliente) sem refazer o pipeline.
# MAGIC O relatório por região é um agregado sobre eles.

# COMMAND ----------

dim_cliente = silver_clientes.select("cliente_id", "razao_social", "regiao")
fato_vendas = silver_vendas.select(
    "pedido_id", "data_pedido", "cliente_id", "produto", "quantidade", "valor_total", "status"
)
dim_cliente.write.mode("overwrite").saveAsTable(f"{GOLD}.labelpack_dim_cliente")
fato_vendas.write.mode("overwrite").saveAsTable(f"{GOLD}.labelpack_fato_vendas")

base = (
    fato_vendas.filter("status = 'FATURADO'")
    .join(dim_cliente, "cliente_id", "left")
    .withColumn("regiao", F.coalesce("regiao", F.lit("SEM REGIAO")))
)
gold = (
    base.groupBy("regiao")
    .agg(F.sum("valor_total").alias("receita_faturada"))
    .withColumn("mes_referencia", F.lit(MES_REFERENCIA))
    .orderBy(F.desc("receita_faturada"))
)
gold.write.mode("overwrite").saveAsTable(f"{GOLD}.labelpack_receita_regiao")
display(gold)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconciliação com o financeiro

# COMMAND ----------

financeiro = (
    spark.read.option("header", True).csv(f"{BASE}/fechamento_financeiro_outubro.csv")
    .withColumn("receita_financeiro", F.col("receita_faturada").cast("decimal(18,2)"))
    .select("regiao", "receita_financeiro")
)
original = (
    spark.read.option("header", True).csv(f"{BASE}/relatorio_vendas_outubro.csv")
    .withColumn("receita_original", F.col("receita_faturada").cast("decimal(18,2)"))
    .select("regiao", "receita_original")
)
reconciliacao = (
    gold.select("regiao", F.col("receita_faturada").alias("receita_corrigida"))
    .join(original, "regiao", "full")
    .join(financeiro, "regiao", "full")
    .withColumn("diferenca", F.col("receita_corrigida") - F.col("receita_financeiro"))
    .withColumn("diferenca_pct", F.round(F.col("diferenca") / F.col("receita_financeiro") * 100, 2))
    .orderBy("regiao")
)
reconciliacao.write.mode("overwrite").saveAsTable(f"{MONITORAMENTO}.labelpack_reconciliacao")
display(reconciliacao)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controles de publicação
# MAGIC
# MAGIC FALHA bloqueia o envio do relatório. AVISO registra e segue.

# COMMAND ----------

ZERO = Decimal("0")
faturadas = silver_vendas.filter("status = 'FATURADO'")
controles = []


def controle(nome, problema, severidade, detalhe, valor=ZERO):
    resultado = severidade if problema else "OK"
    controles.append((nome, resultado, detalhe, valor or ZERO))


def soma(df):
    return df.agg(F.sum("valor_total")).first()[0] or ZERO


dias = [r.dia.isoformat() for r in dias_sem_arquivo.collect()]
controle("arquivo_diario_completo", dias, "FALHA", "dias sem arquivo: " + (", ".join(dias) or "nenhum"))

fora_do_arquivo = vendas_tipadas.filter(
    F.date_format("data_pedido", "yyyyMMdd") != F.regexp_extract("arquivo", r"vendas_(\d{8})", 1)
).count()
controle("data_do_pedido_igual_ao_arquivo", fora_do_arquivo, "FALHA", f"{fora_do_arquivo} linhas")

fora_do_mes = vendas_tipadas.filter(F.date_format("data_pedido", "yyyy-MM") != MES_REFERENCIA).count()
controle("pedido_dentro_do_mes", fora_do_mes, "FALHA", f"{fora_do_mes} linhas")

status_desconhecido = vendas_tipadas.filter(~F.col("status").isin(STATUS_VALIDOS)).count()
controle("status_conhecido", status_desconhecido, "FALHA", f"{status_desconhecido} linhas fora de {STATUS_VALIDOS}")

fora_do_padrao = vendas_tipadas.filter(F.col("status") != F.col("status_original"))
controle(
    "status_no_padrao_do_erp", fora_do_padrao.count(), "AVISO",
    f"{fora_do_padrao.count()} linhas normalizadas para maiúsculo",
    soma(fora_do_padrao.filter("status = 'FATURADO'")),
)

descartadas = vendas_tipadas.count() - silver_vendas.count()
controle(
    "pedido_unico", descartadas, "AVISO",
    f"{descartadas} linhas repetidas descartadas, reenvio substitui o original",
    soma(vendas_tipadas.filter("status = 'FATURADO'")) - soma(faturadas),
)

repetido_sem_reenvio = (
    vendas_tipadas.filter(~F.col("reenvio"))
    .groupBy("pedido_id").agg(F.countDistinct("arquivo").alias("arquivos"))
    .filter("arquivos > 1").count()
)
controle("pedido_repetido_sem_reenvio", repetido_sem_reenvio, "FALHA", f"{repetido_sem_reenvio} pedidos")

clientes_duas_regioes = [
    r.cliente_id for r in
    bronze_clientes.groupBy("cliente_id").agg(F.countDistinct("regiao").alias("n")).filter("n > 1").collect()
]
controle(
    "cliente_com_uma_regiao", clientes_duas_regioes, "AVISO",
    f"{len(clientes_duas_regioes)} clientes: {', '.join(sorted(clientes_duas_regioes))}",
)

sem_regiao = base.filter("regiao = 'SEM REGIAO'")
controle("venda_com_regiao", sem_regiao.count(), "FALHA", f"{sem_regiao.count()} vendas", soma(sem_regiao))

regioes_fora = [r.regiao for r in reconciliacao.filter(F.abs("diferenca_pct") > TOLERANCIA_PCT).collect()]
controle(
    "reconciliacao_financeiro", regioes_fora, "FALHA",
    f"regiões acima de {TOLERANCIA_PCT}%: " + (", ".join(regioes_fora) or "nenhuma"),
    reconciliacao.agg(F.sum("diferenca")).first()[0],
)

df_controles = (
    spark.createDataFrame(controles, "controle string, resultado string, detalhe string, valor decimal(18,2)")
    .withColumn("mes_referencia", F.lit(MES_REFERENCIA))
    .withColumn("executado_em", F.current_timestamp())
)
df_controles.write.mode("append").saveAsTable(f"{MONITORAMENTO}.labelpack_controles")
display(df_controles)

# COMMAND ----------

falhas = [c[0] for c in controles if c[1] == "FALHA"]
if falhas:
    mensagem = f"Publicação bloqueada. Controles com FALHA: {', '.join(falhas)}"
    if dbutils.widgets.get("bloquear_em_falha") == "sim":
        raise RuntimeError(mensagem)
    print(mensagem)
else:
    print("Controles aprovados. Relatório liberado para a área comercial.")

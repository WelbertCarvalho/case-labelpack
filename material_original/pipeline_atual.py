"""
Pipeline atual do relatório de vendas por região.
Roda todo dia 1 às 7h e gera o relatório do mês anterior.
Autor: equipe anterior (sem documentação adicional)
"""
import glob
import pandas as pd

arquivos = glob.glob("vendas/vendas_*.csv")
vendas = pd.concat([pd.read_csv(a) for a in arquivos], ignore_index=True)

vendas = vendas[vendas["status"] == "FATURADO"]

clientes = pd.read_csv("clientes.csv")
base = vendas.merge(clientes, on="cliente_id", how="left")

relatorio = (base.groupby("regiao", as_index=False)["valor_total"].sum()
                 .rename(columns={"valor_total": "receita_faturada"})
                 .sort_values("receita_faturada", ascending=False))

relatorio.to_csv("relatorio_vendas_outubro.csv", index=False, float_format="%.2f")
print(relatorio)

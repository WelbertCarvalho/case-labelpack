# Case Técnico: Relatório de Vendas LabelPack

A empresa e os dados são fictícios. Você acabou de assumir a sustentação de dados da LabelPack, fabricante de rótulos, e recebeu o e-mail abaixo no primeiro dia.

> **De:** Marina Duarte, Gerente Comercial
> **Assunto:** Relatório de vendas de outubro não bate com o financeiro
>
> Olá, seja bem-vindo ao time.
>
> Já começo com um problema. O relatório de vendas por região de outubro, que sai todo dia 1, está bem abaixo do fechamento que o financeiro me mandou. A diferença passa de 15%, e em algumas regiões é ainda maior. Tenho reunião com a diretoria na semana que vem e preciso saber qual número está certo.
>
> A pessoa que montou esse processo saiu da empresa e não deixou documentação. O que sei é que o ERP manda um arquivo de vendas por dia e um script junta tudo para gerar o relatório.
>
> Preciso de três coisas: entender o que aconteceu, ter o número correto de outubro e ter segurança de que isso não vai se repetir em novembro.
>
> Ah, e o pessoal de TI comentou que a ideia é levar esses processos para o Databricks no ano que vem. Se tiver alguma recomendação nesse sentido, é bem-vinda.
>
> Obrigada,
> Marina

## Material

| Arquivo | Conteúdo |
| --- | --- |
| `vendas/` | Arquivos diários de vendas enviados pelo ERP em outubro |
| `clientes.csv` | Cadastro de clientes com a região |
| `pipeline_atual.py` | Script que gera o relatório hoje |
| `relatorio_vendas_outubro.csv` | Relatório gerado pelo script, o que a Marina recebeu |
| `fechamento_financeiro_outubro.csv` | Fechamento enviado pelo financeiro |

## Regras

Use a linguagem e a ferramenta que preferir, como Python, PySpark, SQL, DuckDB ou Databricks Free Edition. Uso de IA é permitido; diga no README como usou. Esforço esperado de 4 a 6 horas, entrega em até 5 dias corridos, por link de repositório Git.

## Preparação do ambiente

Escolha um dos dois caminhos. A escolha não conta ponto: o que vale é a lógica e a entrega.

**Opção A, recomendada: Databricks Free Edition**

1. Crie uma conta gratuita em https://www.databricks.com/learn/free-edition. Não precisa de cartão de crédito.
2. No menu Catalog, crie um volume (por exemplo `workspace.default.case_labelpack`) e faça upload do arquivo zip inteiro. A interface aceita arquivos, mas não pastas.
3. Num notebook, descompacte o zip dentro do próprio volume com o código abaixo.
4. Os arquivos ficam em `/Volumes/workspace/default/case_labelpack/case_LabelPack/`. Leia a partir daí em notebooks Python ou SQL.
5. Para rodar o `pipeline_atual.py` no Databricks, copie os arquivos para uma pasta temporária (por exemplo `/tmp`) ou altere o caminho de saída: o script grava o relatório na pasta corrente e sobrescreveria o original.
6. Para versionar, conecte um repositório GitHub em Workspace > Git folder, exporte os notebooks como `.py` ou `.ipynb`, ou use a Databricks CLI (`databricks workspace export`).

Código para o passo 3:

```python
import zipfile
zipfile.ZipFile("/Volumes/workspace/default/case_labelpack/case_LabelPack_dados.zip").extractall("/Volumes/workspace/default/case_labelpack/")
```

**Opção B: ambiente local**

1. Instale Python 3.10 ou superior.
2. Nesta pasta, rode `pip install -r requirements.txt` (pandas e DuckDB). PySpark local também é aceito, e exige Java 17.
3. O script `pipeline_atual.py` roda com `python pipeline_atual.py` a partir desta pasta.

**Reprodutibilidade:** o README deve explicar como executar a solução do zero. Quem usar Databricks inclui no repositório os notebooks exportados e prints da execução, já que o avaliador não tem acesso ao seu workspace.

**Limite do Free Edition:** a conta gratuita tem cota diária de computação. Se o SQL warehouse não ligar, rode as consultas num notebook serverless ou tente no dia seguinte. Não deixe a execução para a véspera da entrega.

## O repositório deve conter, no mínimo

1. Um README com o diagnóstico: cada problema encontrado, a evidência e o impacto em reais no relatório.
2. O pipeline corrigido, que gera o relatório de outubro a partir dos mesmos arquivos.
3. O relatório corrigido e uma explicação de qualquer diferença que ainda reste em relação ao financeiro.
4. Os controles que você colocaria para o problema não se repetir.
5. A resposta que você mandaria para a Marina, em até 15 linhas e sem jargão técnico.
6. Uma recomendação curta de como esse processo ficaria no Databricks.

Questões que você não conseguir responder com os dados devem aparecer no README como perguntas para a empresa. Na entrevista de devolutiva você vai apresentar o trabalho em 15 minutos, e parte da conversa será em inglês.

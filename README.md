Pipeline ETL — Aula 1: Desenvolvimento de Pipeline para ETL/ELT com Python - FIESC

Resumo

Este repositório contém um pipeline ETL em Python para demonstrar o tratamento de dados de vendas por filial. O objetivo é ler um CSV bruto (com problemas comuns de qualidade), limpar e transformar os dados e gerar artefatos processados prontos para análise.Estrutura do projeto


projeto/
dash/                  #inclusão de dashboards e relatórios
dados/
nao_processado/
vendas_filiais.csv        # arquivo bruto (input)
processado/
vendasfiliaisclean.csv  # dados tratados (output)
fatovendasmensal_filial.csv  # tabela fato agregada (output)
scripts/
aula1_etl_python.py      # script principal (ETL)
README.md                     # este arquivo
requirements.txt


Python 3.8 ou superior  
Bibliotecas Python:
pandas
numpy
Bibliotecas opcionais (para visualização/debug):
matplotlib
seaborn
Recomenda-se uso de ambiente virtual (venv, virtualenv ou conda)
Instalação rápida (ambiente)


Criar e ativar ambiente virtual:

Windows:
 python -m venv .venv
 .venv\Scripts\activate
macOS / Linux:
 python3 -m venv .venv
 source .venv/bin/activate

Instalar dependências básicas:
pip install pandas numpy
Instalar dependências opcionais (se desejar visualizações/notebook):
pip install matplotlib seaborn jupyterlab
Configuração de dados (caminhos)

Coloque o arquivo bruto em:
projeto/dados/naoprocessado/vendasfiliais.csvOs arquivos processados serão gravados em:
projeto/dados/processado/(O script scripts/processa_vendas_etl.py contém variáveis INPUTPATH e OUTPUTDIR que você pode ajustar para caminhos absolutos, ex.: C:\Users\Rodrigo...\projeto\dados\nao_processado¨D|Formato esperado do CSV de entrada


Nome do arquivo: vendas_filiais.csv  
Cabeçalho: datavenda;filial;produto;quantidade;valortotal  
Separador de campos: ; (ponto-e‑vírgula)  
Separador decimal: , (vírgula)  
Formato de data: DD/MM/YYYY  
Encoding recomendado: UTF‑8 (preferencialmente com BOM para evitar problemas no Excel)
Como executar


Confirme que o arquivo vendasfiliais.csv está em projeto/dados/naoprocessado/  
Execute o script (exemplo, assumindo organização acima):
python scripts/processavendasetl.py
Após execução, verifique os arquivos gerados em projeto/dados/processado/:

vendasfiliaisclean.csv
fatovendasmensal_filial.csv
Arquivos de saída — finalidade e diferenças

Esta seção explica de forma clara e direta o que cada arquivo processado representa, quando usar cada um e qual informação eles contêm.1) vendasfiliaisclean.csv (CAMADA TRATADA / "clean")
Finalidade:
Representa a camada de dados tratada e padronizada, pronta para auditoria, análises exploratórias e para servir de entrada a processos analíticos subsequentes.
Conteúdo e características:
Cada linha corresponde a uma transação original (registro) do arquivo bruto, após limpeza e padronização.
Colunas típicas: datavenda (datetime), anomes (YYYY-MM), filial (padronizada), produto, quantidade (numérico), valortotal (numérico), unitpriceest (estimativa), flags de imputação (ex.: flagbothmissing, flagvalormissing, flagquant_missing).
Mantém granularidade transacional (uma linha por evento de venda).
Preserva informações que permitem auditoria e reconciliação (ex.: flags que indicam registros onde imputação foi aplicada).
Quando usar:
Investigações detalhadas e auditorias (ex.: localizar e corrigir registros específicos).
Etapas intermediárias de transformações adicionais (enriquecimento, junção com dimensões).
Treinamento de modelos que precisem de granularidade de transação.
2) fatovendasmensal_filial.csv (CAMADA ANALÍTICA / "fato")
Finalidade:
Representa a tabela fato agregada, pronta para consumo direto por dashboards e relatórios gerenciais.
Conteúdo e características:
Cada linha corresponde a uma agregação por período (ano_mes) e filial.
Colunas típicas: anomes (YYYY-MM), filial, receitatotal (soma de valortotal), qtdtotal (soma de quantidade), registros (número de transações agregadas).
Tem granularidade agregada (resumo por mês e filial); é compacta e otimizada para consulta analítica e BI.
Quando usar:
Painéis gerenciais, KPIs e relatórios periódicos (ex.: receita mensal por filial).
Consultas rápidas de negócios sem necessidade de checar registros individuais.
Carregamento em ferramentas de BI (Power BI, Tableau) ou em um data warehouse como tabela fato.
Resumo prático das diferenças
Granularidade:
vendasfiliaisclean.csv = granular (transacional)
fatovendasmensal_filial.csv = agregado (mensal × filial)
Uso:
clean → auditoria, investigação, enriquecimento
fato → relatórios, dashboards, análises gerenciais
Informação salvaguardada:
clean → preserva flags e informações para auditoria
fato → resume números chave (receita, quantidade) para consumo analítico
Principais etapas do pipeline


Extract

Leitura do CSV bruto com pandas (sep=';', decimal=',').

Transform — limpeza e padronização

Conversão de data_venda para datetime (DD/MM/YYYY). Datas inválidas são convertidas para NaT.
Padronização de filial com .str.strip().str.upper() para remover espaços e uniformizar capitalização.
Conversão de quantidade e valor_total para numérico.
Tratamento de ausências:
Registros com ambas as colunas quantidade e valor_total ausentes são preenchidos com 0 e sinalizados (flag).
Ausências em apenas uma coluna são preenchidas com 0 e sinalizadas; recomenda‑se auditoria/manual imputação conforme política de negócio.
Remoção de registros sem data_venda válida ou sem filial.

Aggregate

Agregação por ano_mes e filial, calculando:
receita_total (soma de valor_total)
qtd_total (soma de quantidade)
registros (contagem de transações agregadas)

Load

Persistência dos dados tratados e da tabela fato em CSVs com separador ; e decimal , (encoding UTF‑8 com BOM).
Boas práticas e recomendações


Trocar prints por logging (módulo logging) para produção.
Incluir testes automatizados das transformações (pytest).
Versionar dados: salvar saídas com timestamp ou usar sistema de versionamento de dados.
Adotar orquestração (Airflow, Prefect, Dagster) para agendamento e monitoramento.
Para grandes volumes, avaliar Dask ou PySpark; considerar processamento em chunks.
Usar ferramentas de qualidade de dados (Great Expectations) para validar regras críticas.
Sugestões de extensão


Orquestração (Airflow/Prefect) e persistência em banco analítico (Postgres, Snowflake).
Implementar monitoramento e alertas (e.g., métricas de pipeline, SLA).
Criar notebooks interativos (Jupyter/Colab) para demonstração em sala.
Automatizar testes de qualidade e cobertura de dados.
Contato

Em caso de dúvidas ou para solicitar adaptações, contate: 

Prof. Rodrigo Garcia Brunini
Linkedin: www.linkedin.com/in/rgbrunini
Github: https://github.com/RGBRUNINI# FIESC_Desenvolvimento_de_Pipeline_Python
Mini Projeto: Trilha Analista de Dados e Visualização - Pipelines de Dados com Python (ETL/ELT)

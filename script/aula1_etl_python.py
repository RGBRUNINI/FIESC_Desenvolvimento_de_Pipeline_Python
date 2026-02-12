
# Pipeline ETL para o dataset de vendas 
# Aula 1: Desenvolvimento de Pipeline para ETL/ELT com Python - FIESC
# Autor: Prof. Rodrigo Garcia Brunini
# Repositorio Github: https://github.com/RGBRUNINI/FIESC_Desenvolvimento_de_Pipeline_Python.git


"""
Descrição:
    - Lê arquivo CSV bruto (formato pt-BR: separador ';', decimal ',')
    - Realiza limpeza e padronização:
        * conversão de datas
        * preenchimento de nulos para quantidade/valor_total (estratégia simples)
        * padronização de nomes de filiais
        * remoção de registros sem data ou filial válidos
    - Calcula colunas auxiliares (ano_mes)
    - Agrega receita e quantidade por filial e mês
    - Persiste arquivos processados na pasta de saída
Observações:
    - Em produção, preferir logging em vez de prints, testes mais robustos e validações.
    - Ajuste regras de imputação conforme política de negócio.
"""

import os
from pathlib import Path

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

# (Opcional) import para visualização rápida de checagem local
# import matplotlib.pyplot as plt

# -------------------------
# Configurações de caminho
# -------------------------
INPUT_PATH = Path(r"C:\Users\Rodrigo\Documents\Documentação\FIESC\projeto\dados\nao_processado\vendas_filiais.csv")
OUTPUT_DIR = Path(r"C:\Users\Rodrigo\Documents\Documentação\FIESC\projeto\dados\processado")

# Arquivos de saída (você pode ajustar nomes)
OUTPUT_CLEANED = OUTPUT_DIR / "vendas_filiais_clean.csv"
OUTPUT_AGGREGATED = OUTPUT_DIR / "fato_vendas_mensal_filial.csv"

# Cria diretório de saída se não existir
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# -------------------------
# Funções utilitárias
# -------------------------
def read_raw_csv(path: Path) -> pd.DataFrame:
    """
    Lê o CSV bruto considerando formato brasileiro.
    - separador: ';'
    - decimal: ','
    - encoding: utf-8 (se houver BOM, pandas costuma lidar bem)
    """
    df = pd.read_csv(path, sep=";", decimal=",", encoding="utf-8")
    return df


def standardize_filial(series: pd.Series) -> pd.Series:
    """
    Padroniza strings de filial:
    - remove espaços em excesso (strip)
    - converte para uppercase
    - normaliza acentuação se necessário (aqui mantemos acentos)
    """
    return series.astype(str).str.strip().str.upper()


def safe_to_numeric(series: pd.Series, fillna: float = 0.0, dtype=float) -> pd.Series:
    """
    Converte série para numérico, lidando com strings vazias e valores inválidos.
    Preenche NaN com valor definido.
    """
    coerced = pd.to_numeric(series, errors="coerce")
    return coerced.fillna(fillna).astype(dtype)


def parse_dates(df: pd.DataFrame, col: str = "data_venda") -> pd.DataFrame:
    """
    Converte coluna de data no formato DD/MM/YYYY para datetime.
    Registros com datas inválidas são convertidos para NaT (NaT será tratado posteriormente).
    """
    df[col] = pd.to_datetime(df[col], dayfirst=True, errors="coerce")
    return df


# -------------------------
# Passos do pipeline
# -------------------------
def extract(path: Path) -> pd.DataFrame:
    """Extração: leitura dos dados brutos."""
    print(f"Lendo dados brutos de: {path}")
    df_raw = read_raw_csv(path)
    print(f"Linhas lidas: {len(df_raw)}")
    return df_raw


def transform(df_raw: pd.DataFrame) -> pd.DataFrame:
    """
    Transformação: limpeza, padronização, conversões, validação mínima.
    Regras aplicadas:
      - Converter data_venda para datetime (invalidas -> NaT)
      - Padronizar filial (strip + upper)
      - Converter quantidade e valor_total para numérico, preencher NaNs com 0
      - Remover linhas sem data_venda ou sem filial válida
      - Criar coluna ano_mes (Período YYYY-MM para agregação)
      - Criar coluna unit_price (quando possível) apenas para inspeção (não usada na agregação)
    """
    df = df_raw.copy()
    print("Iniciando transformações...")

    # 1) Colunas esperadas (se alguma faltar, lançar erro explicativo)
    expected_cols = {"data_venda", "filial", "produto", "quantidade", "valor_total"}
    missing = expected_cols - set(df.columns)
    if missing:
        raise ValueError(f"Colunas faltando no arquivo de entrada: {missing}")

    # 2) Converter data
    df = parse_dates(df, "data_venda")
    print(f"Datas convertidas. Exemplos:\n{df['data_venda'].head(3)}")

    # 3) Padronizar filial
    df["filial"] = standardize_filial(df["filial"])
    print(f"Filiais padronizadas. Valores únicos (amostra): {df['filial'].unique()[:8]}")

    # 4) Tratar quantidade e valor_total (usando estratégia simples: preencher com 0)
    #    Em um cenário real, talvez você queira imputar por média, alertar, ou manter registro para auditoria.
    df["quantidade"] = safe_to_numeric(df["quantidade"], fillna=np.nan, dtype=float)
    df["valor_total"] = safe_to_numeric(df["valor_total"], fillna=np.nan, dtype=float)

    # 5) Marcar registros com falta de ambos quantidade e valor_total (poderiam ser excluídos ou revisados)
    both_missing_mask = df["quantidade"].isna() & df["valor_total"].isna()
    if both_missing_mask.any():
        n_both_missing = both_missing_mask.sum()
        print(f"Atenção: {n_both_missing} registros têm quantidade E valor_total ausentes. Serão preenchidos com 0 e sinalizados.")
        # Preenchimento conservador:
        df.loc[both_missing_mask, "quantidade"] = 0.0
        df.loc[both_missing_mask, "valor_total"] = 0.0
        df.loc[both_missing_mask, "flag_both_missing"] = True
    else:
        df["flag_both_missing"] = False

    # 6) Para valores com apenas uma coluna faltando, podemos imputar quantidade a partir de valor_total e preço médio do produto,
    #    ou imputar valor_total = quantidade * preço_unitário. Aqui vamos aplicar uma estratégia simples:
    #    - Se valor_total está ausente mas quantidade existe -> marcar e preencher com 0. (Mostrar mensagem)
    missing_val_total = df["valor_total"].isna() & df["quantidade"].notna()
    if missing_val_total.any():
        n = missing_val_total.sum()
        print(f"{n} registros têm valor_total ausente. Preenchendo com 0.0 (recomenda-se auditoria/manual imputação).")
        df.loc[missing_val_total, "valor_total"] = 0.0
        df.loc[missing_val_total, "flag_valor_missing"] = True
    else:
        df["flag_valor_missing"] = False

    missing_quantidade = df["quantidade"].isna() & df["valor_total"].notna()
    if missing_quantidade.any():
        n = missing_quantidade.sum()
        print(f"{n} registros têm quantidade ausente. Preenchendo com 0.0 (recomenda-se auditoria/manual imputação).")
        df.loc[missing_quantidade, "quantidade"] = 0.0
        df.loc[missing_quantidade, "flag_quant_missing"] = True
    else:
        df["flag_quant_missing"] = False

    # 7) Remover registros sem data (datas inválidas foram convertidas para NaT)
    n_before = len(df)
    df = df.dropna(subset=["data_venda", "filial"])
    n_after = len(df)
    removed = n_before - n_after
    if removed > 0:
        print(f"Removidos {removed} registros sem data_venda válida ou sem filial.")

    # 8) Converter quantidade para int quando aplicável (após preencher NaNs)
    #    Manter como inteiro se todos forem inteiros, senão float
    if (df["quantidade"] % 1 == 0).all():
        df["quantidade"] = df["quantidade"].astype(int)
    else:
        df["quantidade"] = df["quantidade"].astype(float)

    # 9) Criar coluna ano_mes para agregação (formato string 'YYYY-MM' ou Period)
    df["ano_mes"] = df["data_venda"].dt.to_period("M").astype(str)

    # 10) (Opcional) Estimar preço unitário quando ambas as infos existirem e quantidade > 0
    #      Cria coluna unit_price_media apenas para diagnóstico
    df["unit_price_est"] = np.where(
        (df["quantidade"] > 0),
        df["valor_total"] / df["quantidade"],
        np.nan
    )

    # 11) Reordenar colunas para leitura mais simples
    cols_order = [
        "data_venda", "ano_mes", "filial", "produto",
        "quantidade", "valor_total", "unit_price_est",
        "flag_both_missing", "flag_valor_missing", "flag_quant_missing"
    ]
    # In case some flags don't exist, keep only existing
    cols_existing = [c for c in cols_order if c in df.columns]
    df = df[cols_existing]

    print("Transformações concluídas.")
    return df


def aggregate(df: pd.DataFrame) -> pd.DataFrame:
    """
    Agregação: cria uma tabela fato com receita_total e qtd_total por ano_mes e filial.
    """
    print("Iniciando agregação por ano_mes e filial...")
    df_agg = (
        df.groupby(["ano_mes", "filial"], as_index=False)
          .agg(
              receita_total=("valor_total", "sum"),
              qtd_total=("quantidade", "sum"),
              registros=("data_venda", "count")
          )
    )

    # Opcional: ordenar por ano_mes e filial
    df_agg = df_agg.sort_values(["ano_mes", "filial"]).reset_index(drop=True)
    print(f"Agragação pronta. Linhas: {len(df_agg)}")
    return df_agg


def load(df_clean: pd.DataFrame, df_agg: pd.DataFrame, out_clean: Path, out_agg: Path):
    """
    Persistência dos dados processados:
      - CSV da camada tratada (clean)
      - CSV da tabela fato agregada
    Observação: grava com separador ';' e decimal ','
    """
    print(f"Gravando arquivos processados em: {out_clean.parent}")
    # Salvar camada tratada
    df_clean.to_csv(out_clean, sep=";", decimal=",", index=False, encoding="utf-8-sig")
    print(f"Arquivo de dados limpos salvo em: {out_clean} (sep=';', decimal=',')")

    # Salvar tabela fato agregada
    df_agg.to_csv(out_agg, sep=";", decimal=",", index=False, encoding="utf-8-sig")
    print(f"Arquivo de dados agregados salvo em: {out_agg} (sep=';', decimal=',')")


# -------------------------
# Execução principal
# -------------------------
def main():
    # 1) Extract
    df_raw = extract(INPUT_PATH)

    # 2) Transform
    df_clean = transform(df_raw)

    # 3) Aggregate
    df_agg = aggregate(df_clean)

    # -------------------------
    # Gráfico: Receita mensal por filial
    # -------------------------
    import matplotlib.pyplot as plt

    GRAFICO_DIR = Path(r"C:\Users\Rodrigo\Documents\Documentação\FIESC\projeto\grafico")
    GRAFICO_DIR.mkdir(parents=True, exist_ok=True)
    GRAFICO_PATH = GRAFICO_DIR / "receita_mensal_por_filial.png"

        # -------------------------
    # Gráfico: Receita total por filial
    # -------------------------

    df_plot = (
        df_agg
        .groupby("filial", as_index=False)
        .agg(receita_total=("receita_total", "sum"))
        .sort_values("receita_total", ascending=False)
    )

    plt.figure(figsize=(10, 6))
    plt.bar(df_plot["filial"], df_plot["receita_total"])
    plt.title("Receita Total por Filial")
    plt.xlabel("Filial")
    plt.ylabel("Receita Total")
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout()
    plt.savefig(GRAFICO_PATH, dpi=300)
    plt.close()


    # 4) Load
    load(df_clean, df_agg, OUTPUT_CLEANED, OUTPUT_AGGREGATED)

    print("Pipeline concluído com sucesso.")


# Visualizar os dados não processados e resultados processados 
if __name__ == "__main__":
    main()

    # Visualizar os dados não processados e resultados processados
    print("\nHead do CSV bruto (não processado):")
    print(pd.read_csv(INPUT_PATH, sep=";", decimal=",").head(20))

    print("\nHead do CSV de dados limpos:")
    print(pd.read_csv(OUTPUT_CLEANED, sep=";", decimal=",").head(20))

    print("\nHead do CSV de dados agregados:")
    print(pd.read_csv(OUTPUT_AGGREGATED, sep=";", decimal=",").head(20))


# Fim do script aula1_etl_python.py

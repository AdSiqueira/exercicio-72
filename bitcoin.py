from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import dag, task
from google.cloud import bigquery

from aula07 import fim_utc

TABELA_DESTINO = "exercicio-7.2-ALEXANDRE-DUARTE-SIQUEIRA"


@dag(dag_id=TABELA_DESTINO, schedule=None, catchup=False)
def pipeline():
    @task
    def extrair():
        url = "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart"
        parametros = {"vs_currency": "usd", "days": 8, "precision": 6}
        resposta = requests.get(url, params=parametros, timeout=5)
        resposta.raise_for_status()
        return resposta.json()

    @task
    def transformar(dados):
        fim = fim_utc()
        inicio = fim - timedelta(days=7)
        ultimo_preco = {}
        for instante, preco in sorted(dados["prices"]):
            dia = datetime.fromtimestamp(instante / 1000, timezone.utc).date()
            if inicio <= dia < fim:
                ultimo_preco[dia] = preco
        return [
            {"dia": dia.isoformat(), "preco_usd": preco}
            for dia, preco in sorted(ultimo_preco.items())
        ]

    @task
    def publicar(linhas):
        client = bigquery.Client(
            project="idp-airflow-lab-2026",
            location="us-central1"
        )
        configuracao = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
        job = client.load_table_from_json(
            linhas, TABELA_DESTINO, job_config=configuracao
        )
        job.result()

    dados = extrair()
    linhas = transformar(dados)
    publicar(linhas)


pipeline()

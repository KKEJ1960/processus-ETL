import csv
from datetime import datetime

from airflow.sdk import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# les 6 pays de la dimension (US n'en fait pas partie)
PAYS = ["FR", "DE", "GB", "ES", "IT", "BE"]


@dag(schedule="@daily", start_date=datetime(2026, 1, 1), catchup=False)
def dagetl():

    @task
    def creer_tables():
        base = PostgresHook(postgres_conn_id="postgres_dwh")
        base.run("""
            CREATE TABLE IF NOT EXISTS dim_mesure (
                id_mesure SERIAL PRIMARY KEY,
                nom VARCHAR(50) UNIQUE NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dim_pays (
                id_pays SERIAL PRIMARY KEY,
                code CHAR(2) UNIQUE NOT NULL
            );
            CREATE TABLE IF NOT EXISTS fait_mesure (
                id_mesure INT REFERENCES dim_mesure(id_mesure),
                id_pays INT REFERENCES dim_pays(id_pays),
                valeur BIGINT NOT NULL,
                PRIMARY KEY (id_mesure, id_pays)
            );
            INSERT INTO dim_mesure (nom) VALUES ('packet_size')
            ON CONFLICT DO NOTHING;
        """)
        for pays in PAYS:
            base.run(
                "INSERT INTO dim_pays (code) VALUES (%s) ON CONFLICT DO NOTHING",
                parameters=(pays,),
            )

    @task(retries=3)
    def extract():
        # "http" est le nom du service dans compose.yaml, peu importe le nombre d'instances
        http = HttpHook(method="GET", http_conn_id="http_source")
        return http.run("data.csv").text

    @task
    def transform(contenu):
        totaux = {}
        for ligne in csv.DictReader(contenu.splitlines()):
            pays = ligne["country"]
            taille = ligne["packet_size"]

            # on ignore les pays inconnus et les valeurs qui ne sont pas des nombres
            if pays not in PAYS or not taille.isdigit():
                print("ligne ignorée :", ligne)
                continue

            totaux[pays] = totaux.get(pays, 0) + int(taille)

        print("totaux :", totaux)
        return totaux

    @task
    def load(totaux):
        base = PostgresHook(postgres_conn_id="postgres_dwh")
        for pays, total in totaux.items():
            # si le total existe déjà on le met à jour, comme ça pas de doublon
            base.run(
                """
                INSERT INTO fait_mesure (id_mesure, id_pays, valeur)
                SELECT m.id_mesure, p.id_pays, %s
                FROM dim_mesure m, dim_pays p
                WHERE m.nom = 'packet_size' AND p.code = %s
                ON CONFLICT (id_mesure, id_pays)
                DO UPDATE SET valeur = EXCLUDED.valeur
                """,
                parameters=(total, pays),
            )

    contenu = extract()
    totaux = transform(contenu)
    creer_tables() >> load(totaux)


dagetl()
"""
Pipeline de ETL - Copas do Mundo FIFA (1930-2014)
Carga (Load) dos CSVs da área de staging (data/processed/) no Neo4j
usando o driver oficial em Python, constraints/índices e carga idempotente
em lotes (UNWIND + MERGE).
"""

import os
import time
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase

# Diretórios do projeto
BASE_DIR = Path(__file__).resolve().parent.parent
PROCESSED_DIR = BASE_DIR / "data" / "processed"

# Tamanho do lote por transação
BATCH_SIZE = 1000


def ler_registros(arquivo: str, colunas_texto: list[str] | None = None) -> list[dict]:
    """Lê um CSV de staging e converte para lista de dicionários com tipos nativos Python."""
    df = pd.read_csv(PROCESSED_DIR / arquivo, encoding="utf-8")
    colunas_texto = colunas_texto or []
    for col in colunas_texto:
        if col in df.columns:
            df[col] = df[col].fillna("").astype(str)

    # Garante conversão de NaN remanescentes para None
    df = df.where(pd.notna(df), None)
    registros = df.to_dict(orient="records")

    # Converte eventuais escalares numpy para tipos nativos do Python
    convertidos = []
    for reg in registros:
        convertidos.append({
            k: (v.item() if hasattr(v, "item") else v)
            for k, v in reg.items()
        })
    return convertidos


def executar_em_lotes(driver, database: str, query: str, registros: list[dict], descricao: str) -> None:
    """Envia registros em lotes parametrizados ($lote) via driver.execute_query"""
    total = len(registros)
    for inicio in range(0, total, BATCH_SIZE):
        lote = registros[inicio : inicio + BATCH_SIZE]
        driver.execute_query(query, lote=lote, database_=database)
    print(f"  [OK] {descricao:<40} ({total:>6} registros processados)")


def criar_constraints_e_indices(driver, database: str) -> None:
    """Cria constraints de unicidade e índices nos pontos de entrada"""
    comandos = [
        # Constraints de unicidade 
        "CREATE CONSTRAINT edicao_ano IF NOT EXISTS FOR (e:Edicao) REQUIRE e.ano IS UNIQUE",
        "CREATE CONSTRAINT selecao_sigla IF NOT EXISTS FOR (s:Selecao) REQUIRE s.sigla IS UNIQUE",
        "CREATE CONSTRAINT estadio_id IF NOT EXISTS FOR (e:Estadio) REQUIRE e.idEstadio IS UNIQUE",
        "CREATE CONSTRAINT partida_id IF NOT EXISTS FOR (p:Partida) REQUIRE p.matchId IS UNIQUE",
        "CREATE CONSTRAINT jogador_id IF NOT EXISTS FOR (j:Jogador) REQUIRE j.idJogador IS UNIQUE",
        "CREATE CONSTRAINT tecnico_id IF NOT EXISTS FOR (t:Tecnico) REQUIRE t.idTecnico IS UNIQUE",
        # Índices secundários nos principais pontos de entrada de consultas
        "CREATE INDEX selecao_nome IF NOT EXISTS FOR (s:Selecao) ON (s.nome)",
        "CREATE INDEX jogador_nome IF NOT EXISTS FOR (j:Jogador) ON (j.nome)",
        "CREATE INDEX partida_tipo_fase IF NOT EXISTS FOR (p:Partida) ON (p.tipoFase)",
        "CREATE INDEX estadio_cidade IF NOT EXISTS FOR (e:Estadio) ON (e.cidade)",
    ]
    for cypher in comandos:
        driver.execute_query(cypher, database_=database)
    print(f"  [OK] {len(comandos)} constraints e índices verificados/criados.")


def carregar_grafo() -> None:
    load_dotenv(BASE_DIR / ".env")

    uri = os.getenv("NEO4J_URI", "neo4j://127.0.0.1:7687")
    user = os.getenv("NEO4J_USER", "neo4j")
    password = os.getenv("NEO4J_PASSWORD", "senha1234")
    database = os.getenv("NEO4J_DATABASE", "neo4j")

    inicio_total = time.perf_counter()
    print(f"Conectando ao Neo4j em {uri} (database='{database}')...")

    driver = GraphDatabase.driver(uri, auth=(user, password))
    try:
        driver.verify_connectivity()
        print("Conexão estabelecida com sucesso!\n")

        # 1. Constraints e índices
        print("1. Criando constraints e índices...")
        criar_constraints_e_indices(driver, database)

        # 2. Carga de Nós
        print("\n2. Carregando nós...")

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (e:Edicao {ano: row.ano})
            SET e.paisSede = row.paisSede,
                e.totalGols = row.totalGols,
                e.selecoesQualificadas = row.selecoesQualificadas,
                e.partidasDisputadas = row.partidasDisputadas,
                e.publicoTotal = row.publicoTotal
            """,
            ler_registros("edicoes.csv", ["paisSede"]),
            "Nós :Edicao",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (s:Selecao {sigla: row.sigla})
            SET s.nome = row.nome
            """,
            ler_registros("selecoes.csv", ["sigla", "nome"]),
            "Nós :Selecao",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (e:Estadio {idEstadio: row.idEstadio})
            SET e.nome = row.nome,
                e.cidade = row.cidade
            """,
            ler_registros("estadios.csv", ["idEstadio", "nome", "cidade"]),
            "Nós :Estadio",
        )

        partidas = ler_registros(
            "partidas.csv",
            ["idEstadio", "dataHora", "fase", "tipoFase", "formaVitoria", "condicaoVitoria", "arbitro"],
        )
        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (p:Partida {matchId: row.matchId})
            SET p.ano = row.ano,
                p.dataHora = CASE WHEN row.dataHora <> '' THEN localdatetime(row.dataHora) ELSE null END,
                p.fase = row.fase,
                p.tipoFase = row.tipoFase,
                p.golsMandante = row.golsMandante,
                p.golsVisitante = row.golsVisitante,
                p.totalGols = row.totalGols,
                p.publico = row.publico,
                p.formaVitoria = row.formaVitoria,
                p.condicaoVitoria = row.condicaoVitoria,
                p.arbitro = row.arbitro
            """,
            partidas,
            "Nós :Partida",
        )

        jogadores = ler_registros("jogadores.csv", ["idJogador", "nome", "siglaSelecao"])
        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (j:Jogador {idJogador: row.idJogador})
            SET j.nome = row.nome
            """,
            jogadores,
            "Nós :Jogador",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MERGE (t:Tecnico {idTecnico: row.idTecnico})
            SET t.nome = row.nome,
                t.pais = row.pais
            """,
            ler_registros("tecnicos.csv", ["idTecnico", "nome", "pais"]),
            "Nós :Tecnico",
        )

        # 3. Carga de Relacionamentos
        print("\n3. Carregando relacionamentos...")

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (p:Partida {matchId: row.matchId})
            MATCH (e:Edicao {ano: row.ano})
            MERGE (p)-[:DISPUTADA_EM]->(e)
            """,
            partidas,
            "(:Partida)-[:DISPUTADA_EM]->(:Edicao)",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (p:Partida {matchId: row.matchId})
            MATCH (est:Estadio {idEstadio: row.idEstadio})
            MERGE (p)-[:REALIZADA_EM]->(est)
            """,
            partidas,
            "(:Partida)-[:REALIZADA_EM]->(:Estadio)",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (j:Jogador {idJogador: row.idJogador})
            MATCH (s:Selecao {sigla: row.siglaSelecao})
            MERGE (j)-[:DEFENDEU]->(s)
            """,
            jogadores,
            "(:Jogador)-[:DEFENDEU]->(:Selecao)",
        )

        # Pódio: um MERGE estático por colocação
        podio_todos = ler_registros("rel_podio.csv", ["siglaSelecao", "tipoRel"])
        for tipo_rel in ["CAMPEA_DE", "VICE_DE", "TERCEIRO_DE", "QUARTO_DE"]:
            filtrados = [r for r in podio_todos if r["tipoRel"] == tipo_rel]
            executar_em_lotes(
                driver, database,
                f"""
                UNWIND $lote AS row
                MATCH (s:Selecao {{sigla: row.siglaSelecao}})
                MATCH (e:Edicao {{ano: row.ano}})
                MERGE (s)-[r:{tipo_rel}]->(e)
                SET r.colocacao = row.colocacao
                """,
                filtrados,
                f"(:Selecao)-[:{tipo_rel}]->(:Edicao)",
            )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (s:Selecao {sigla: row.siglaSelecao})
            MATCH (p:Partida {matchId: row.matchId})
            MERGE (s)-[r:JOGOU_EM]->(p)
            SET r.mando = row.mando,
                r.golsPro = row.golsPro,
                r.golsContra = row.golsContra,
                r.resultado = row.resultado
            """,
            ler_registros("rel_selecao_partida.csv", ["siglaSelecao", "mando", "resultado"]),
            "(:Selecao)-[:JOGOU_EM]->(:Partida)",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (v:Selecao {sigla: row.siglaVencedor})
            MATCH (p:Selecao {sigla: row.siglaPerdedor})
            MERGE (v)-[r:VENCEU {matchId: row.matchId}]->(p)
            SET r.ano = row.ano,
                r.fase = row.fase,
                r.tipoFase = row.tipoFase,
                r.placar = row.placar,
                r.formaVitoria = row.formaVitoria
            """,
            ler_registros(
                "rel_vitorias.csv",
                ["fase", "tipoFase", "siglaVencedor", "siglaPerdedor", "placar", "formaVitoria"],
            ),
            "(:Selecao)-[:VENCEU]->(:Selecao)",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (j:Jogador {idJogador: row.idJogador})
            MATCH (p:Partida {matchId: row.matchId})
            MERGE (j)-[r:ATUOU_EM {numCamisa: row.numCamisa}]->(p)
            SET r.siglaSelecao = row.siglaSelecao,
                r.ehTitular = row.ehTitular,
                r.papel = row.papel,
                r.posicao = row.posicao,
                r.gols = row.gols,
                r.golsPenalti = row.golsPenalti,
                r.golsContra = row.golsContra,
                r.cartoesAmarelos = row.cartoesAmarelos,
                r.cartoesVermelhos = row.cartoesVermelhos
            """,
            ler_registros("rel_atuacoes.csv", ["idJogador", "siglaSelecao", "papel", "posicao"]),
            "(:Jogador)-[:ATUOU_EM]->(:Partida)",
        )

        executar_em_lotes(
            driver, database,
            """
            UNWIND $lote AS row
            MATCH (t:Tecnico {idTecnico: row.idTecnico})
            MATCH (s:Selecao {sigla: row.siglaSelecao})
            MERGE (t)-[:DIRIGIU {ano: row.ano}]->(s)
            """,
            ler_registros("rel_tecnico_selecao.csv", ["idTecnico", "siglaSelecao"]),
            "(:Tecnico)-[:DIRIGIU]->(:Selecao)",
        )

        # 4. Auditoria final diretamente no Neo4j
        print("\n4. Validando totais no Neo4j...")
        nos_rec, _, _ = driver.execute_query(
            "MATCH (n) RETURN labels(n)[0] AS label, count(n) AS total ORDER BY label",
            database_=database,
        )
        rels_rec, _, _ = driver.execute_query(
            "MATCH ()-[r]->() RETURN type(r) AS tipo, count(r) AS total ORDER BY tipo",
            database_=database,
        )

        duracao = time.perf_counter() - inicio_total
        print("\n================ AUDITORIA DO GRAFO ================")
        total_nos = 0
        print("Nós por Label:")
        for r in nos_rec:
            print(f"  - :{r['label']:<15} : {r['total']:>6}")
            total_nos += r["total"]
        print(f"  TOTAL DE NÓS       : {total_nos:>6}")

        total_rels = 0
        print("\nRelacionamentos por Tipo:")
        for r in rels_rec:
            print(f"  - :{r['tipo']:<15} : {r['total']:>6}")
            total_rels += r["total"]
        print(f"  TOTAL DE ARESTAS   : {total_rels:>6}")
        print(f"\nCarga concluída em {duracao:.2f}s.")
        print("====================================================")

    finally:
        driver.close()


if __name__ == "__main__":
    carregar_grafo()
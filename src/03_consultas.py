"""
Pipeline de ETL - Copas do Mundo FIFA (1930-2014)
Execução de consultas analíticas e de grafo no Neo4j, exportação dos
resultados para output/ e validação de desempenho com PROFILE.
"""

import os
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase

BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = BASE_DIR / "output"

CONSULTAS = [
    (
        "01_ranking_campeas_podios",
        "Q1. Maiores campeãs e presenças em pódios (1930-2014)",
        """
        MATCH (s:Selecao)-[r:CAMPEA_DE|VICE_DE|TERCEIRO_DE|QUARTO_DE]->(e:Edicao)
        RETURN s.nome AS selecao,
               count(CASE WHEN type(r) = 'CAMPEA_DE' THEN 1 END) AS titulos,
               count(CASE WHEN type(r) = 'VICE_DE' THEN 1 END) AS vices,
               count(r) AS totalPodios,
               collect(CASE WHEN type(r) = 'CAMPEA_DE' THEN e.ano END) AS anosTitulos
        ORDER BY titulos DESC, vices DESC, totalPodios DESC
        LIMIT 10
        """,
    ),
    (
        "02_maiores_artilheiros",
        "Q2. Maiores artilheiros em Copas do Mundo (gols extraídos de Event)",
        """
        MATCH (j:Jogador)-[:DEFENDEU]->(s:Selecao)
        MATCH (j)-[r:ATUOU_EM]->(p:Partida)
        WITH j, s, sum(r.gols) AS totalGols, count(DISTINCT p) AS jogos
        WHERE totalGols > 0
        RETURN j.nome AS jogador,
               s.nome AS selecao,
               totalGols,
               jogos,
               round(toFloat(totalGols) / jogos, 2) AS mediaGols
        ORDER BY totalGols DESC, mediaGols DESC
        LIMIT 10
        """,
    ),
    (
        "03_carrascos_mata_mata",
        "Q3. Maiores carrascos em jogos de mata-mata",
        """
        MATCH (v:Selecao)-[r:VENCEU]->(p:Selecao)
        WHERE r.tipoFase = 'Mata-mata'
        WITH v, p, count(r) AS vitorias, collect(r.ano) AS anos
        WHERE vitorias >= 2
        RETURN v.nome AS vencedor,
               p.nome AS derrotado,
               vitorias,
               anos
        ORDER BY vitorias DESC, vencedor ASC
        LIMIT 10
        """,
    ),
    (
        "04_duplas_mais_jogos_juntos",
        "Q4. Duplas de titulares que mais atuaram juntas (padrão de coocorrência)",
        """
        MATCH (j1:Jogador)-[r1:ATUOU_EM]->(p:Partida)<-[r2:ATUOU_EM]-(j2:Jogador)
        WHERE r1.siglaSelecao = r2.siglaSelecao
          AND r1.ehTitular = true
          AND r2.ehTitular = true
          AND j1.idJogador < j2.idJogador
        WITH j1, j2, r1.siglaSelecao AS selecao, count(DISTINCT p) AS jogosJuntos
        RETURN j1.nome AS jogador1,
               j2.nome AS jogador2,
               selecao,
               jogosJuntos
        ORDER BY jogosJuntos DESC
        LIMIT 10
        """,
    ),
    (
        "05_menor_caminho_pele_messi",
        "Q5. Caminho mais curto entre gerações: Pelé até Messi (shortestPath)",
        """
        MATCH (j1:Jogador {idJogador: 'BRA_pele'})
        MATCH (j2:Jogador)-[:DEFENDEU]->(:Selecao {sigla: 'ARG'})
        WHERE toUpper(j2.nome) CONTAINS 'MESSI'
        WITH j1, j2 LIMIT 1
        MATCH p = shortestPath((j1)-[:ATUOU_EM*..16]-(j2))
        RETURN length(p) AS saltos,
               [n IN nodes(p) |
                 CASE
                   WHEN 'Jogador' IN labels(n) THEN n.nome
                   ELSE 'Copa ' + toString(n.ano) + ' (' + n.fase + ')'
                 END
               ] AS caminho
        """,
    ),
    (
        "06_tecnicos_multiplas_selecoes",
        "Q6. Técnicos que comandaram mais de uma seleção em Copas",
        """
        MATCH (t:Tecnico)-[r:DIRIGIU]->(s:Selecao)
        WITH t,
             count(DISTINCT s) AS qtdSelecoes,
             collect(DISTINCT s.nome) AS selecoes,
             count(r) AS edicoesDisputadas
        WHERE qtdSelecoes > 1
        RETURN t.nome AS tecnico,
               t.pais AS paisOrigem,
               qtdSelecoes,
               edicoesDisputadas,
               selecoes
        ORDER BY qtdSelecoes DESC, edicoesDisputadas DESC
        LIMIT 10
        """,
    ),
    (
        "07_estadios_e_finais_optional_match",
        "Q7. Estádios com mais jogos e finais recebidas (OPTIONAL MATCH)",
        """
        MATCH (e:Estadio)<-[:REALIZADA_EM]-(p:Partida)
        OPTIONAL MATCH (e)<-[:REALIZADA_EM]-(f:Partida {fase: 'Final'})
        RETURN e.nome AS estadio,
               e.cidade AS cidade,
               count(DISTINCT p) AS totalPartidas,
               count(DISTINCT f) AS finaisRecebidas,
               collect(DISTINCT f.ano) AS anosFinais
        ORDER BY totalPartidas DESC, finaisRecebidas DESC
        LIMIT 10
        """,
    ),
]


def extrair_metricas_profile(plano) -> tuple[int, list[str]]:
    """Percorre recursivamente o plano de execução retornado pelo PROFILE"""
    if not plano:
        return 0, []

    operador = plano.get("operatorType", "") if isinstance(plano, dict) else getattr(plano, "operator_type", "")
    db_hits = plano.get("dbHits", 0) if isinstance(plano, dict) else getattr(plano, "db_hits", 0)
    filhos = plano.get("children", []) if isinstance(plano, dict) else getattr(plano, "children", [])

    total_hits = int(db_hits or 0)
    operadores = [operador] if operador else []

    for filho in filhos:
        hits_f, ops_f = extrair_metricas_profile(filho)
        total_hits += hits_f
        operadores.extend(ops_f)

    return total_hits, operadores


def validar_profile(driver, database: str) -> pd.DataFrame:
    """Compara plano de execução com índice (NodeIndexSeek) vs. sem índice (NodeByLabelScan)."""
    testes = [
        (
            "Com índice (Selecao.nome)",
            "PROFILE MATCH (s:Selecao {nome: $nome})-[:JOGOU_EM]->(p:Partida) RETURN count(p) AS total",
            {"nome": "Brazil"},
        ),
        (
            "Sem índice (Partida.arbitro)",
            "PROFILE MATCH (p:Partida) WHERE p.arbitro CONTAINS $arbitro RETURN count(p) AS total",
            {"arbitro": "WEBB"},
        ),
    ]

    linhas = []
    for cenario, cypher, params in testes:
        records, summary, _ = driver.execute_query(cypher, parameters_=params, database_=database)
        total_hits, operadores = extrair_metricas_profile(summary.profile)
        op_busca = next(
            (op for op in reversed(operadores) if "Seek" in op or "Scan" in op),
            operadores[-1] if operadores else "N/A",
        )
        linhas.append({
            "cenario": cenario,
            "resultado": records[0]["total"] if records else 0,
            "operadorEntrada": op_busca,
            "totalDbHits": total_hits,
        })

    return pd.DataFrame(linhas)


def executar_consultas() -> None:
    load_dotenv(BASE_DIR / ".env")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    uri = os.getenv("NEO4J_URI", "neo4j://127.0.0.1:7687")
    user = os.getenv("NEO4J_USER", "neo4j")
    password = os.getenv("NEO4J_PASSWORD", "senha1234")
    database = os.getenv("NEO4J_DATABASE", "neo4j")

    driver = GraphDatabase.driver(uri, auth=(user, password))
    try:
        driver.verify_connectivity()
        print("Conectado ao Neo4j! Executando consultas analíticas...\n")

        for slug, titulo, cypher in CONSULTAS:
            records, _, keys = driver.execute_query(cypher, database_=database)
            df = pd.DataFrame([dict(r) for r in records], columns=keys)
            df.to_csv(OUTPUT_DIR / f"{slug}.csv", index=False, encoding="utf-8")

            print("=" * 72)
            print(titulo)
            print("=" * 72)
            if df.empty:
                print("(sem resultados)")
            else:
                print(df.to_string(index=False))
            print()

        # Comparativo de plano de execução (PROFILE)
        print("=" * 72)
        print("Q8. Análise de Plano de Execução (PROFILE): Índice vs. Label Scan")
        print("=" * 72)
        df_profile = validar_profile(driver, database)
        df_profile.to_csv(OUTPUT_DIR / "08_analise_profile.csv", index=False, encoding="utf-8")
        print(df_profile.to_string(index=False))
        print("\nTodos os 8 relatórios foram exportados para a pasta output/.")

    finally:
        driver.close()


if __name__ == "__main__":
    executar_consultas()
"""
Pipeline de ETL - Copas do Mundo FIFA (1930-2014)
Extração dos CSVs brutos (data/raw), limpeza/transformação e
exportação para a área de staging (data/processed) no formato de nós e
relacionamentos para carga no Neo4j
"""

import re
import unicodedata
from pathlib import Path
import pandas as pd

# Diretórios do projeto
BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"

# Correção de CharSet: caracteres U+FFFD gravados no CSV original
CORRECOES_TEXTO = {
    # Seleção
    "C\ufffdte d'Ivoire": "Côte d'Ivoire",
    # Estádios
    "Stade V\ufffdlodrome": "Stade Vélodrome",
    "Maracan\ufffd - Est\ufffddio Jornalista M\ufffdrio Filho": "Maracanã - Estádio Jornalista Mário Filho",
    "Nou Camp - Estadio Le\ufffdn": "Nou Camp - Estadio León",
    "Estadio Jos\ufffd Mar\ufffda Minella": "Estadio José María Minella",
    "Estadio Ol\ufffdmpico Chateau Carreras": "Estadio Olímpico Chateau Carreras",
    "Estadio Municipal de Bala\ufffddos": "Estadio Municipal de Balaídos",
    "Estadio Ol\ufffdmpico Universitario": "Estadio Olímpico Universitario",
    # Cidades
    "Malm\ufffd": "Malmö",
    "Norrk\ufffdPing": "Norrköping",
    "D\ufffdSseldorf": "Düsseldorf",
    "La Coru\ufffdA": "La Coruña",
    # Jogadores icônicos com encoding corrompido
    "PEL\ufffd (Edson Arantes do Nascimento)": "Pelé",
    "ROM\ufffdRIO (Rom\ufffdrio de Souza Faria)": "Romário",
    "M\ufffdLLER": "Müller",
    "\ufffdZIL": "Özil",
    "CA\ufffdIZARES": "Cañizares",
    "Hugo S\ufffdNCHEZ": "Hugo Sánchez",
    "Z\ufffd ROBERTO": "Zé Roberto",
    "SIM\ufffdO": "Simão",
    "GRO\ufffdKREUTZ": "Großkreutz",
    "G\ufffdTZE": "Götze",
    "H\ufffdWEDES": "Höwedes",
    "J\ufffd": "Jô",
    "SCH\ufffdRRLE": "Schürrle",
    "LUIS\ufffdO": "Luisão",
    "Z\ufffd CARLOS": "Zé Carlos",
    "GON\ufffdALVES": "Gonçalves",
    "MATTH\ufffdUS": "Matthäus",
    "H\ufffdSSLER": "Häßler",
}

CORRECOES_SELECAO = {
    "IR Iran": "Iran",
}

MAPA_POSICAO = {
    "GK": "Goleiro",
    "C": "Capitão",
    "GKC": "Goleiro e Capitão",
}


def limpar_texto(valor) -> str:
    """Limpeza de espaços, lixo HTML ('rn\">') e correção de CharSet"""
    if pd.isna(valor):
        return ""
    texto = str(valor).strip()
    texto = texto.replace('rn">', "")
    texto = re.sub(r"\s+", " ", texto)
    if texto in CORRECOES_TEXTO:
        texto = CORRECOES_TEXTO[texto]
    else:
        texto = texto.replace("\ufffd", "")
    return texto.strip()


def gerar_slug(texto: str) -> str:
    """Gera identificador estável sem acentos ou caracteres especiais"""
    normalizado = unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-zA-Z0-9]+", "_", normalizado.lower()).strip("_")


def classificar_fase(stage: str) -> str:
    """Classifica a fase da partida em Fase de Grupos ou Mata-mata"""
    s = str(stage).lower()
    if "group" in s or "preliminary" in s or "first round" in s:
        return "Fase de Grupos"
    return "Mata-mata"


def parse_datetime_iso(valor: str) -> str:
    """Conversão de Data/Hora (AAAA-MM-DDTHH:MM:SS)"""
    s = str(valor).strip()
    for fmt in ("%d %b %Y - %H:%M", "%d %B %Y - %H:%M"):
        try:
            return pd.to_datetime(s, format=fmt).strftime("%Y-%m-%dT%H:%M:%S")
        except ValueError:
            continue
    return ""


def extrair_vencedor_partida(row) -> tuple[str, str, str]:
    """
    determina (siglaVencedor, siglaPerdedor, formaVitoria)
    considerando tempo normal, prorrogação e disputa de pênaltis
    """
    gm = int(row["golsMandante"])
    gv = int(row["golsVisitante"])
    sm = row["siglaMandante"]
    sv = row["siglaVisitante"]
    cond = str(row["condicaoVitoria"]).strip()

    if gm > gv:
        forma = "Prorrogação" if "extra time" in cond.lower() else "Tempo Normal"
        return sm, sv, forma
    if gv > gm:
        forma = "Prorrogação" if "extra time" in cond.lower() else "Tempo Normal"
        return sv, sm, forma

    # Empate no placar - verificar disputa de penaltis no formato "(home - away)"
    m = re.search(r"\((\d+)\s*-\s*(\d+)\)", cond)
    if m and "penalties" in cond.lower():
        pen_m, pen_v = int(m.group(1)), int(m.group(2))
        if pen_m > pen_v:
            return sm, sv, f"Pênaltis ({pen_m}-{pen_v})"
        if pen_v > pen_m:
            return sv, sm, f"Pênaltis ({pen_v}-{pen_m})"

    return "", "", "Empate"


def extrair_eventos(event_str) -> tuple[int, int, int, int, int]:
    """
    Splitting da coluna Event em atributos atômicos:
    (gols, golsPenalti, golsContra, cartoesAmarelos, cartoesVermelhos)
    """
    if pd.isna(event_str) or not str(event_str).strip():
        return 0, 0, 0, 0, 0
    tokens = str(event_str).strip().split()
    gols_normais = sum(1 for t in tokens if re.match(r"^G\d+", t))
    gols_penalti = sum(1 for t in tokens if re.match(r"^P\d+", t))
    gols_contra = sum(1 for t in tokens if re.match(r"^W\d+", t))
    amarelos = sum(1 for t in tokens if re.match(r"^Y\d+", t))
    vermelhos = sum(1 for t in tokens if re.match(r"^(R|RSY)\d+", t))
    return gols_normais + gols_penalti, gols_penalti, gols_contra, amarelos, vermelhos


def separar_tecnico(coach_str: str) -> tuple[str, str]:
    """Splitting de 'CAUDRON Raoul (FRA)' em ('CAUDRON Raoul', 'FRA')"""
    texto = limpar_texto(coach_str)
    m = re.match(r"^(.+?)\s*\(([A-Z]{3})\)$", texto)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    return texto, "N/I"


def executar_etl() -> None:
    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    # 1. EXTRAÇÃO
    print("1. Extraindo CSVs brutos de data/raw/...")
    df_cups_raw = pd.read_csv(RAW_DIR / "WorldCups.csv", encoding="utf-8")
    df_matches_raw = pd.read_csv(RAW_DIR / "WorldCupMatches.csv", encoding="utf-8")
    df_players_raw = pd.read_csv(RAW_DIR / "WorldCupPlayers.csv", encoding="utf-8")

    # 2. TRANSFORMAÇÃO - EDIÇÕES (WorldCups.csv)
    print("2. Transformando Edições (WorldCups.csv)...")
    df_cups = df_cups_raw.copy()
    df_cups["publicoTotal"] = (
        df_cups["Attendance"].astype(str).str.replace(".", "", regex=False).astype(int)
    )

    df_edicoes = pd.DataFrame({
        "ano": df_cups["Year"].astype(int),
        "paisSede": df_cups["Country"].apply(limpar_texto),
        "totalGols": df_cups["GoalsScored"].astype(int),
        "selecoesQualificadas": df_cups["QualifiedTeams"].astype(int),
        "partidasDisputadas": df_cups["MatchesPlayed"].astype(int),
        "publicoTotal": df_cups["publicoTotal"],
    })

    # 3. TRANSFORMAÇÃO - PARTIDAS, SELEÇÕES E ESTÁDIOS (WorldCupMatches.csv)
    print("3. Limpando e transformando Partidas (WorldCupMatches.csv)...")
    linhas_nulas_matches = int(df_matches_raw.isna().all(axis=1).sum())
    df_m = df_matches_raw.dropna(how="all").copy()

    duplicatas_matches = int(df_m.duplicated().sum())
    df_m = df_m.drop_duplicates().copy()

    df_m["ano"] = df_m["Year"].astype(int)
    df_m["matchId"] = df_m["MatchID"].astype(int)
    df_m["dataHora"] = df_m["Datetime"].apply(parse_datetime_iso)
    df_m["fase"] = df_m["Stage"].apply(limpar_texto)
    df_m["tipoFase"] = df_m["fase"].apply(classificar_fase)
    df_m["estadio"] = df_m["Stadium"].apply(limpar_texto)
    df_m["cidade"] = df_m["City"].apply(limpar_texto)
    df_m["nomeMandante"] = df_m["Home Team Name"].apply(limpar_texto).replace(CORRECOES_SELECAO)
    df_m["nomeVisitante"] = df_m["Away Team Name"].apply(limpar_texto).replace(CORRECOES_SELECAO)
    df_m["siglaMandante"] = df_m["Home Team Initials"].str.strip()
    df_m["siglaVisitante"] = df_m["Away Team Initials"].str.strip()
    df_m["golsMandante"] = df_m["Home Team Goals"].astype(int)
    df_m["golsVisitante"] = df_m["Away Team Goals"].astype(int)
    df_m["totalGols"] = df_m["golsMandante"] + df_m["golsVisitante"]
    df_m["condicaoVitoria"] = df_m["Win conditions"].fillna("").apply(limpar_texto)
    df_m["publico"] = df_m["Attendance"].fillna(0).astype(int)
    df_m["arbitro"] = df_m["Referee"].apply(limpar_texto)

    resultados = df_m.apply(extrair_vencedor_partida, axis=1)
    df_m["siglaVencedor"] = [r[0] for r in resultados]
    df_m["siglaPerdedor"] = [r[1] for r in resultados]
    df_m["formaVitoria"] = [r[2] for r in resultados]

    # Nó: Seleções (consolidação Mandante + Visitante)
    s_home = df_m[["siglaMandante", "nomeMandante"]].rename(
        columns={"siglaMandante": "sigla", "nomeMandante": "nome"}
    )
    s_away = df_m[["siglaVisitante", "nomeVisitante"]].rename(
        columns={"siglaVisitante": "sigla", "nomeVisitante": "nome"}
    )
    df_selecoes = (
        pd.concat([s_home, s_away], ignore_index=True)
        .drop_duplicates(subset=["sigla"])
        .sort_values("sigla")
        .reset_index(drop=True)
    )

    # Relacionamento: Pódio (integração WorldCups <-> Seleções)
    mapa_nome_sigla = dict(zip(df_selecoes["nome"], df_selecoes["sigla"]))
    podio_rows = []
    for _, r in df_cups.iterrows():
        ano = int(r["Year"])
        for col, colocacao, tipo_rel in [
            ("Winner", 1, "CAMPEA_DE"),
            ("Runners-Up", 2, "VICE_DE"),
            ("Third", 3, "TERCEIRO_DE"),
            ("Fourth", 4, "QUARTO_DE"),
        ]:
            nome = limpar_texto(r[col])
            nome = CORRECOES_SELECAO.get(nome, nome)
            sigla = mapa_nome_sigla[nome]
            podio_rows.append({
                "siglaSelecao": sigla,
                "ano": ano,
                "colocacao": colocacao,
                "tipoRel": tipo_rel,
            })
    df_rel_podio = pd.DataFrame(podio_rows)

    # Nó: Estádios
    df_m["idEstadio"] = df_m.apply(lambda r: gerar_slug(f"{r['estadio']}_{r['cidade']}"), axis=1)
    df_estadios = (
        df_m[["idEstadio", "estadio", "cidade"]]
        .drop_duplicates(subset=["idEstadio"])
        .rename(columns={"estadio": "nome"})
        .sort_values("idEstadio")
        .reset_index(drop=True)
    )

    # Nó: Partidas
    df_partidas = df_m[[
        "matchId", "ano", "idEstadio", "dataHora", "fase", "tipoFase",
        "golsMandante", "golsVisitante", "totalGols", "publico",
        "formaVitoria", "condicaoVitoria", "arbitro"
    ]].reset_index(drop=True)

    # Relacionamento: (:Selecao)-[:JOGOU_EM]->(:Partida)
    jogou_m = pd.DataFrame({
        "siglaSelecao": df_m["siglaMandante"],
        "matchId": df_m["matchId"],
        "mando": "Mandante",
        "golsPro": df_m["golsMandante"],
        "golsContra": df_m["golsVisitante"],
        "resultado": df_m.apply(
            lambda r: "Vitória" if r["siglaVencedor"] == r["siglaMandante"]
            else ("Derrota" if r["siglaPerdedor"] == r["siglaMandante"] else "Empate"),
            axis=1,
        ),
    })
    jogou_v = pd.DataFrame({
        "siglaSelecao": df_m["siglaVisitante"],
        "matchId": df_m["matchId"],
        "mando": "Visitante",
        "golsPro": df_m["golsVisitante"],
        "golsContra": df_m["golsMandante"],
        "resultado": df_m.apply(
            lambda r: "Vitória" if r["siglaVencedor"] == r["siglaVisitante"]
            else ("Derrota" if r["siglaPerdedor"] == r["siglaVisitante"] else "Empate"),
            axis=1,
        ),
    })
    df_rel_selecao_partida = pd.concat([jogou_m, jogou_v], ignore_index=True)

    # Relacionamento: (:Selecao)-[:VENCEU]->(:Selecao)
    df_vit = df_m[df_m["siglaVencedor"] != ""].copy()
    df_rel_vitorias = pd.DataFrame({
        "matchId": df_vit["matchId"],
        "ano": df_vit["ano"],
        "fase": df_vit["fase"],
        "tipoFase": df_vit["tipoFase"],
        "siglaVencedor": df_vit["siglaVencedor"],
        "siglaPerdedor": df_vit["siglaPerdedor"],
        "placar": df_vit.apply(
            lambda r: f"{r['golsMandante']}x{r['golsVisitante']}"
            if r["siglaVencedor"] == r["siglaMandante"]
            else f"{r['golsVisitante']}x{r['golsMandante']}",
            axis=1,
        ),
        "formaVitoria": df_vit["formaVitoria"],
    }).reset_index(drop=True)

    # 4. TRANSFORMAÇÃO - JOGADORES, TÉCNICOS E ATUAÇÕES (WorldCupPlayers.csv)
    print("4. Limpando e transformando Jogadores e Técnicos (WorldCupPlayers.csv)...")
    duplicatas_players = int(df_players_raw.duplicated().sum())
    df_p = df_players_raw.drop_duplicates().copy()

    df_p["matchId"] = df_p["MatchID"].astype(int)
    df_p["siglaSelecao"] = df_p["Team Initials"].str.strip()
    df_p["nomeJogador"] = df_p["Player Name"].apply(limpar_texto)
    # Chave composta (seleção + slug) evita colisão de homônimos entre países distintos
    df_p["idJogador"] = df_p.apply(
        lambda r: f"{r['siglaSelecao']}_{gerar_slug(r['nomeJogador'])}", axis=1
    )
    df_p["ehTitular"] = df_p["Line-up"].str.strip().eq("S")
    df_p["papel"] = df_p["Line-up"].str.strip().map({"S": "Titular", "N": "Reserva"}).fillna("Não informado")
    df_p["numCamisa"] = df_p["Shirt Number"].fillna(0).astype(int)
    df_p["posicao"] = df_p["Position"].map(MAPA_POSICAO).fillna("Jogador de Linha")

    eventos = df_p["Event"].apply(extrair_eventos)
    df_p["gols"] = [e[0] for e in eventos]
    df_p["golsPenalti"] = [e[1] for e in eventos]
    df_p["golsContra"] = [e[2] for e in eventos]
    df_p["cartoesAmarelos"] = [e[3] for e in eventos]
    df_p["cartoesVermelhos"] = [e[4] for e in eventos]

    tecnicos = df_p["Coach Name"].apply(separar_tecnico)
    df_p["nomeTecnico"] = [t[0] for t in tecnicos]
    df_p["paisTecnico"] = [t[1] for t in tecnicos]
    df_p["idTecnico"] = df_p.apply(
        lambda r: gerar_slug(f"{r['nomeTecnico']}_{r['paisTecnico']}"), axis=1
    )

    # Junção com partidas para vincular o ano da edição
    df_p = df_p.merge(df_partidas[["matchId", "ano"]], on="matchId", how="inner")

    # Nó: Jogadores
    df_jogadores = (
        df_p[["idJogador", "nomeJogador", "siglaSelecao"]]
        .drop_duplicates(subset=["idJogador"])
        .rename(columns={"nomeJogador": "nome"})
        .sort_values("idJogador")
        .reset_index(drop=True)
    )

    # Nó: Técnicos
    df_tecnicos = (
        df_p[["idTecnico", "nomeTecnico", "paisTecnico"]]
        .drop_duplicates(subset=["idTecnico"])
        .rename(columns={"nomeTecnico": "nome", "paisTecnico": "pais"})
        .sort_values("idTecnico")
        .reset_index(drop=True)
    )

    # Relacionamento: (:Jogador)-[:ATUOU_EM]->(:Partida)
    df_rel_atuacoes = (
        df_p[[
            "idJogador", "matchId", "siglaSelecao", "ehTitular", "papel",
            "numCamisa", "posicao", "gols", "golsPenalti", "golsContra",
            "cartoesAmarelos", "cartoesVermelhos"
        ]]
        .drop_duplicates(subset=["idJogador", "matchId", "numCamisa"])
        .reset_index(drop=True)
    )

    # Relacionamento: (:Tecnico)-[:DIRIGIU]->(:Selecao)
    df_rel_tecnicos = (
        df_p[["idTecnico", "siglaSelecao", "ano"]]
        .drop_duplicates()
        .sort_values(["ano", "siglaSelecao"])
        .reset_index(drop=True)
    )

    # 5. EXPORTAÇÃO PARA ÁREA DE STAGING (data/processed/)
    print("5. Exportando CSVs tratados para data/processed/...")
    saidas = {
        "edicoes.csv": df_edicoes,
        "selecoes.csv": df_selecoes,
        "estadios.csv": df_estadios,
        "partidas.csv": df_partidas,
        "jogadores.csv": df_jogadores,
        "tecnicos.csv": df_tecnicos,
        "rel_podio.csv": df_rel_podio,
        "rel_selecao_partida.csv": df_rel_selecao_partida,
        "rel_vitorias.csv": df_rel_vitorias,
        "rel_atuacoes.csv": df_rel_atuacoes,
        "rel_tecnico_selecao.csv": df_rel_tecnicos,
    }

    for arquivo, df in saidas.items():
        df.to_csv(PROCESSED_DIR / arquivo, index=False, encoding="utf-8")

    # 6. RELATÓRIO DO ETL
    total_gols_partidas = int(df_partidas["totalGols"].sum())
    total_gols_eventos = int(df_rel_atuacoes["gols"].sum() + df_rel_atuacoes["golsContra"].sum())

    print("\n================ RELATÓRIO DO ETL ================")
    print(f"WorldCupMatches.csv : {len(df_matches_raw)} brutas -> -{linhas_nulas_matches} vazias, -{duplicatas_matches} duplicatas -> {len(df_partidas)} partidas")
    print(f"WorldCupPlayers.csv : {len(df_players_raw)} brutas -> -{duplicatas_players} duplicatas -> {len(df_rel_atuacoes)} atuações")
    print(f"Datas sem parse     : {(df_partidas['dataHora'] == '').sum()}")
    print(f"Reconciliação gols  : {total_gols_partidas} em Partidas vs {total_gols_eventos} extraídos de Event (incl. gols contra)")
    print("\nArquivos gerados em data/processed/:")
    for arquivo, df in saidas.items():
        print(f"  - {arquivo:<26} : {len(df):>6} linhas")
    print("==================================================")


if __name__ == "__main__":
    executar_etl()
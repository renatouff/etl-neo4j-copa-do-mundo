# ETL e Banco de Dados de Grafos (Neo4j) — Copas do Mundo FIFA (1930–2014)


O projeto implementa um pipeline completo de **ETL em Python (`pandas`)** integrado a um **Banco de Dados Orientado a Grafos (`Neo4j`)**, utilizando dados históricos reais das Copas do Mundo FIFA (1930 a 2014) obtidos no Kaggle.

---

## Como Executar o Projeto

### Pré-requisitos
- Python 3.12+ *(testado em Python 3.13)*
- Uma instância do **Neo4j 5+** (Docker, Neo4j Desktop ou AuraDB)

### Passo 1 — Subir o Neo4j (escolha uma opção)

**Opção A — Docker (1 comando):**
```bash
docker run --name neo4j-copa -p 7474:7474 -p 7687:7687 \
  -e NEO4J_AUTH=neo4j/senha1234 neo4j:5
```

**Opção B — Neo4j Desktop ou AuraDB:**
Inicie uma instância Neo4j 5+ com senha `senha1234` (ou ajuste as credenciais no arquivo `.env`).

### Passo 2 — Configurar ambiente Python e `.env`

```bash
# 1. Crie e ative o ambiente virtual
python -m venv .venv
# Windows (cmd):
.venv\Scripts\activate.bat
# Linux/macOS:
# source .venv/bin/activate

# 2. Instale as dependências
pip install -r requirements.txt

# 3. Crie o arquivo .env a partir do modelo
copy .env.example .env      # Windows
# cp .env.example .env      # Linux/macOS
```

Edite o `.env` caso sua URI, usuário ou senha do Neo4j sejam diferentes do padrão (`bolt://localhost:7687`, usuário `neo4j`, senha `senha1234`).

### Passo 3 — Executar o pipeline completo

```bash
python src/01_etl.py          # Gera os 11 CSVs tratados em data/processed/
python src/02_load_neo4j.py   # Cria constraints/índices e carrega o grafo no Neo4j
python src/03_consultas.py    # Roda as 8 consultas e exporta os resultados em output/
```

Opcionalmente, abra o **Neo4j Browser/Query** (`http://localhost:7474` ou aba *Query* no Neo4j Desktop) e execute os blocos de `cypher/consultas.cypher` para explorar o grafo visualmente.

---

## 1. Arquitetura e Fundamentação

O fluxo foi dividido em três etapas modulares, materializando uma **área de staging** (`data/processed/`) entre a origem bruta e a carga no banco de grafos:

```text
data/raw/ (3 CSVs brutos do Kaggle)
   │
   ▼  src/01_etl.py  (Extração, Limpeza, Transformação e Staging)
data/processed/ (11 CSVs tratados: 6 entidades + 5 relacionamentos)
   │
   ▼  src/02_load_neo4j.py  (Constraints, Índices e Carga em lote via Driver Oficial)
Neo4j (9.178 nós e 49.301 relacionamentos)
   │
   ▼  src/03_consultas.py  (Consultas Cypher analíticas, shortestPath e PROFILE)
output/ (8 relatórios CSV)
```

### Por que Neo4j (Grafos) neste domínio?
- **Interconectividade nativa:** relações como *jogadores que atuaram juntos*, *confrontos de mata-mata entre seleções* e *caminhos entre gerações* (`shortestPath`) exigem múltiplas autojunções custosas em SQL, mas são percorridas diretamente por ponteiros no Neo4j (*Index-Free Adjacency*).
- **Consistência:** diferente de bancos NoSQL focados em consistência eventual (BASE), o Neo4j oferece transações **ACID** em operações locais, garantindo integridade na carga via `MERGE` e constraints de unicidade.

---

## 2. Estrutura do Projeto

```text
etl-neo4j-copa-do-mundo/
├── data/
│   ├── raw/                        # 3 CSVs originais do Kaggle (WorldCups, WorldCupMatches, WorldCupPlayers)
│   └── processed/                  # 11 CSVs gerados pelo ETL (área de staging)
├── docs/
│   ├── esquema_grafo.png           # Visualização do esquema de nós e relacionamentos no Neo4j
│   ├── campanha_brasil_2002.png    # Grafo da campanha do Brasil na Copa de 2002
│   └── caminho_pele_messi.png      # Grafo do caminho mais curto entre Pelé e Messi
├── src/
│   ├── 01_etl.py                   # Extração, limpeza, transformações e auditoria
│   ├── 02_load_neo4j.py            # Criação de constraints/índices e carga idempotente no Neo4j
│   └── 03_consultas.py             # Execução das consultas Cypher, exportação e análise de PROFILE
├── cypher/
│   └── consultas.cypher            # Consultas analíticas e visuais prontas para o Neo4j Browser/Query
├── output/                         # Relatórios CSV gerados por 03_consultas.py
├── .env.example                    # Modelo de variáveis de ambiente para conexão ao Neo4j
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 3. Pipeline de ETL (`src/01_etl.py`)

Foram integradas **3 fontes distintas** (`WorldCups.csv`, `WorldCupMatches.csv` e `WorldCupPlayers.csv`), aplicando as seguintes transformações:

1. **Seleção:** descarte de **3.720 linhas inteiramente vazias** em `WorldCupMatches.csv`.
2. **Deduplicação:** remoção de **16 partidas** e **736 atuações** duplicadas exatas.
3. **Revisão de Formato e Limpeza:** remoção de lixo HTML (`rn">`), normalização de espaços, padronização de `IR Iran` → `Iran` e conversão de `Attendance` (`590.549` → inteiro).
4. **Conversão de CharSet:** correção de caracteres corrompidos (`U+FFFD`) em seleções (`Côte d'Ivoire`), estádios (`Maracanã`), cidades (`Malmö`, `Düsseldorf`, `La Coruña`) e jogadores (`Pelé`, `Romário`, `Müller`, `Özil`, entre outros).
5. **Conversão de Data/Hora:** padronização de `Datetime` (tratando meses abreviados e por extenso) para ISO 8601 (`AAAA-MM-DDTHH:MM:SS`).
6. **Splitting (Correção de Modelagem):** quebra da coluna multivalorada `Event` (ex.: `G43' P87' Y60'`) em contadores atômicos (`gols`, `golsPenalti`, `golsContra`, `cartoesAmarelos`, `cartoesVermelhos`) e separação de `Coach Name` (`"CAUDRON Raoul (FRA)"`) em `nome` e `pais`.
7. **Decodificação de Campos:** tradução de `Line-up` (`S`/`N` → `Titular`/`Reserva`) e `Position` (`GK`, `C`, `GKC`).
8. **Enriquecimento e Valores Derivados:** classificação de `tipoFase` (`Fase de Grupos` vs. `Mata-mata`), cálculo de `totalGols` e resolução de vencedor/perdedor incluindo prorrogação e pênaltis a partir de `Win conditions`.
9. **Junção e Chaves de Negócio:** integração das 3 tabelas por `Year`, `MatchID` e `Team Initials`, com geração de chaves únicas (`idEstadio`, `idJogador`, `idTecnico`).

### Auditoria do ETL
- `WorldCupMatches.csv`: 4.572 linhas brutas → **836 partidas válidas** (-3.720 vazias, -16 duplicatas).
- `WorldCupPlayers.csv`: 37.784 linhas brutas → **37.048 atuações válidas** (-736 duplicatas).
- **Reconciliação de gols:** **2.379 gols** somados nas partidas vs. **2.379 gols** extraídos da coluna `Event` (incluindo gols contra).

### Limitações Conhecidas da Fonte de Dados (Identificação de Entidade)
O dataset original do Kaggle (`WorldCupPlayers.csv`) não fornece um identificador único por atleta (`player_id`) nem data de nascimento. Para evitar colisões entre países, a chave `idJogador` combina a sigla da seleção com o nome normalizado (`sigla_slug`). Ainda assim, homônimos raros da **mesma seleção em décadas distintas** (como `DENILSON` pelo Brasil em 1966 e 2002) podem ser unificados no mesmo nó — reflexo direto do desafio clássico de **Identificação de Entidade** em dados reais sem chave global.

---

## 4. Modelagem do Grafo no Neo4j (`src/02_load_neo4j.py`)

A modelagem segue as convenções: **Labels em `PascalCase`**, **Relacionamentos em `MAIÚSCULAS_COM_SUBLINHADO`** (verbos na direção da seta) e **Propriedades em `camelCase`**.

### Nós (6 Labels — 9.178 nós)
- `:Edicao` (20) — `ano` *(UNIQUE)*, `paisSede`, `totalGols`, `selecoesQualificadas`, `partidasDisputadas`, `publicoTotal`
- `:Selecao` (82) — `sigla` *(UNIQUE)*, `nome` *(INDEX)*
- `:Estadio` (183) — `idEstadio` *(UNIQUE)*, `nome`, `cidade` *(INDEX)*
- `:Partida` (836) — `matchId` *(UNIQUE)*, `ano`, `dataHora`, `fase`, `tipoFase` *(INDEX)*, `golsMandante`, `golsVisitante`, `totalGols`, `publico`, `formaVitoria`, `condicaoVitoria`, `arbitro`
- `:Jogador` (7.722) — `idJogador` *(UNIQUE)*, `nome` *(INDEX)*
- `:Tecnico` (335) — `idTecnico` *(UNIQUE)*, `nome`, `pais`

### Relacionamentos (11 Tipos — 49.301 arestas)
- `(:Partida)-[:DISPUTADA_EM]->(:Edicao)` (836)
- `(:Partida)-[:REALIZADA_EM]->(:Estadio)` (836)
- `(:Selecao)-[:JOGOU_EM {mando, golsPro, golsContra, resultado}]->(:Partida)` (1.672)
- `(:Selecao)-[:VENCEU {matchId, ano, fase, tipoFase, placar, formaVitoria}]->(:Selecao)` (676)
- `(:Selecao)-[:CAMPEA_DE | :VICE_DE | :TERCEIRO_DE | :QUARTO_DE {colocacao}]->(:Edicao)` (80)
- `(:Jogador)-[:DEFENDEU]->(:Selecao)` (7.722)
- `(:Jogador)-[:ATUOU_EM {numCamisa, ehTitular, papel, posicao, gols, golsPenalti, golsContra, cartoesAmarelos, cartoesVermelhos}]->(:Partida)` (37.048)
- `(:Tecnico)-[:DIRIGIU {ano}]->(:Selecao)` (431)

### Estratégia de Carga
A carga utiliza o driver oficial `neo4j` em Python (`driver.execute_query` com queries parametrizadas `$lote`), processando lotes de 1.000 registros via `UNWIND` e **Destructive Merge** (`MERGE` + `SET`), o que torna a execução **idempotente** (reexecutar o script não duplica nós nem arestas).

---

## 5. Visualizações do Grafo no Neo4j

As consultas abaixo foram executadas diretamente no **Neo4j Desktop (aba Query)** e ilustram a estrutura do modelo e travessias reais sobre os dados carregados.

### Esquema Completo do Modelo (6 Labels e 11 Relacionamentos)

```cypher
CALL db.schema.visualization()
```

![Esquema do Grafo no Neo4j](docs/esquema_grafo.png)

### Campanha do Pentacampeonato do Brasil (2002)

Retorna todas as 7 partidas do Brasil na Copa de 2002 conectadas aos respectivos adversários (`JOGOU_EM`), estádios (`REALIZADA_EM`) e edição (`DISPUTADA_EM`):

```cypher
MATCH c1 = (s:Selecao {sigla: 'BRA'})-[:JOGOU_EM]->(p:Partida {ano: 2002})-[:DISPUTADA_EM]->(e:Edicao)
MATCH c2 = (p)-[:REALIZADA_EM]->(est:Estadio)
MATCH c3 = (adv:Selecao)-[:JOGOU_EM]->(p)
WHERE adv <> s
RETURN c1, c2, c3
```

![Campanha do Brasil na Copa de 2002](docs/campanha_brasil_2002.png)

### Caminho Mais Curto entre Gerações (`shortestPath`: Pelé → Messi)

Percorre exclusivamente arestas `:ATUOU_EM` para encontrar a menor cadeia de partidas e jogadores ligando Pelé a Lionel Messi:

```cypher
MATCH (j1:Jogador {idJogador: 'BRA_pele'})
MATCH (j2:Jogador)-[:DEFENDEU]->(:Selecao {sigla: 'ARG'})
WHERE toUpper(j2.nome) CONTAINS 'MESSI'
WITH j1, j2 LIMIT 1
MATCH p = shortestPath((j1)-[:ATUOU_EM*..16]-(j2))
RETURN p
```

![Caminho mais curto entre Pelé e Messi](docs/caminho_pele_messi.png)

---

## 6. Principais Resultados e Análise de Desempenho (`PROFILE`)

- **Maiores campeãs (Q1):** Brasil lidera com 5 títulos e 11 pódios, seguido por Itália (4 títulos) e Alemanha Ocidental/Alemanha (3 + 1 títulos).
- **Artilharia (Q2):** Klose (16), Ronaldo (15), Gerd Müller (14), Just Fontaine (13) e Pelé (12).
- **Carrascos em mata-mata (Q3):** Brasil × Chile (4 vitórias), França × Brasil (3) e Alemanha × Argentina (3).
- **Duplas mais entrosadas (Q4):** Grzegorz Lato e Wladyslaw Zmuda (POL, 20 jogos juntos como titulares), seguidos por Dunga e Taffarel (BRA, 18) e Cabrini e Scirea (ITA, 18).
- **Técnicos em múltiplas seleções (Q6):** Carlos Alberto Parreira (5 seleções em 6 edições) e Bora Milutinovic (5 seleções em 5 edições).
- **Estádios (`OPTIONAL MATCH`, Q7):** Estádio Azteca lidera com 19 partidas e 2 finais (1970 e 1986).

### Plano de Execução (`PROFILE` — Q8)

| Cenário | Resultado | Operador de Entrada | Total `dbHits` |
| :--- | :---: | :--- | :---: |
| Com índice (`Selecao.nome`) | 104 partidas | `NodeIndexSeek` | **314** |
| Sem índice (`Partida.arbitro`) | 6 partidas | `NodeByLabelScan` | **1.673** |

Mesmo retornando muito mais registros, a busca indexada (`NodeIndexSeek`) realizou **5,3x menos acessos ao banco (`dbHits`)** que a varredura completa do label (`NodeByLabelScan`).
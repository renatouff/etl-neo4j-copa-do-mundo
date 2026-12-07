// CONSULTAS CYPHER - COPAS DO MUNDO FIFA (1930-2014)

// Q1. Maiores campeãs e presenças em pódios
MATCH (s:Selecao)-[r:CAMPEA_DE|VICE_DE|TERCEIRO_DE|QUARTO_DE]->(e:Edicao)
RETURN s.nome AS selecao,
       count(CASE WHEN type(r) = 'CAMPEA_DE' THEN 1 END) AS titulos,
       count(CASE WHEN type(r) = 'VICE_DE' THEN 1 END) AS vices,
       count(r) AS totalPodios,
       collect(CASE WHEN type(r) = 'CAMPEA_DE' THEN e.ano END) AS anosTitulos
ORDER BY titulos DESC, vices DESC, totalPodios DESC
LIMIT 10;

// Q2. Maiores artilheiros em Copas do Mundo
MATCH (j:Jogador)-[:DEFENDEU]->(s:Selecao)
MATCH (j)-[r:ATUOU_EM]->(p:Partida)
WITH j, s, sum(r.gols) AS totalGols, count(DISTINCT p) AS jogos
WHERE totalGols > 0
RETURN j.nome AS jogador, s.nome AS selecao, totalGols, jogos,
       round(toFloat(totalGols) / jogos, 2) AS mediaGols
ORDER BY totalGols DESC, mediaGols DESC
LIMIT 10;

// Q3. Maiores carrascos em mata-mata
MATCH (v:Selecao)-[r:VENCEU]->(p:Selecao)
WHERE r.tipoFase = 'Mata-mata'
WITH v, p, count(r) AS vitorias, collect(r.ano) AS anos
WHERE vitorias >= 2
RETURN v.nome AS vencedor, p.nome AS derrotado, vitorias, anos
ORDER BY vitorias DESC, vencedor ASC
LIMIT 10;

// Q4. Duplas de titulares que mais atuaram juntas
MATCH (j1:Jogador)-[r1:ATUOU_EM]->(p:Partida)<-[r2:ATUOU_EM]-(j2:Jogador)
WHERE r1.siglaSelecao = r2.siglaSelecao
  AND r1.ehTitular = true
  AND r2.ehTitular = true
  AND j1.idJogador < j2.idJogador
WITH j1, j2, r1.siglaSelecao AS selecao, count(DISTINCT p) AS jogosJuntos
RETURN j1.nome AS jogador1, j2.nome AS jogador2, selecao, jogosJuntos
ORDER BY jogosJuntos DESC
LIMIT 10;

// Q5. Caminho mais curto entre gerações (Pelé -> Messi)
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
       ] AS caminho;

// Q6. Técnicos que dirigiram mais de uma seleção
MATCH (t:Tecnico)-[r:DIRIGIU]->(s:Selecao)
WITH t, count(DISTINCT s) AS qtdSelecoes,
     collect(DISTINCT s.nome) AS selecoes,
     count(r) AS edicoesDisputadas
WHERE qtdSelecoes > 1
RETURN t.nome AS tecnico, t.pais AS paisOrigem, qtdSelecoes, edicoesDisputadas, selecoes
ORDER BY qtdSelecoes DESC, edicoesDisputadas DESC
LIMIT 10;

// Q7. Estádios com mais partidas e finais recebidas (OPTIONAL MATCH)
MATCH (e:Estadio)<-[:REALIZADA_EM]-(p:Partida)
OPTIONAL MATCH (e)<-[:REALIZADA_EM]-(f:Partida {fase: 'Final'})
RETURN e.nome AS estadio, e.cidade AS cidade,
       count(DISTINCT p) AS totalPartidas,
       count(DISTINCT f) AS finaisRecebidas,
       collect(DISTINCT f.ano) AS anosFinais
ORDER BY totalPartidas DESC, finaisRecebidas DESC
LIMIT 10;

// Q8. Análise de plano de execução (PROFILE): com índice vs. sem índice
PROFILE
MATCH (s:Selecao {nome: 'Brazil'})-[:JOGOU_EM]->(p:Partida)
RETURN count(p) AS totalJogos;

PROFILE
MATCH (p:Partida)
WHERE p.arbitro CONTAINS 'WEBB'
RETURN count(p) AS totalJogos;

// ----------------------------------------------------------------------------
// CONSULTAS VISUAIS (rode no Neo4j Desktop -> Query para visualizar o grafo)
// ----------------------------------------------------------------------------

// Visual 0: Esquema completo do modelo (6 labels e 11 relacionamentos)
CALL db.schema.visualization();

// Visual 1: Campanha do Penta do Brasil (2002) - seleção, partidas, estádios e edição
MATCH c1 = (s:Selecao {sigla: 'BRA'})-[:JOGOU_EM]->(p:Partida {ano: 2002})-[:DISPUTADA_EM]->(e:Edicao)
MATCH c2 = (p)-[:REALIZADA_EM]->(est:Estadio)
MATCH c3 = (adv:Selecao)-[:JOGOU_EM]->(p)
WHERE adv <> s
RETURN c1, c2, c3;

// Visual 2: Grafo do caminho mais curto entre Pelé e Messi
MATCH (j1:Jogador {idJogador: 'BRA_pele'})
MATCH (j2:Jogador)-[:DEFENDEU]->(:Selecao {sigla: 'ARG'})
WHERE toUpper(j2.nome) CONTAINS 'MESSI'
WITH j1, j2 LIMIT 1
MATCH p = shortestPath((j1)-[:ATUOU_EM*..16]-(j2))
RETURN p;
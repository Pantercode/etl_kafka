-- =============================================================================
--  Consultas de exemplo — Data Warehouse (schema dw)
--  psql: docker compose exec postgres psql -U dw -d dw
-- =============================================================================

-- 1) Painel: último valor de cada indicador
SELECT fonte, indicador, unidade, data, round(valor::numeric, 4) AS valor
FROM dw.vw_indicadores_ultimo_valor
ORDER BY fonte, indicador;

-- 2) Selic meta x IPCA 12m x juro real (últimos 24 meses)
SELECT ano_mes,
       round(selic_meta_media_aa::numeric, 2) AS selic,
       round(ipca_12m_pct::numeric, 2)        AS ipca_12m,
       round(juro_real_selic_pct::numeric, 2) AS juro_real,
       regime_monetario
FROM dw.mart_juro_real
ORDER BY ano_mes DESC
LIMIT 24;

-- 3) Histórico SCD2 de uma dimensão
SELECT * FROM dw.vw_dim_indicador_historico;
SELECT simbolo, versao, nome, valid_from, valid_to, is_current
FROM dw.dim_moeda WHERE sk_moeda <> -1 ORDER BY simbolo, versao;

-- 4) Fatos usando a descrição VIGENTE NA ÉPOCA (point-in-time) x descrição ATUAL
SELECT f.data_referencia, d_epoca.nome AS nome_na_epoca, d_atual.nome AS nome_atual, f.valor
FROM dw.fato_indicador_economico f
JOIN dw.dim_indicador d_epoca ON d_epoca.sk_indicador = f.sk_indicador
JOIN dw.dim_indicador d_atual ON d_atual.fonte = f.fonte
                             AND d_atual.codigo_serie = f.codigo_serie
                             AND d_atual.is_current
WHERE f.codigo_serie = '432'
ORDER BY f.data_referencia DESC
LIMIT 20;

-- 5) PTAX: fechamento do dólar e volatilidade
SELECT data_cotacao, ptax_venda,
       round(volatilidade_21d_aa_pct::numeric, 2) AS vol_21d_aa,
       round(drawdown_pct::numeric, 2)            AS drawdown,
       tendencia
FROM dw.mart_cambio_volatilidade
WHERE simbolo = 'USD'
ORDER BY data_cotacao DESC
LIMIT 30;

-- 6) Comparação PTAX (BCB) x dólar comercial SGS x BRL/USD FRED
SELECT t.data,
       max(CASE WHEN f.codigo_serie = '1'       THEN f.valor END) AS dolar_sgs,
       max(CASE WHEN f.codigo_serie = 'DEXBZUS' THEN f.valor END) AS brl_usd_fred,
       (SELECT p.cotacao_venda FROM dw.vw_ptax_fechamento p
         WHERE p.simbolo = 'USD' AND p.data_cotacao = t.data)    AS ptax
FROM dw.fato_indicador_economico f
JOIN dw.dim_tempo t ON t.sk_data = f.sk_data
WHERE f.codigo_serie IN ('1', 'DEXBZUS')
GROUP BY t.data
ORDER BY t.data DESC
LIMIT 30;

-- 7) Cripto: candles de 1 minuto do BTC na última hora, por exchange
SELECT inicio_janela, exchange, abertura, maxima, minima, fechamento,
       round(volume::numeric, 4) AS volume, qtd_negocios,
       round(desequilibrio_fluxo::numeric, 3) AS desequilibrio
FROM dw.vw_ohlcv_ultima_hora
WHERE ativo_base = 'BTC'
ORDER BY inicio_janela DESC, exchange;

-- 8) Oportunidades de arbitragem entre exchanges
SELECT inicio_janela, ativo_base, preco_coinbase, preco_binance, preco_kraken,
       round(spread_pct::numeric, 4) AS spread_pct, exchange_mais_barata, exchange_mais_cara
FROM dw.mart_cripto_arbitragem
WHERE oportunidade_arbitragem
ORDER BY spread_pct DESC
LIMIT 20;

-- 9) Dominância e ranking diário dos criptoativos
SELECT data_snapshot, ranking_dia, simbolo, nome_ativo, faixa_ranking,
       round(fechamento::numeric, 2) AS fechamento_usd,
       round(dominancia_pct::numeric, 2) AS dominancia,
       round(retorno_diario_pct::numeric, 2) AS retorno_dia
FROM dw.mart_cripto_resumo_diario
WHERE data_snapshot = (SELECT max(data_snapshot) FROM dw.mart_cripto_resumo_diario)
ORDER BY ranking_dia;

-- 10) Rede Bitcoin: mempool e fluxo de transações
SELECT snapshot_ts, qtd_transacoes, round(blocos_pendentes_estimados::numeric, 1) AS blocos_pendentes,
       taxa_mais_rapida, taxa_economica
FROM dw.fato_mempool_btc ORDER BY snapshot_ts DESC LIMIT 20;

SELECT inicio_janela, qtd_transacoes, round(valor_total_btc::numeric, 2) AS btc_movimentado, qtd_baleias
FROM dw.agg_transacoes_btc_1min ORDER BY inicio_janela DESC LIMIT 30;

-- 11) Análise por calendário: média da Selic diária por trimestre
SELECT t.ano, t.trimestre, round(avg(f.valor)::numeric, 5) AS selic_diaria_media
FROM dw.fato_indicador_economico f
JOIN dw.dim_tempo t ON t.sk_data = f.sk_data
WHERE f.codigo_serie = '11'
GROUP BY t.ano, t.trimestre
ORDER BY t.ano, t.trimestre;

-- 12) Saúde dos dados
SELECT * FROM dw.vw_qualidade_ultima_execucao ORDER BY status DESC, tabela;

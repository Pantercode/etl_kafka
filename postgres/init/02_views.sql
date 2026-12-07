-- =============================================================================
--  Views semânticas para consumo (BI, notebooks, SQL ad-hoc)
-- =============================================================================
SET search_path TO dw;

-- Indicadores com descrição da versão da dimensão vigente NA DATA do fato
-- (a sk gravada no fato já aponta para a versão correta — point-in-time).
CREATE OR REPLACE VIEW vw_indicadores AS
SELECT t.data,
       t.ano, t.mes, t.nome_mes,
       d.fonte, d.codigo_serie, d.nome AS indicador, d.unidade, d.categoria, d.pais,
       d.versao AS versao_dimensao,
       f.valor, f.origem
FROM fato_indicador_economico f
JOIN dim_indicador d ON d.sk_indicador = f.sk_indicador
JOIN dim_tempo     t ON t.sk_data      = f.sk_data;

-- Último valor disponível de cada indicador
CREATE OR REPLACE VIEW vw_indicadores_ultimo_valor AS
SELECT DISTINCT ON (fonte, codigo_serie)
       fonte, codigo_serie, indicador, unidade, categoria, data, valor
FROM vw_indicadores
ORDER BY fonte, codigo_serie, data DESC;

-- Histórico de versões da dimensão SCD2 (auditoria de mudanças)
CREATE OR REPLACE VIEW vw_dim_indicador_historico AS
SELECT fonte, codigo_serie, versao, nome, descricao, unidade, categoria,
       valid_from, valid_to, is_current
FROM dim_indicador
WHERE sk_indicador <> -1
ORDER BY fonte, codigo_serie, versao;

-- PTAX de fechamento por dia (último boletim do dia)
CREATE OR REPLACE VIEW vw_ptax_fechamento AS
SELECT DISTINCT ON (f.simbolo, f.data_cotacao)
       f.data_cotacao, f.simbolo, m.nome AS moeda, f.tipo_boletim,
       f.cotacao_compra, f.cotacao_venda, f.spread_bps
FROM fato_cotacao_cambio f
JOIN dim_moeda m ON m.sk_moeda = f.sk_moeda
ORDER BY f.simbolo, f.data_cotacao, f.data_hora_cotacao DESC;

-- Candles da última hora
CREATE OR REPLACE VIEW vw_ohlcv_ultima_hora AS
SELECT *
FROM agg_ohlcv_cripto_1min
WHERE inicio_janela >= (now() AT TIME ZONE 'UTC') - INTERVAL '1 hour'
ORDER BY ativo_base, exchange, inicio_janela;

-- Resultado mais recente de cada regra de qualidade
CREATE OR REPLACE VIEW vw_qualidade_ultima_execucao AS
SELECT DISTINCT ON (tabela, regra)
       tabela, regra, dimensao, status, total_registros, qtd_violacoes,
       percentual_violacao, dt_carga AS executado_em
FROM qualidade_dados
ORDER BY tabela, regra, dt_carga DESC;

-- =============================================================================
--  Data Warehouse (camada de consumo) — schema "dw"
--  Populado pelo job spark/apps/publish_postgres.py a partir da camada gold.
--  Os nomes de colunas DEVEM corresponder aos DataFrames gold (o JDBC do
--  Spark insere por nome de coluna).
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS dw;
SET search_path TO dw;

-- -----------------------------------------------------------------------------
-- DIMENSÕES
-- -----------------------------------------------------------------------------
CREATE TABLE dim_tempo (
    sk_data          INTEGER PRIMARY KEY,
    data             DATE NOT NULL,
    ano              INTEGER,
    semestre         INTEGER,
    trimestre        INTEGER,
    mes              INTEGER,
    nome_mes         TEXT,
    ano_mes          TEXT,
    dia              INTEGER,
    dia_semana       INTEGER,
    nome_dia_semana  TEXT,
    semana_ano       INTEGER,
    dia_ano          INTEGER,
    fim_de_semana    BOOLEAN,
    dia_util         BOOLEAN,
    ultimo_dia_mes   BOOLEAN
);
COMMENT ON TABLE dim_tempo IS 'Dimensão calendário (2000-2035). sk_data = yyyyMMdd.';

CREATE TABLE dim_indicador (
    sk_indicador   BIGINT PRIMARY KEY,
    fonte          TEXT,
    codigo_serie   TEXT,
    nome           TEXT,
    descricao      TEXT,
    unidade        TEXT,
    periodicidade  TEXT,
    categoria      TEXT,
    pais           TEXT,
    hash_diff      TEXT,
    valid_from     TIMESTAMP,
    valid_to       TIMESTAMP,
    is_current     BOOLEAN,
    versao         INTEGER,
    dt_carga       TIMESTAMP
);
COMMENT ON TABLE dim_indicador IS 'SCD tipo 2. Chave natural (fonte, codigo_serie).';

CREATE TABLE dim_moeda (
    sk_moeda        BIGINT PRIMARY KEY,
    simbolo         TEXT,
    nome            TEXT,
    tipo_moeda      TEXT,
    descricao_tipo  TEXT,
    hash_diff       TEXT,
    valid_from      TIMESTAMP,
    valid_to        TIMESTAMP,
    is_current      BOOLEAN,
    versao          INTEGER,
    dt_carga        TIMESTAMP
);
COMMENT ON TABLE dim_moeda IS 'SCD tipo 2. Chave natural simbolo (moedas PTAX).';

CREATE TABLE dim_criptoativo (
    sk_criptoativo  BIGINT PRIMARY KEY,
    id_coingecko    TEXT,
    simbolo         TEXT,
    nome            TEXT,
    faixa_ranking   TEXT,
    hash_diff       TEXT,
    valid_from      TIMESTAMP,
    valid_to        TIMESTAMP,
    is_current      BOOLEAN,
    versao          INTEGER,
    dt_carga        TIMESTAMP
);
COMMENT ON TABLE dim_criptoativo IS 'SCD tipo 2. Chave natural id_coingecko; faixa_ranking rastreada.';

CREATE TABLE dim_exchange (
    sk_exchange      INTEGER PRIMARY KEY,
    codigo_exchange  TEXT,
    nome             TEXT,
    pais_sede        TEXT,
    tipo_conexao     TEXT,
    endpoint         TEXT,
    dt_carga         TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- FATOS
-- -----------------------------------------------------------------------------
CREATE TABLE fato_indicador_economico (
    sk_data          INTEGER,
    sk_indicador     BIGINT,
    fonte            TEXT,
    codigo_serie     TEXT,
    data_referencia  DATE,
    valor            DOUBLE PRECISION,
    origem           TEXT,
    evento_ts        TIMESTAMP,
    dt_carga         TIMESTAMP
);
CREATE INDEX ix_fie_indicador_data ON fato_indicador_economico (sk_indicador, sk_data);
COMMENT ON TABLE fato_indicador_economico IS 'Grão: 1 indicador x 1 data de referência.';

CREATE TABLE fato_cotacao_cambio (
    sk_data            INTEGER,
    sk_moeda           BIGINT,
    simbolo            TEXT,
    data_cotacao       DATE,
    data_hora_cotacao  TIMESTAMP,
    tipo_boletim       TEXT,
    cotacao_compra     DOUBLE PRECISION,
    cotacao_venda      DOUBLE PRECISION,
    paridade_compra    DOUBLE PRECISION,
    paridade_venda     DOUBLE PRECISION,
    spread             DOUBLE PRECISION,
    spread_bps         DOUBLE PRECISION,
    origem             TEXT,
    evento_ts          TIMESTAMP,
    dt_carga           TIMESTAMP
);
CREATE INDEX ix_fcc_moeda_data ON fato_cotacao_cambio (sk_moeda, sk_data);
COMMENT ON TABLE fato_cotacao_cambio IS 'Grão: 1 moeda x 1 boletim PTAX. data_hora_cotacao em UTC.';

CREATE TABLE fato_preco_cripto (
    sk_data             INTEGER,
    sk_criptoativo      BIGINT,
    id_coingecko        TEXT,
    simbolo             TEXT,
    moeda_cotacao       TEXT,
    preco               DOUBLE PRECISION,
    market_cap          DOUBLE PRECISION,
    volume_24h          DOUBLE PRECISION,
    variacao_24h_pct    DOUBLE PRECISION,
    market_cap_rank     INTEGER,
    ultima_atualizacao  TIMESTAMP,
    data_snapshot       DATE,
    origem              TEXT,
    evento_ts           TIMESTAMP,
    dt_carga            TIMESTAMP
);
CREATE INDEX ix_fpc_ativo_ts ON fato_preco_cripto (sk_criptoativo, ultima_atualizacao);
COMMENT ON TABLE fato_preco_cripto IS 'Snapshot periódico. Grão: ativo x moeda x atualização CoinGecko.';

CREATE TABLE fato_mempool_btc (
    sk_data                     INTEGER,
    snapshot_ts                 TIMESTAMP,
    qtd_transacoes              BIGINT,
    vsize_total                 BIGINT,
    taxas_totais_btc            DOUBLE PRECISION,
    altura_bloco                BIGINT,
    taxa_mais_rapida            DOUBLE PRECISION,
    taxa_meia_hora              DOUBLE PRECISION,
    taxa_uma_hora               DOUBLE PRECISION,
    taxa_economica              DOUBLE PRECISION,
    taxa_minima                 DOUBLE PRECISION,
    blocos_pendentes_estimados  DOUBLE PRECISION,
    origem                      TEXT,
    evento_ts                   TIMESTAMP,
    dt_carga                    TIMESTAMP
);
COMMENT ON TABLE fato_mempool_btc IS 'Snapshot periódico do mempool Bitcoin (mempool.space). Taxas em sat/vB.';

CREATE TABLE agg_ohlcv_cripto_1min (
    inicio_janela        TIMESTAMP,
    fim_janela           TIMESTAMP,
    sk_data              INTEGER,
    data_janela          DATE,
    exchange             TEXT,
    ativo_base           TEXT,
    moeda_cotacao        TEXT,
    abertura             DOUBLE PRECISION,
    maxima               DOUBLE PRECISION,
    minima               DOUBLE PRECISION,
    fechamento           DOUBLE PRECISION,
    volume               DOUBLE PRECISION,
    volume_nocional      DOUBLE PRECISION,
    vwap                 DOUBLE PRECISION,
    qtd_negocios         BIGINT,
    desequilibrio_fluxo  DOUBLE PRECISION,
    dt_carga             TIMESTAMP
);
CREATE INDEX ix_ohlcv ON agg_ohlcv_cripto_1min (ativo_base, exchange, inicio_janela);
COMMENT ON TABLE agg_ohlcv_cripto_1min IS 'Candles de 1 minuto calculados em streaming (watermark de 2 min).';

CREATE TABLE agg_transacoes_btc_1min (
    inicio_janela        TIMESTAMP,
    fim_janela           TIMESTAMP,
    sk_data              INTEGER,
    data_janela          DATE,
    qtd_transacoes       BIGINT,
    valor_total_btc      DOUBLE PRECISION,
    valor_medio_btc      DOUBLE PRECISION,
    valor_mediano_btc    DOUBLE PRECISION,
    maior_transacao_btc  DOUBLE PRECISION,
    bytes_total          BIGINT,
    qtd_baleias          BIGINT,
    dt_carga             TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- MARTS ANALÍTICOS
-- -----------------------------------------------------------------------------
CREATE TABLE mart_indicadores_variacao (
    sk_data                   INTEGER,
    fonte                     TEXT,
    codigo_serie              TEXT,
    nome                      TEXT,
    categoria                 TEXT,
    unidade                   TEXT,
    periodicidade             TEXT,
    pais                      TEXT,
    data_referencia           DATE,
    valor                     DOUBLE PRECISION,
    valor_anterior            DOUBLE PRECISION,
    variacao_absoluta         DOUBLE PRECISION,
    variacao_pct              DOUBLE PRECISION,
    media_movel_7             DOUBLE PRECISION,
    media_movel_30            DOUBLE PRECISION,
    desvio_padrao_30          DOUBLE PRECISION,
    zscore_30                 DOUBLE PRECISION,
    maximo_12m                DOUBLE PRECISION,
    minimo_12m                DOUBLE PRECISION,
    distancia_maximo_12m_pct  DOUBLE PRECISION,
    acumulado_12m_pct         DOUBLE PRECISION,
    percentil_historico       DOUBLE PRECISION,
    eh_ultimo_valor           BOOLEAN,
    dt_carga                  TIMESTAMP
);

CREATE TABLE mart_juro_real (
    ano_mes                TEXT,
    selic_meta_media_aa    DOUBLE PRECISION,
    cdi_medio_aa           DOUBLE PRECISION,
    ipca_12m_pct           DOUBLE PRECISION,
    juro_real_selic_pct    DOUBLE PRECISION,
    juro_real_cdi_pct      DOUBLE PRECISION,
    variacao_juro_real_pp  DOUBLE PRECISION,
    regime_monetario       TEXT,
    dt_carga               TIMESTAMP
);

CREATE TABLE mart_cambio_volatilidade (
    simbolo                  TEXT,
    data_cotacao             DATE,
    sk_data                  INTEGER,
    ptax_venda               DOUBLE PRECISION,
    ptax_compra              DOUBLE PRECISION,
    maxima_intradia          DOUBLE PRECISION,
    minima_intradia          DOUBLE PRECISION,
    qtd_boletins             BIGINT,
    retorno_log              DOUBLE PRECISION,
    retorno_pct              DOUBLE PRECISION,
    volatilidade_21d_aa_pct  DOUBLE PRECISION,
    volatilidade_63d_aa_pct  DOUBLE PRECISION,
    media_movel_21           DOUBLE PRECISION,
    maximo_historico         DOUBLE PRECISION,
    drawdown_pct             DOUBLE PRECISION,
    retorno_ano_pct          DOUBLE PRECISION,
    amplitude_intradia_pct   DOUBLE PRECISION,
    tendencia                TEXT,
    dt_carga                 TIMESTAMP
);

CREATE TABLE mart_cripto_arbitragem (
    inicio_janela            TIMESTAMP,
    ativo_base               TEXT,
    preco_coinbase           DOUBLE PRECISION,
    preco_binance            DOUBLE PRECISION,
    preco_kraken             DOUBLE PRECISION,
    qtd_exchanges            INTEGER,
    preco_maximo             DOUBLE PRECISION,
    preco_minimo             DOUBLE PRECISION,
    spread_pct               DOUBLE PRECISION,
    exchange_mais_cara       TEXT,
    exchange_mais_barata     TEXT,
    oportunidade_arbitragem  BOOLEAN,
    data_janela              DATE,
    dt_carga                 TIMESTAMP
);

CREATE TABLE mart_cripto_resumo_diario (
    id_coingecko         TEXT,
    simbolo              TEXT,
    data_snapshot        DATE,
    sk_data              INTEGER,
    abertura             DOUBLE PRECISION,
    maxima               DOUBLE PRECISION,
    minima               DOUBLE PRECISION,
    fechamento           DOUBLE PRECISION,
    market_cap           DOUBLE PRECISION,
    volume_24h           DOUBLE PRECISION,
    qtd_snapshots        BIGINT,
    nome_ativo           TEXT,
    faixa_ranking        TEXT,
    retorno_diario_pct   DOUBLE PRECISION,
    volatilidade_7d_pct  DOUBLE PRECISION,
    amplitude_pct        DOUBLE PRECISION,
    dominancia_pct       DOUBLE PRECISION,
    ranking_dia          INTEGER,
    dt_carga             TIMESTAMP
);

CREATE TABLE qualidade_dados (
    tabela               TEXT,
    regra                TEXT,
    dimensao             TEXT,
    total_registros      BIGINT,
    qtd_violacoes        BIGINT,
    status               TEXT,
    percentual_violacao  DOUBLE PRECISION,
    dt_carga             TIMESTAMP
);

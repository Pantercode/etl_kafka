"""Testes das funções de parsing das fontes (sem rede)."""

from datetime import date, datetime, timezone

from etl_producers.fontes import bcb, cripto_rest, global_macro, mock


def test_parse_sgs_converte_data_e_valor_e_ignora_vazios():
    payload = [{"data": "02/01/2024", "valor": "11.75"}, {"data": "03/01/2024", "valor": ""}]
    assert bcb.parse_sgs(payload) == [(date(2024, 1, 2), 11.75)]


def test_ptax_datahora_converte_brasilia_para_utc_com_fracao_variavel():
    assert bcb.ptax_datahora_para_utc("2024-01-02 13:09:27.58") == datetime(
        2024, 1, 2, 16, 9, 27, 580000, tzinfo=timezone.utc
    )
    assert bcb.ptax_datahora_para_utc("2024-01-02 10:04:00") == datetime(
        2024, 1, 2, 13, 4, tzinfo=timezone.utc
    )


def test_parse_ptax():
    payload = {"value": [{
        "paridadeCompra": 1.0, "paridadeVenda": 1.0, "cotacaoCompra": 4.8526,
        "cotacaoVenda": 4.8532, "dataHoraCotacao": "2024-01-02 13:09:27.581",
        "tipoBoletim": "Fechamento",
    }]}
    [cot] = bcb.parse_ptax("USD", payload)
    assert cot["simbolo"] == "USD"
    assert cot["tipo_boletim"] == "Fechamento"
    assert cot["cotacao_venda"] == 4.8532


def test_parse_worldbank_ignora_nulos():
    payload = [{"page": 1}, [
        {"date": "2023", "value": 2.17e12},
        {"date": "2022", "value": None},
    ]]
    assert global_macro.parse_worldbank(payload) == [(date(2023, 1, 1), 2.17e12)]
    assert global_macro.parse_worldbank([{"message": "erro"}]) == []


def test_parse_fred_ignora_ponto():
    payload = {"observations": [{"date": "2024-01-01", "value": "."},
                                {"date": "2024-01-02", "value": "5.33"}]}
    assert global_macro.parse_fred(payload) == [(date(2024, 1, 2), 5.33)]


def test_parse_treasury():
    payload = {"data": [{"record_date": "2024-12-04", "tot_pub_debt_out_amt": "36175000000000.12"}]}
    assert global_macro.parse_treasury(payload) == [(date(2024, 12, 4), 36175000000000.12)]


def test_parse_coingecko_markets_normaliza_simbolo():
    payload = [{"id": "bitcoin", "symbol": "btc", "name": "Bitcoin", "current_price": 95000,
                "market_cap": 1.8e12, "market_cap_rank": 1, "total_volume": 3e10,
                "price_change_percentage_24h": 1.2, "last_updated": "2024-12-06T12:00:00.000Z"}]
    [item] = cripto_rest.parse_coingecko_markets(payload, "usd")
    assert item["simbolo"] == "BTC" and item["moeda_cotacao"] == "USD"
    assert item["ultima_atualizacao"].tzinfo is not None


def test_mock_macro_e_deterministico():
    a = mock.serie_macro("BCB-SGS|432", 11.0, 0.05, date(2024, 1, 1), date(2024, 1, 31), "diaria")
    b = mock.serie_macro("BCB-SGS|432", 11.0, 0.05, date(2024, 1, 1), date(2024, 1, 31), "diaria")
    assert a == b
    assert all(d.weekday() < 5 for d, _ in a)


def test_mock_datas_mensais_viram_o_ano():
    datas = mock.datas_do_periodo(date(2023, 11, 15), date(2024, 2, 1), "mensal")
    assert datas == [date(2023, 12, 1), date(2024, 1, 1), date(2024, 2, 1)]

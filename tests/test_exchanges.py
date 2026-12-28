import importlib.util
import sys
import types


def _ensure_requests_stub():
    if "requests" not in sys.modules and importlib.util.find_spec("requests") is None:
        sys.modules["requests"] = types.ModuleType("requests")


def test_bybit_filters_ineligible_micro_and_outlier_ads_and_maps_payments():
    _ensure_requests_stub()
    from exchanges.bybit import BybitExchange, map_bybit_payment

    adapter = BybitExchange()
    raw_items = [
        # 1. Trampa real: precio outlier (2999 vs ~3495) + micro cantidad (<10 USDT)
        {
            "id": "trap_1",
            "price": "2999.00",
            "lastQuantity": "3.25",
            "minAmount": "7500",
            "maxAmount": "9758",
            "nickName": "forani",
            "userId": "u_trap",
            "payments": ["14"],
        },
        # 2. Precio outlier extremo aun con liquidez suficiente (2999 vs mediana 3495 -> -14.2%)
        {
            "id": "outlier_1",
            "price": "2999.00",
            "lastQuantity": "500.0",
            "minAmount": "50000",
            "maxAmount": "1499500",
            "nickName": "trap_big",
            "userId": "u_out",
            "payments": ["209"],
        },
        # 3. Anuncio promocional / bloqueado ('Y')
        {
            "id": "promo_1",
            "price": "3490.00",
            "lastQuantity": "200.0",
            "minAmount": "50000",
            "maxAmount": "698000",
            "nickName": "promo_user",
            "userId": "u_promo",
            "discountAd": True,
            "blocked": "N",
            "payments": ["126"],
        },
        {
            "id": "blocked_1",
            "price": "3492.00",
            "lastQuantity": "200.0",
            "minAmount": "50000",
            "maxAmount": "698400",
            "nickName": "blocked_user",
            "userId": "u_blocked",
            "blocked": "Y",
            "payments": ["126"],
        },
        # 4. Anuncio válido #1 con blocked='N' (formato real de Bybit) + ID desconocido como fallback
        {
            "id": "ok_1",
            "price": "3494.00",
            "lastQuantity": "1000.0",
            "minAmount": "100000",
            "maxAmount": "3494000",
            "nickName": "DIGITAL_SKILL",
            "userId": "u_1",
            "ban": False,
            "baned": False,
            "blocked": "N",
            "discountAd": False,
            "payments": ["209", "126", "703", "9999"],
        },
        # 5. Anuncio válido #2
        {
            "id": "ok_2",
            "price": "3495.00",
            "lastQuantity": "500.0",
            "minAmount": "50000",
            "maxAmount": "1747500",
            "nickName": "HT_cambios",
            "userId": "u_2",
            "payments": ["130", "137", "302", "14"],
        },
        # 6. Anuncio válido #3
        {
            "id": "ok_3",
            "price": "3496.00",
            "lastQuantity": "300.0",
            "minAmount": "50000",
            "maxAmount": "1048800",
            "nickName": "NAchange",
            "userId": "u_3",
            "payments": ["236", "142"],
        },
    ]

    cleaned = adapter._simplify(raw_items, "buy")
    ids = [a["ad_id"] for a in cleaned]

    assert ids == ["ok_1", "ok_2", "ok_3"]
    assert cleaned[0]["payment_method"] == "Nequi, Bancolombia, Bre-B, 9999"
    assert cleaned[1]["payment_method"] == "Pago Móvil, Banesco, Banco de Venezuela, Bank Transfer"
    assert cleaned[2]["payment_method"] == "Daviplata, Davivienda"
    assert map_bybit_payment("703") == "Bre-B"
    assert map_bybit_payment("88888") == "88888"


def test_binance_filters_ineligible_privilege_micro_and_outlier_ads():
    _ensure_requests_stub()
    from exchanges.binance import BinanceExchange

    adapter = BinanceExchange()

    def _bin_item(adv_no, price, qty, min_amt=50000, max_amt=500000, tradable=True, priv=None):
        return {
            "privilegeType": priv,
            "adv": {
                "advNo": adv_no,
                "price": str(price),
                "tradableQuantity": str(qty),
                "minSingleTransAmount": str(min_amt),
                "dynamicMaxSingleTransAmount": str(max_amt),
                "isTradable": tradable,
                "tradeMethods": [{"tradeMethodName": "Nequi"}, {"tradeMethodName": "Bancolombia S.A"}],
            },
            "advertiser": {
                "nickName": f"merch_{adv_no}",
                "userNo": f"u_{adv_no}",
            },
        }

    raw_items = [
        _bin_item("ineligible", 3490.0, 500.0, tradable=False),
        _bin_item("vip_only", 3490.0, 500.0, priv=1),
        _bin_item("micro_qty", 3490.0, 4.5, min_amt=5000, max_amt=15000),
        _bin_item("outlier_low", 2800.0, 500.0, min_amt=50000, max_amt=1400000),
        _bin_item("ok_1", 3492.0, 500.0),
        _bin_item("ok_2", 3494.0, 800.0),
        _bin_item("ok_3", 3495.0, 1200.0),
    ]

    cleaned = adapter._simplify(raw_items, "buy")
    ids = [a["ad_id"] for a in cleaned]

    assert ids == ["ok_1", "ok_2", "ok_3"]
    assert all(a["payment_method"] == "Nequi, Bancolombia S.A" for a in cleaned)


def test_config_and_bybit_support_pen_mxn_and_usdc_cop():
    _ensure_requests_stub()
    from core.app_config import CONFIG
    from exchanges.bybit import BybitExchange, map_bybit_payment

    # 1. Nuevos pares y monedas habilitados de forma modular en CONFIG
    for pair in ("USDT-PEN", "USDT-MXN", "USDC-COP"):
        assert pair in CONFIG["pares"], f"Falta {pair} en CONFIG['pares']"
    for fiat in ("PEN", "MXN"):
        assert fiat in CONFIG["monedas"], f"Falta {fiat} en CONFIG['monedas']"

    # 2. Mapeo de bancos de Perú (BCP, Interbank, Yape) y México (SPEI, BBVA México)
    assert map_bybit_payment("227") == "BCP"
    assert map_bybit_payment("233") == "Interbank"
    assert map_bybit_payment("255") == "Yape"
    assert map_bybit_payment("64") == "SPEI"
    assert map_bybit_payment("146") == "BBVA México"

    # 3. Normalización de anuncios PEN y MXN en BybitExchange
    adapter = BybitExchange()
    pen_items = [
        {"id": "pen_1", "price": "3.75", "lastQuantity": "500", "minAmount": "50", "maxAmount": "1875", "nickName": "LimaEx", "userId": "p1", "payments": ["227", "255"]},
        {"id": "pen_2", "price": "3.76", "lastQuantity": "400", "minAmount": "50", "maxAmount": "1504", "nickName": "PeruP2P", "userId": "p2", "payments": ["233"]},
        {"id": "pen_3", "price": "3.77", "lastQuantity": "300", "minAmount": "50", "maxAmount": "1131", "nickName": "AndesFX", "userId": "p3", "payments": ["256"]},
    ]
    cleaned_pen = adapter._simplify(pen_items, "buy")
    assert len(cleaned_pen) == 3
    assert cleaned_pen[0]["payment_method"] == "BCP, Yape"
    assert cleaned_pen[1]["payment_method"] == "Interbank"

    mxn_items = [
        {"id": "mxn_1", "price": "19.80", "lastQuantity": "800", "minAmount": "500", "maxAmount": "15840", "nickName": "CDMXTrade", "userId": "m1", "payments": ["64", "146"]},
        {"id": "mxn_2", "price": "19.85", "lastQuantity": "600", "minAmount": "500", "maxAmount": "11910", "nickName": "AztecaP2P", "userId": "m2", "payments": ["152"]},
        {"id": "mxn_3", "price": "19.90", "lastQuantity": "700", "minAmount": "500", "maxAmount": "13930", "nickName": "NorteFX", "userId": "m3", "payments": ["145"]},
    ]
    cleaned_mxn = adapter._simplify(mxn_items, "sell")
    assert len(cleaned_mxn) == 3
    assert cleaned_mxn[0]["payment_method"] == "SPEI, BBVA México"

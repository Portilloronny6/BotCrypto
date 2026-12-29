"""Indicadores de riesgo y rendimiento. Los retornos se guardan como fracciones."""

import numpy as np

from . import execution as e
from . import portfolio as p
from .spec import INITIAL


def div(a, b):
    return float(a / b) if b else None


def returns(curve, origin=INITIAL):
    return curve / np.r_[origin, curve[:-1]] - 1


def performance(curve, origin=INITIAL):
    """La primera caída se mide desde el capital aportado, incluso si se pierde el primer día."""
    daily = returns(curve, origin)
    prior = np.maximum.accumulate(np.r_[origin, curve])[1:]
    dd = curve / prior - 1
    valley = int(dd.argmin())
    peak = int(np.r_[origin, curve[: valley + 1]].argmax()) - 1
    zeros = np.r_[-1, np.flatnonzero(dd >= -1e-12), len(daily)]
    recovery = np.flatnonzero(dd[valley:] >= -1e-12)
    months_under = float(np.mean(dd < -1e-12))
    sigma = float(daily.std(ddof=1)) if len(daily) > 1 else 0
    downside = float(np.mean(np.minimum(daily, 0) ** 2) ** 0.5)
    net = float(curve[-1] / origin - 1)
    annual = (curve[-1] / origin) ** (365 / len(curve)) - 1
    maxdd = float(-dd.min())
    return dict(
        retorno=net,
        cagr=annual,
        dd=maxdd,
        volatilidad=sigma * np.sqrt(365),
        sharpe=div(daily.mean() * np.sqrt(365), sigma),
        sortino=div(daily.mean() * np.sqrt(365), downside),
        calmar=div(annual, maxdd),
        peor_dia=float(daily.min()),
        mejor_dia=float(daily.max()),
        cvar_95=float(np.sort(daily)[: max(1, int(np.ceil(0.05 * len(daily))))].mean()),
        dias_bajo_maximo=int(np.max(np.diff(zeros)) - 1),
        fraccion_bajo_maximo=months_under,
        dia_pico=peak,
        dia_valle=valley,
        dia_recuperacion=int(valley + recovery[0]) if len(recovery) else None,
    )


def payoff(net):
    gross_win = float(net[net > 1e-10].sum())
    gross_loss = float(-net[net < -1e-10].sum())
    nwin = int(np.sum(net > 1e-10))
    nloss = int(np.sum(net < -1e-10))
    return dict(
        ganadoras=nwin,
        perdedoras=nloss,
        acierto=div(nwin, len(net)),
        factor_beneficio=div(gross_win, gross_loss),
        ganancia_media=div(gross_win, nwin),
        perdida_media=div(gross_loss, nloss),
        suma_ganancias=gross_win,
        suma_perdidas=gross_loss,
    )


def describe(book):
    t, m = book.trades, book.metrics
    stake = m[:, p.STAKE]
    closed = t[:, e.WHY] != e.OPEN
    pnl = stake * m[:, p.NET]
    n = len(pnl)
    nr = int(closed.sum())
    on = ~closed
    span = (t[:, e.EXIT] - t[:, e.ENTER] + 1) / 60
    delays = t[:, e.ENTER] - t[:, e.DECISION]
    total = stake @ m if n else np.zeros(p.METRICS)
    if n:
        qneg, qmed, qpos = np.quantile(m[:, p.NET], [0.05, 0.5, 0.95])
        dure = np.quantile(span, [0.5, 0.95])
    else:
        qneg = qmed = qpos = None
        dure = (None, None)
    by_asset = np.bincount(t[:, p.SYMBOL].astype(int), weights=pnl)
    active = len(np.unique(t[:, p.SYMBOL]))
    net = total[p.NET]
    desc = dict(
        entradas=n,
        entradas_demoradas=int((delays > 0).sum()),
        demora_total_min=int(delays.sum()),
        demora_max_min=int(delays.max(initial=0)),
        cerradas=nr,
        abiertas=n - nr,
        pares=active,
        pares_positivos=int((by_asset > 0.0).sum()),
        neto=net,
        capital_final=book.curve[-1],
        saldo_realizado=book.balance[-1],
        neto_cerradas=pnl[closed].sum(),
        neto_abiertas=pnl[on].sum(),
        bruto=total[p.BEFORE],
        comisiones=total[p.FEES],
        deslizamiento=total[p.SLIPPAGE],
        financiacion=total[p.FUND],
        rotacion=total[p.TURNOVER] / INITIAL,
        margen_extra_pb=div(10000 * net, total[p.TURNOVER]),
        comision_equilibrio_pb=div(10000 * (net + total[p.FEES]), total[p.TURNOVER]),
        media_neta_op=div(net, n),
        media_sobre_nominal=div(net, stake.sum()),
        mediana_op=qmed,
        p05_op=qneg,
        p95_op=qpos,
        peor_op=m[:, p.NET].min() if n else None,
        mejor_op=m[:, p.NET].max() if n else None,
        max_adverso=t[:, e.MAE].min() if n else None,
        mae=div(t[:, e.MAE].sum(), n),
        mfe=div(t[:, e.MFE].sum(), n),
        horas_mediana=dure[0],
        horas_p95=dure[1],
        horas_max=span.max() if n else None,
        tp1=int(np.sum(t[:, e.T1] >= 0)),
        tp2=int(np.sum(t[:, e.T2] >= 0)),
        ventas_tp1=int(np.sum(m[:, p.PART1] > 0)),
        ventas_tp2=int(np.sum(m[:, p.PART2] > 0)),
        retenidas_tp1=int(np.sum((t[:, e.T1] >= 0) & (m[:, p.PART1] == 0))),
        retenidas_tp2=int(np.sum((t[:, e.T2] >= 0) & (m[:, p.PART2] == 0))),
        nominal_minimo=float(stake.min()) if n else None,
        nominal_medio=float(stake.mean()) if n else None,
        compras=int((t[:, e.DIR] == 1).sum()),
        ventas=int((t[:, e.DIR] == -1).sum()),
        tendencia=int((t[:, e.WHY] == e.TREND).sum()),
        seguimiento=int((t[:, e.WHY] == e.POSTTRAIL).sum()),
        stop_previo=int((t[:, e.WHY] == e.PRETRAIL).sum()),
        liquidaciones=int((t[:, e.WHY] == e.LIQUIDATION).sum()),
        huecos=int((t[:, e.WHY] == e.GAP).sum()),
        entradas_fuera_minimo=int(m[:, p.INVALID].sum()),
        salidas_fuera_minimo=int(m[:, p.SMALL_TP].sum()),
        abiertas_bajo_minimo=int(m[:, p.SMALL_OPEN].sum()),
        neto_abiertas_bajo_minimo=pnl[m[:, p.SMALL_OPEN] > 0].sum(),
        alguna_fuera_minimo=int(((m[:, p.INVALID] + m[:, p.SMALL_TP]) > 0).sum()),
        max_simultaneas=book.peak,
        exposicion_media=book.invested,
        tiempo_invertido=book.active_minutes / (1440 * len(book.curve)),
        concentracion=div(np.abs(by_asset).max(), np.abs(by_asset).sum()) if active else None,
        sin_mejor_par=net - max(by_asset, default=0),
        acierto_marcado=div(int((pnl > 1e-10).sum()), n),
        pf_marcado=div(pnl[pnl > 0].sum(), -pnl[pnl < 0].sum()),
    )
    result = desc | performance(book.curve) | payoff(pnl[closed])
    if not np.isclose(result["neto"], result["neto_cerradas"] + result["neto_abiertas"], atol=1e-7):
        raise ArithmeticError("Abiertas y cerradas no concilian")
    if not np.isclose(
        result["bruto"] - result["comisiones"] - result["deslizamiento"] + result["financiacion"], net, atol=1e-7
    ):
        raise ArithmeticError("Desglose de costes incorrecto")
    return result

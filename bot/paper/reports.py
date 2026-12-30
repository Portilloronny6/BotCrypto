"""Informes mensuales UTC y exportación del registro completo de simulación."""

import csv
import io
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from bot.paper.database import Connection, PaperDatabase


def month_bounds(label: str) -> tuple[datetime, datetime]:
    if not re.fullmatch(r"[12]\d{3}-(?:0[1-9]|1[0-2])", label):
        raise ValueError("Indica el mes como AAAA-MM, por ejemplo 2027-01.")
    start = datetime.strptime(label, "%Y-%m").replace(tzinfo=UTC)
    return start, datetime(start.year + (start.month == 12), start.month % 12 + 1, 1, tzinfo=UTC)


def format_report(label: str, points: list[tuple], totals: tuple, incidents: int) -> str:
    """Incluye la última valoración previa al mes para medir las posiciones que siguen abiertas."""
    title = f"📊 <b>Simulación · {label} UTC</b>"
    opened, partials, closed, wins, losses, delta, fees, *futures = totals
    details = []
    if futures and any(futures):
        payments, received, paid, liquidations, reductions = futures
        details = [
            f"Financiación neta   {received + paid:+.8f} USDT · {payments} movimientos",
            f"Cobrado   {received:.8f} · pagado   {-paid:.8f} USDT",
            f"Liquidaciones   {liquidations} totales · {reductions} parciales",
        ]
    if not points:
        return "\n".join([title, "Sin valoraciones registradas para este período.", *details])
    _, cash0, initial, _ = points[0]
    observed, cash, final, active = points[-1]
    peak, drawdown = initial, 0.0
    for _, _, equity, _ in points:
        peak = max(peak, equity)
        if peak > 0:
            drawdown = max(drawdown, (peak - equity) / peak)
    performance = f"{(final / initial - 1):+.2%}" if initial > 0 else "—"
    win_rate = f"{wins / closed:.1%}" if closed else "—"

    def count(n: int, unit: str) -> str:
        return f"{n} {unit}" + ("" if n == 1 else "es" if unit == "parcial" else "s")

    return "\n".join(
        [
            title,
            f"Patrimonio estimado   {initial:,.4f} → {final:,.4f} USDT",
            f"Rentabilidad   <b>{performance}</b> ({final - initial:+.4f} USDT)",
            f"Caída máxima observada   {drawdown:.2%}",
            f"Saldo realizado   {cash0:,.4f} → {cash:,.4f} USDT",
            f"Resultado neto realizado   {delta:+.4f} USDT",
            f"Comisiones imputadas   {fees:.4f} USDT",
            *details,
            f"Resultado abierto estimado   {final - cash:+.4f} USDT",
            "",
            f"{count(opened, 'entrada')} · {count(partials, 'parcial')} · {count(active, 'abierta')} al final",
            f"{count(closed, 'cierre')} · {count(wins, 'positivo')} · {count(losses, 'negativo')} · "
            f"{count(closed - wins - losses, 'neutro')}",
            f"Aciertos sobre cierres   {win_rate}",
            f"Incidencias registradas   {incidents}",
            f"Última valoración   {observed:%d/%m/%Y %H:%M} UTC",
            "",
            "<i>El patrimonio incluye las posiciones abiertas a precio de mercado y las comisiones estimadas. "
            "Muestras cada 5 min y al operar. Puede haber intervalos sin datos.</i>",
        ]
    )


async def report(db: PaperDatabase, label: str) -> str:
    start, end = month_bounds(label)

    async def read(conn: Connection) -> str:
        # Una fila previa como base. No mostrar un saldo obsoleto como un mes futuro.
        # Conservar también las muestras originales anteriores a una corrección de capital,
        # sin computarlas como rentabilidad o drawdown de la nueva base.
        base = await (
            await conn.execute(
                """SELECT (state->'initial_adjustment'->>'at')::timestamptz FROM paper_session WHERE id=1"""
            )
        ).fetchone()
        since = base[0] if base and base[0] else datetime.min.replace(tzinfo=UTC)
        previous = await (
            await conn.execute(
                """SELECT observed_at,balance,equity,positions FROM paper_equity
               WHERE observed_at >= %s AND observed_at < %s ORDER BY observed_at DESC,seq DESC LIMIT 1""",
                (since, start),
            )
        ).fetchone()
        points = await (
            await conn.execute(
                """SELECT observed_at,balance,equity,positions FROM paper_equity
               WHERE observed_at >= %s AND observed_at < %s ORDER BY observed_at,seq""",
                (max(start, since), end),
            )
        ).fetchall()
        if previous and points:
            points.insert(0, previous)
        totals = await (
            await conn.execute(
                """SELECT count(*) FILTER (WHERE kind='OPEN'),
                      count(*) FILTER (WHERE kind IN ('TP1','TP2')),
                      count(*) FILTER (WHERE kind='CLOSE'),
                      count(*) FILTER (WHERE kind='CLOSE' AND payload->>'outcome'='POS'),
                      count(*) FILTER (WHERE kind='CLOSE' AND payload->>'outcome'='NEG'),
                      coalesce(sum(delta),0),coalesce(sum(fees),0),
                      count(*) FILTER (WHERE kind='FUNDING'),
                      coalesce(sum(delta) FILTER (WHERE kind='FUNDING' AND delta>0),0),
                      coalesce(sum(delta) FILTER (WHERE kind='FUNDING' AND delta<0),0),
                      count(*) FILTER (WHERE kind='CLOSE' AND payload->>'reason'='LIQUIDATION'),
                      count(*) FILTER (WHERE kind='LIQ_PARTIAL')
               FROM paper_events WHERE occurred_at >= %s AND occurred_at < %s""",
                (start, end),
            )
        ).fetchone()
        counts = await (
            await conn.execute(
                "SELECT count(*) FROM paper_incidents WHERE occurred_at >= %s AND occurred_at < %s", (start, end)
            )
        ).fetchone()
        assert totals and counts
        return format_report(label, points, totals, counts[0])

    return await db.run(read)


async def deliver_due(db: PaperDatabase, now: datetime, send: Callable[[str], Awaitable[None]]) -> None:
    """Recupera meses pendientes en orden. Confirmar solo cuando Telegram acepta el mensaje."""

    async def pending(conn: Connection):
        return await (
            await conn.execute(
                """SELECT to_char(m,'YYYY-MM'),r.body FROM paper_session s
               CROSS JOIN LATERAL generate_series(date_trunc('month',s.created_at),
                   date_trunc('month',%s::timestamptz) - interval '1 month', interval '1 month') m
               LEFT JOIN paper_reports r ON r.month=m::date
               WHERE r.sent_at IS NULL ORDER BY m LIMIT 12""",
                (now,),
            )
        ).fetchall()

    async def store(label: str, body: str, delivered: bool) -> None:
        async def write(conn: Connection) -> None:
            await conn.execute(
                """INSERT INTO paper_reports (month,body,sent_at)
                   VALUES (%s,%s,CASE WHEN %s THEN now() END)
                   ON CONFLICT(month) DO UPDATE SET sent_at=COALESCE(paper_reports.sent_at,EXCLUDED.sent_at)""",
                (month_bounds(label)[0].date(), body, delivered),
            )

        await db.run(write)

    for label, saved in await db.run(pending):
        body = saved or await report(db, label)
        if not saved:
            await store(label, body, False)
        await send(body)
        await store(label, body, True)


async def export_csv(db: PaperDatabase, label: str) -> bytes:
    """La comisión y la variación de cada fila son incrementales, incluido el último tramo."""
    start, end = month_bounds(label) if label else (datetime(1970, 1, 1, tzinfo=UTC), datetime(3000, 1, 1, tzinfo=UTC))

    async def read(conn: Connection):
        return await (
            await conn.execute(
                """SELECT occurred_at,reference,kind,symbol,timeframe,payload->>'side',
                      COALESCE(payload->>'exit',payload->>'price',payload->>'entry'),
                      payload->>'qty',fees,delta,balance,payload->>'reason',payload->>'pnl_net',
                      payload->>'mark',payload->>'funding_rate',
                      CASE WHEN kind='FUNDING' THEN delta END,
                      payload->>'liquidation_price',payload->>'mm_rate',payload->>'maintenance',
                      payload->'meta'->>'margin',payload->>'insurance_usdt'
               FROM paper_events WHERE occurred_at >= %s AND occurred_at < %s ORDER BY seq LIMIT 100001""",
                (start, end),
            )
        ).fetchall()

    rows = await db.run(read)
    if len(rows) > 100_000:
        raise ValueError("El historial supera 100.000 eventos. Exporta un mes con /exportar AAAA-MM.")
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(
        [
            "fecha_utc",
            "posicion",
            "evento",
            "simbolo",
            "intervalo",
            "lado",
            "precio",
            "cantidad",
            "comision_tramo",
            "resultado_tramo",
            "saldo",
            "motivo",
            "resultado_total_al_cierre",
            "precio_marca",
            "tasa_financiacion",
            "financiacion_tramo",
            "precio_liquidacion",
            "tasa_mantenimiento",
            "margen_mantenimiento",
            "modo_margen",
            "ajuste_seguro",
        ]
    )
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8-sig")

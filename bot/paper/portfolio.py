"""Operaciones indivisibles sobre la cartera ficticia de perpetuos. No hay E/S en esta capa."""

from decimal import Decimal
from typing import TYPE_CHECKING

from bot.paper.margin import Account, Contract, Margin, funding_amount
from bot.positions.manager import PositionManager
from bot.positions.models import Position

if TYPE_CHECKING:
    from bot.app import App


class FuturesBook:
    def __init__(self, app: "App"):
        self.app = app
        self.contracts: dict[str, Contract] = {}

    @property
    def manager(self) -> PositionManager:
        return self.app._get_pm_for(self.app.paper.cid if self.app.paper else 0)

    @property
    def cross(self) -> bool:
        return self.app.cfg.futures_margin_mode == "cross"

    def margin(self, p: Position, mark: float) -> Margin:
        meta = p.meta
        return Margin(
            p.side,
            float(meta["qty_remain"]),
            float(meta["entry"]),
            mark,
            int(meta["leverage"]),
            float(meta["fee_rate"]),
            float(meta.get("extra_margin", 0)),
            self.contracts[p.symbol],
        )

    def account(self, marks: dict[str, float]) -> Account:
        margins = [self.margin(p, marks[p.symbol]) for p in self.manager.list_open()]
        return Account.evaluate(self.app._paper_get_balance(), margins, self.cross)

    def settle(self, rates: dict[str, float], marks: dict[str, float], at_ms: int) -> list[dict]:
        """La financiación se imputa sobre el remanente en el corte, antes de alterar la posición."""
        payments = []
        for p in self.manager.list_open():
            if p.symbol not in rates or at_ms <= max(p.meta["entry_at_ms"], p.meta.get("funding_last_ms", 0)):
                continue
            amount = funding_amount(p.side, p.meta["qty_remain"], marks[p.symbol], rates[p.symbol])
            payments.append((amount, p))
        events = []
        # Los abonos simultáneos se pueden utilizar antes de recurrir al margen aislado.
        for amount, p in sorted(payments, key=lambda x: -x[0]):
            meta = p.meta
            if not self.cross and amount < 0:
                shortfall = max(0.0, -amount - self.account(marks).available)
                if shortfall:
                    meta["extra_margin"] = float(meta.get("extra_margin", 0)) - shortfall
            meta.update(
                funding_usdt=round(float(meta.get("funding_usdt", 0)) + amount, 8),
                funding_booked=round(float(meta.get("funding_booked", 0)) + amount, 8),
                funding_last_ms=at_ms,
                funding_count=int(meta.get("funding_count", 0)) + 1,
            )
            event = {
                "type": "FUNDING",
                "effective_ms": at_ms,
                "reference": p.reference,
                "symbol": p.symbol,
                "side": p.side,
                "qty": meta["qty_remain"],
                "mark": marks[p.symbol],
                "funding_rate": rates[p.symbol],
                "funding": amount,
                "meta": {"interval": meta["interval"], "live": False},
            }
            self.app._paper_apply_for_event(event)
            events.append(event)
        return events

    def _reduce(self, p: Position, risk: Margin, remaining: float, when: int) -> dict:
        qty = float(Decimal(str(risk.qty)) - Decimal(str(remaining)))
        meta = p.meta
        meta["reductions"] = meta.get("reductions", 0) + 1
        event = self.manager.book_partial(p, meta, "LIQ_PARTIAL", risk.mark, qty, remaining)
        meta.update(qty=remaining, qty_remain=remaining)
        event.update(
            reason="LIQ_PARTIAL",
            mark=risk.mark,
            reduction=meta["reductions"],
            effective_ms=when,
            maintenance=risk.maintenance,
            mm_rate=risk.tier.rate,
        )
        self.app._paper_apply_for_event(event)
        return event

    def _close(self, p: Position, risk: Margin, price: float, when: int, account: Account | None) -> dict:
        interval = p.meta["interval"]
        event = self.manager.close(p.symbol, interval, price, when)
        if not event:
            raise RuntimeError("La posición a liquidar ya no está disponible")
        event.update(
            reason="LIQUIDATION",
            effective_ms=when,
            mark=risk.mark,
            liquidation_price=None if account else risk.isolated_price(),
            maintenance=risk.maintenance,
            mm_rate=risk.tier.rate,
            mm_deduction=risk.tier.deduction,
        )
        if account:
            event.update(account_equity=account.equity, account_maintenance=account.maintenance)
        self.app._paper_apply_for_event(event)
        self.app._set_reentry_guard(p.symbol, interval, "BUY" if p.side == "long" else "SELL")
        return event

    def liquidate(self, marks: dict[str, float], when: int) -> list[dict]:
        if self.cross:
            return self._cross_liquidations(marks, when)
        events = []
        for p in self.manager.list_open():
            risk = self.margin(p, marks[p.symbol])
            if not risk.breached:
                continue
            remaining = risk.lower_tier_qty()
            # Una IOC a la marca es una aproximación. Si ya hay un salto más allá de la quiebra,
            # la posición pasa al motor de liquidación sin cargar pérdidas ajenas al margen aislado.
            if remaining and risk.sign * (risk.mark - risk.bankruptcy()) > 0:
                events.append(self._reduce(p, risk, remaining, when))
                risk = self.margin(p, marks[p.symbol])
            if risk.breached:
                events.append(self._close(p, risk, risk.bankruptcy(), when, None))
        return events

    def _cross_liquidations(self, marks: dict[str, float], when: int) -> list[dict]:
        # Prioridad publicada para los principales perpetuos USDT. En el resto, mayor MM primero.
        priority = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT")
        events = []
        reduced = set()
        while positions := self.manager.list_open():
            account = self.account(marks)
            if not account.breached:
                break
            if account.takeover:
                for p in positions:
                    risk = self.margin(p, marks[p.symbol])
                    events.append(self._close(p, risk, account.cross_bankruptcy(risk), when, account))
                break

            def order(p: Position):
                rank = priority.index(p.symbol) if p.symbol in priority else len(priority)
                return rank, -self.margin(p, marks[p.symbol]).maintenance

            p = min(positions, key=order)
            risk = self.margin(p, marks[p.symbol])
            remaining = risk.lower_tier_qty()
            if remaining and p.reference not in reduced:
                events.append(self._reduce(p, risk, remaining, when))
                reduced.add(p.reference)
            else:
                events.append(self._close(p, risk, account.cross_bankruptcy(risk), when, account))
        return events

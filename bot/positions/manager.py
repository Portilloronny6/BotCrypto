from typing import Dict, List, Optional
from .models import Position


class PositionManager:
    def __init__(self):
        self.positions: Dict[str, List[Position]] = {}
        # Estadísticas por símbolo: operaciones positivas/negativas/empate
        self.stats: Dict[str, Dict[str, int]] = {}

    def add(self, symbol: str, side: str, tp: Optional[float], sl: Optional[float],
            meta: Optional[dict] = None) -> Position:
        p = Position(symbol=symbol.upper(), side=side, tp=tp, sl=sl, meta=meta)
        self.positions.setdefault(p.symbol, []).append(p)
        return p

    def has_open(self, symbol: str, interval: str) -> bool:
        symbol = symbol.upper()
        for p in self.positions.get(symbol, []):
            if p.open and (p.meta or {}).get("interval") == interval:
                return True
        return False

    def get_open(self, symbol: str, interval: str) -> Optional[Position]:
        symbol = symbol.upper()
        for p in self.positions.get(symbol, []):
            if p.open and (p.meta or {}).get("interval") == interval:
                return p
        return None

    def list_open(self, symbol: Optional[str] = None) -> List[Position]:
        """Devuelve una lista de posiciones abiertas, opcionalmente filtradas por símbolo."""
        if symbol is not None:
            symbol = symbol.upper()
            return [p for p in self.positions.get(symbol, []) if p.open]
        # todas
        out: List[Position] = []
        for lst in self.positions.values():
            out.extend([p for p in lst if p.open])
        return out

    # Conservamos on_price para compatibilidad, pero no cerrará nada si no hay TP/SL
    def on_price(self, symbol: str, last: float, bid: Optional[float] = None, ask: Optional[float] = None) -> List[dict]:
        symbol = symbol.upper()
        return []

    def close(self, symbol: str, interval: str, exit_price: float, closed_at: Optional[int] = None) -> Optional[dict]:
        """Cierra la posición abierta para symbol+interval y retorna evento de cierre.

        Calcula si fue positiva/negativa comparando entrada vs salida.
        """
        symbol = symbol.upper()
        p = self.get_open(symbol, interval)
        if not p:
            return None
        p.open = False
        meta = p.meta or {}
        entry = float(meta.get("entry") or 0.0)
        side = p.side
        if side == 'long':
            pnl = float(exit_price) - entry
        else:
            pnl = entry - float(exit_price)
        # actualizar estadísticas
        st = self.stats.setdefault(symbol, {"pos": 0, "neg": 0, "even": 0})
        if pnl > 0:
            st["pos"] += 1
            outcome = "POS"
        elif pnl < 0:
            st["neg"] += 1
            outcome = "NEG"
        else:
            st["even"] += 1
            outcome = "EVEN"
        # actualizar meta
        meta = dict(meta)
        if closed_at is not None:
            meta["exit_at"] = closed_at
        event = {
            "symbol": symbol,
            "type": "CLOSE",
            "side": side,
            "entry": entry,
            "exit": float(exit_price),
            "pnl": round(pnl, 6),
            "outcome": outcome,
            "meta": meta,
        }
        p.meta = meta
        return event

    def get_stats(self, symbol: Optional[str] = None) -> Dict[str, Dict[str, int]]:
        """Devuelve estadísticas de Pos/Neg/Even por símbolo.

        Args:
            symbol: Si se especifica, devuelve solo ese símbolo (en mayúsculas).
        Returns:
            Diccionario {symbol: {"pos": int, "neg": int, "even": int}}
        """
        if symbol is not None:
            sym = symbol.upper()
            st = self.stats.get(sym, {"pos": 0, "neg": 0, "even": 0})
            return {sym: {"pos": int(st.get("pos", 0)), "neg": int(st.get("neg", 0)), "even": int(st.get("even", 0))}}
        # todos los símbolos con valores seguros
        return {s: {"pos": int(v.get("pos", 0)), "neg": int(v.get("neg", 0)), "even": int(v.get("even", 0))} for s, v in self.stats.items()}

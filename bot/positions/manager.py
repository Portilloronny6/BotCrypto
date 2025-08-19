from typing import Dict, List, Optional
from .models import Position


class PositionManager:
    def __init__(self):
        self.positions: Dict[str, List[Position]] = {}
        # Estadísticas: {symbol: {tf: {side: {pos, neg, even}}}}
        # side ∈ {"long","short"}; tf es la temporalidad (p.ej. "1m").
        self.stats: Dict[str, Dict[str, Dict[str, Dict[str, int]]]] = {}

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
        # actualizar estadísticas por símbolo/TF/lado
        tf = str((meta or {}).get("interval") or interval or "ALL")
        side_key = 'long' if side == 'long' else 'short'
        bucket = self.stats.setdefault(symbol, {}).setdefault(tf, {}).setdefault(side_key, {"pos": 0, "neg": 0, "even": 0, "pnl": 0.0})
        if pnl > 0:
            bucket["pos"] += 1
            outcome = "POS"
        elif pnl < 0:
            bucket["neg"] += 1
            outcome = "NEG"
        else:
            bucket["even"] += 1
            outcome = "EVEN"
        # acumular PnL total por símbolo/TF/lado
        try:
            bucket["pnl"] = float(bucket.get("pnl", 0.0)) + float(pnl)
        except Exception:
            # fallback por si valores corruptos
            bucket["pnl"] = float(pnl)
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

    def get_stats(self, symbol: Optional[str] = None) -> Dict[str, Dict[str, Dict[str, Dict[str, int]]]]:
        """Devuelve estadísticas de Pos/Neg/Even por símbolo, TF y lado.

        Estructura: {symbol: {tf: {side: {pos,neg,even}}}}
        - side ∈ {"long","short"}
        """
        def _safe_bucket(d: Dict[str, Dict[str, Dict[str, int]]]) -> Dict[str, Dict[str, Dict[str, int]]]:
            out: Dict[str, Dict[str, Dict[str, int]]] = {}
            for tf, sides in (d or {}).items():
                tf_dict: Dict[str, Dict[str, int]] = {}
                if isinstance(sides, dict):
                    for side, vals in sides.items():
                        if not isinstance(vals, dict):
                            continue
                        tf_dict[side] = {
                            "pos": int(vals.get("pos", 0)),
                            "neg": int(vals.get("neg", 0)),
                            "even": int(vals.get("even", 0)),
                            "pnl": float(vals.get("pnl", 0.0)),
                        }
                out[str(tf)] = tf_dict
            return out

        if symbol is not None:
            sym = symbol.upper()
            return {sym: _safe_bucket(self.stats.get(sym, {}))}
        return {s: _safe_bucket(v) for s, v in self.stats.items()}

def calc_break_even(entry_price, margin, leverage, entry_type="maker", exit_type="taker",
                    maker_fee=0.0002, taker_fee=0.00055, funding_rate=0.0):
    """
    Calcula break-even para Long y Short considerando:
      - Comisiones maker/taker (entrada y salida)
      - Funding (rate en fracción: 0.01% => 0.0001)
    Devuelve dict con be_long/short (sin funding) y be_long_adj/short_adj (con funding).
    """
    fee_in = maker_fee if entry_type.lower() == "maker" else taker_fee
    fee_out = maker_fee if exit_type.lower() == "maker" else taker_fee

    # Valor nominal y tamaño (qty) en la cripto
    notional = margin * leverage
    qty = notional / entry_price

    # Break-even sin funding
    be_long = entry_price * (1 + fee_in) / (1 - fee_out)
    be_short = entry_price * (1 - fee_in) / (1 + fee_out)

    # Efecto del funding: funding = notional * funding_rate (USDT)
    # Convertir ese $ a impacto de precio por unidad de cripto
    delta_price = (notional * funding_rate) / qty if qty != 0 else 0.0

    # Ajustes: funding positivo:
    #   - Long paga -> su BE sube
    #   - Short cobra -> su BE baja
    be_long_adj = be_long + delta_price
    be_short_adj = be_short - delta_price

    # Costos aproximados de fees (en USDT) al entrar/salir cerca del BE
    fee_in_usdt = notional * fee_in
    # fee_out calculado sobre valor de salida aproximado al notional
    fee_out_usdt = notional * fee_out

    return {
        "notional": notional,
        "qty": qty,
        "fee_in": fee_in,
        "fee_out": fee_out,
        "fee_in_usdt": fee_in_usdt,
        "fee_out_usdt": fee_out_usdt,
        "be_long": be_long,
        "be_long_adj": be_long_adj,
        "be_short": be_short,
        "be_short_adj": be_short_adj,
        "delta_price_from_funding": delta_price,
    }


def pretty(num, nd=4):
    """Formatea un número con `nd` decimales."""
    return f"{num:.{nd}f}"


def main():
    """Ejecuta la calculadora interactiva de break-even para Bybit."""
    print("=== Calculadora de Break-Even Bybit (Futuros USDT) ===")

    # Entradas con defaults razonables
    def ask_float(prompt, default):
        """Pide un número flotante con valor por defecto."""
        raw = input(f"{prompt} [{default}]: ").strip()
        return float(raw) if raw else float(default)

    def ask_choice(prompt, default, choices=("maker", "taker")):
        """Solicita una opción válida dentro de `choices`."""
        raw = input(f"{prompt} ({'/'.join(choices)}) [{default}]: ").strip().lower()
        return raw if raw in choices else default

    entry_price = ask_float("Precio de entrada (USDT)", 4518.06)
    margin = ask_float("Margen (USDT)", 50)
    leverage = ask_float("Apalancamiento (x)", 10)
    entry_type = ask_choice("Tipo de orden de ENTRADA", "maker")
    exit_type = ask_choice("Tipo de orden de SALIDA", "taker")
    maker_fee = ask_float("Maker fee (fracción, p.ej. 0.0002 = 0.02%)", 0.0002)
    taker_fee = ask_float("Taker fee (fracción, p.ej. 0.00055 = 0.055%)", 0.00055)
    funding_rate = ask_float("Funding rate (fracción, p.ej. 0.0001 = 0.01%)", 0.0)

    res = calc_break_even(entry_price, margin, leverage, entry_type, exit_type,
                          maker_fee, taker_fee, funding_rate)

    print("\n--- Resultados ---")
    print(f"Tamaño nominal (notional): {pretty(res['notional'], 2)} USDT")
    print(f"Cantidad (qty):            {pretty(res['qty'], 6)} unidades")
    print(f"Fee entrada ({entry_type}): {pretty(res['fee_in'] * 100, 4)}%  ≈ {pretty(res['fee_in_usdt'], 4)} USDT")
    print(f"Fee salida ({exit_type}):  {pretty(res['fee_out'] * 100, 4)}%  ≈ {pretty(res['fee_out_usdt'], 4)} USDT")
    print(f"Funding rate:              {pretty(funding_rate * 100, 4)}%")
    print(f"Impacto en precio por funding: {pretty(res['delta_price_from_funding'], 4)} USDT\n")

    print("Break-even sin funding:")
    print(f"  Long  ≥ {pretty(res['be_long'], 4)} USDT")
    print(f"  Short ≤ {pretty(res['be_short'], 4)} USDT\n")

    print("Break-even AJUSTADO por funding:")
    print(f"  Long  ≥ {pretty(res['be_long_adj'], 4)} USDT")
    print(f"  Short ≤ {pretty(res['be_short_adj'], 4)} USDT\n")

    # Deltas vs precio de entrada
    d_long = res['be_long'] - entry_price
    d_short = entry_price - res['be_short']
    d_long_adj = res['be_long_adj'] - entry_price
    d_short_adj = entry_price - res['be_short_adj']

    print("Movimientos requeridos vs precio de entrada:")
    print(f"  Long  sin funding: +{pretty(d_long, 4)} USDT  ({pretty(100 * d_long / entry_price, 4)}%)")
    print(f"  Short sin funding: -{pretty(d_short, 4)} USDT  ({pretty(100 * d_short / entry_price, 4)}%)")
    print(f"  Long  con funding: +{pretty(d_long_adj, 4)} USDT ({pretty(100 * d_long_adj / entry_price, 4)}%)")
    print(f"  Short con funding: -{pretty(d_short_adj, 4)} USDT ({pretty(100 * d_short_adj / entry_price, 4)}%)")


if __name__ == "__main__":
    main()

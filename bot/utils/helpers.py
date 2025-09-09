def _fmt_num(x):
    try:
        xf = float(x)
        ax = abs(xf)
        if ax < 10:
            dec = 4
        elif ax < 100:
            dec = 3
        else:
            dec = 2
        return ("{:." + str(dec) + "f}").format(xf)
    except Exception:
        return str(x)

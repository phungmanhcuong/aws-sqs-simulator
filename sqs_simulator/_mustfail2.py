"""Must-fail probe for the Sonar check (never merged)."""


def scale(values: list, factor: float) -> list:
    out = []
    for value in values:
        if value > 0:
            out.append(value * factor)
        else:
            out.append(0.0)
    return out

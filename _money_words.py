"""Сумма прописью (BYN) — рубли словами + копейки цифрами.

Порт логики JS ``intWords``/``triplet``/``plural``/``moneyWords`` из
``sales-invoice-template.html`` на Python (§ печатная форма счёта, kind=invoice).
"""
from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

_ONES = ["", "один", "два", "три", "четыре", "пять", "шесть", "семь", "восемь", "девять"]
_ONES_F = ["", "одна", "две", "три", "четыре", "пять", "шесть", "семь", "восемь", "девять"]
_ONES_N = ["", "одно", *_ONES[2:]]
_TEENS = [
    "десять", "одиннадцать", "двенадцать", "тринадцать", "четырнадцать",
    "пятнадцать", "шестнадцать", "семнадцать", "восемнадцать", "девятнадцать",
]
_TENS = ["", "", "двадцать", "тридцать", "сорок", "пятьдесят", "шестьдесят", "семьдесят", "восемьдесят", "девяносто"]
_HUND = ["", "сто", "двести", "триста", "четыреста", "пятьсот", "шестьсот", "семьсот", "восемьсот", "девятьсот"]

_RUB = ("рубль", "рубля", "рублей")
_KOP = ("копейка", "копейки", "копеек")
_SCALES = (
    (10**15, ("квадриллион", "квадриллиона", "квадриллионов"), _ONES),
    (10**12, ("триллион", "триллиона", "триллионов"), _ONES),
    (10**9, ("миллиард", "миллиарда", "миллиардов"), _ONES),
    (10**6, ("миллион", "миллиона", "миллионов"), _ONES),
    (1000, ("тысяча", "тысячи", "тысяч"), _ONES_F),
)


def _plural(n: int, forms: tuple[str, str, str]) -> str:
    a, b = abs(n) % 100, abs(n) % 10
    if 10 < a < 20:
        return forms[2]
    if 1 < b < 5:
        return forms[1]
    if b == 1:
        return forms[0]
    return forms[2]


def _triplet(num: int, ones: list[str]) -> str:
    words = []
    h, t, o = num // 100, (num % 100) // 10, num % 10
    if h:
        words.append(_HUND[h])
    if t > 1:
        words.append(_TENS[t])
        if o:
            words.append(ones[o])
    elif t == 1:
        words.append(_TEENS[o])
    elif o:
        words.append(ones[o])
    return " ".join(words)


def number_words(n: int, *, neuter: bool = False) -> str:
    """Write a nonnegative whole number below 10**18 in Russian."""
    parts: list[str] = []
    for denominator, forms, ones in _SCALES:
        group, n = divmod(n, denominator)
        if group:
            parts.extend((_triplet(group, ones), _plural(group, forms)))
    if n:
        parts.append(_triplet(n, _ONES_N if neuter else _ONES))
    return " ".join(parts) or "ноль"


def quantity_words(n: int, forms: tuple[str, str, str], *, neuter: bool = False) -> str:
    return f"{number_words(n, neuter=neuter)} {_plural(n, forms)}"


def money_words(amount: Decimal) -> str:
    """«Сто восемь рублей 25 копеек» — рубли словами, копейки числом (BYN).

    Одно округление до копеек с переносом в рубли (иначе возможно «...100 копеек»).
    """
    neg = amount < 0
    cents = int((abs(amount) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    rub, kop = divmod(cents, 100)
    words = number_words(rub)
    words = words[0].upper() + words[1:]
    return f"{'минус ' if neg else ''}{words} {_plural(rub, _RUB)} {kop:02d} {_plural(kop, _KOP)}"

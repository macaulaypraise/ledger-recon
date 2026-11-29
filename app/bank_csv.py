"""Bank statement CSV import.

Expected header (extra columns are ignored):
    value_date,reference,narration,amount,currency
`amount` is in MAJOR units as printed on a statement ("12,500.00"); credits are
positive, debits negative. Re-importing a byte-identical file is a no-op.
"""

from __future__ import annotations

import csv
import hashlib
import io
from dataclasses import dataclass
from datetime import date
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from . import accounts as acc
from .money import MoneyError, to_minor

REQUIRED = ("value_date", "reference", "narration", "amount", "currency")


class BankStatementError(ValueError):
    pass


@dataclass
class ParsedLine:
    line_no: int
    value_date: date
    reference: str
    narration: str
    amount_minor: int
    currency: str


@dataclass
class ImportResult:
    statement_id: UUID
    imported: bool
    line_count: int


def parse(content: str) -> list[ParsedLine]:
    reader = csv.DictReader(io.StringIO(content.lstrip("﻿")))
    if reader.fieldnames is None:
        raise BankStatementError("empty file")
    header = [h.strip().lower() for h in reader.fieldnames]
    missing = [c for c in REQUIRED if c not in header]
    if missing:
        raise BankStatementError(f"missing columns: {', '.join(missing)}")
    reader.fieldnames = header

    lines: list[ParsedLine] = []
    for i, row in enumerate(reader, start=2):  # line 1 is the header
        if not any((v or "").strip() for v in row.values()):
            continue
        try:
            currency = row["currency"].strip().upper()
            amount = to_minor(row["amount"].strip().replace(",", ""), currency)
            value_date = date.fromisoformat(row["value_date"].strip())
        except (MoneyError, ValueError, AttributeError) as exc:
            raise BankStatementError(f"line {i}: {exc}") from exc
        if amount == 0:
            raise BankStatementError(f"line {i}: zero amount")
        lines.append(ParsedLine(i, value_date, (row["reference"] or "").strip(),
                                (row["narration"] or "").strip(), amount, currency))
    if not lines:
        raise BankStatementError("no data lines")
    return lines


async def import_statement(conn: AsyncConnection, content: str, *, filename: str = "",
                           account_code: str = acc.BANK) -> ImportResult:
    lines = parse(content)
    digest = hashlib.sha256(content.encode()).hexdigest()
    sid = (
        await conn.execute(
            text("INSERT INTO bank_statements (account_code, filename, content_sha256, line_count)"
                 " VALUES (:a, :f, :h, :n) ON CONFLICT (content_sha256) DO NOTHING RETURNING id"),
            {"a": account_code, "f": filename, "h": digest, "n": len(lines)},
        )
    ).scalar()
    if sid is None:
        row = (await conn.execute(text("SELECT id, line_count FROM bank_statements WHERE content_sha256 = :h"),
                                  {"h": digest})).one()
        return ImportResult(row.id, False, row.line_count)
    await conn.execute(
        text("INSERT INTO bank_statement_lines (statement_id, line_no, value_date, reference, narration,"
             " amount_minor, currency) VALUES (:s, :n, :d, :r, :na, :a, :c)"),
        [{"s": sid, "n": ln.line_no, "d": ln.value_date, "r": ln.reference, "na": ln.narration,
          "a": ln.amount_minor, "c": ln.currency} for ln in lines],
    )
    return ImportResult(sid, True, len(lines))

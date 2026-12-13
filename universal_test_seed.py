from __future__ import annotations

import argparse
import asyncio
import io
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import delete, select

from database import TestConfig, TestQuestion, TestSet, async_session_maker, engine
from file_parser import parse_questions_file
from universal_tests import json_dumps, validate_test_definition


def _preview_question(data: dict) -> SimpleNamespace:
    return SimpleNamespace(**data)


async def seed(path: Path, *, target_slug: str = "diagnostics") -> tuple[int, int]:
    parsed = await parse_questions_file(io.BytesIO(path.read_bytes()), path.name)
    questions = parsed.get("questions", [])
    formulas = parsed.get("formulas", [])
    if not questions:
        raise ValueError("В файле не найдено вопросов.")
    errors = validate_test_definition([_preview_question(item) for item in questions], formulas)
    if errors:
        raise ValueError("Файл не прошёл проверку:\n- " + "\n- ".join(errors))

    slug = (target_slug or "diagnostics").strip()
    if not slug:
        raise ValueError("target_slug не может быть пустым.")

    async with async_session_maker() as session:
        async with session.begin():
            test_set = (await session.execute(
                select(TestSet).where(TestSet.slug == slug)
            )).scalar_one_or_none()
            if test_set is None:
                test_set = TestSet(
                    title=slug,
                    slug=slug,
                    is_enabled=True,
                    show_progress=True,
                )
                session.add(test_set)
                await session.flush()

            await session.execute(
                delete(TestQuestion).where(TestQuestion.test_set_id == test_set.id)
            )
            session.add_all(
                TestQuestion(
                    test_set_id=test_set.id,
                    sort_order=index,
                    order_num=index + 1,
                    **item,
                )
                for index, item in enumerate(questions)
            )
            test_set.formulas_json = json_dumps(formulas) if formulas else None
            test_set.formulas_enabled = bool(formulas)
            test_set.calculation_enabled = bool(formulas)

            if slug == "diagnostics":
                config = await session.get(TestConfig, 1)
                if config is None:
                    config = TestConfig(id=1)
                    session.add(config)
                config.formulas_json = json_dumps(formulas) if formulas else None
                config.formulas_enabled = bool(formulas)
    return len(questions), len(formulas)


async def main() -> None:
    parser = argparse.ArgumentParser(description="Validate and load a universal test.")
    parser.add_argument("file", type=Path)
    parser.add_argument("--slug", default="diagnostics", help="Target TestSet slug (default: diagnostics)")
    args = parser.parse_args()
    try:
        question_count, formula_count = await seed(args.file, target_slug=args.slug)
        print(f"Seed complete (slug={args.slug}): questions={question_count} formulas={formula_count}")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())

import io
import csv
import re
import zipfile
from xml.etree import ElementTree
try:
    from docx import Document
except ModuleNotFoundError:
    Document = None
try:
    from pypdf import PdfReader
except ModuleNotFoundError:
    PdfReader = None
try:
    import openpyxl
except ModuleNotFoundError:
    openpyxl = None

from universal_tests import (
    HORIZONTAL_VALUES,
    QUESTION_TYPE_CHOICE,
    is_truthy,
    json_dumps,
    normalize_question_type,
    normalize_variable_name,
)


MAX_ARCHIVE_UNCOMPRESSED_BYTES = 50 * 1024 * 1024  # 50 MB guard against ZIP bombs
MAX_ARCHIVE_ENTRIES = 2000


def _validate_zip_archive(raw: bytes) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            infos = archive.infolist()
            if len(infos) > MAX_ARCHIVE_ENTRIES:
                raise ValueError("Архив содержит слишком много файлов.")
            total_uncompressed = sum(max(0, int(info.file_size)) for info in infos)
            if total_uncompressed > MAX_ARCHIVE_UNCOMPRESSED_BYTES:
                raise ValueError("Размер распакованного архива превышает безопасный лимит (50 МБ).")
    except zipfile.BadZipFile as exc:
        raise ValueError("Повреждённый архив документа (ZIP/OOXML).") from exc


def _decode_text_bytes(raw: bytes) -> str:
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        try:
            return raw.decode("cp1251")
        except UnicodeDecodeError:
            return raw.decode("utf-8", errors="replace")


async def parse_file(file_bytes: io.BytesIO, filename: str) -> str:
    import asyncio
    text = ""
    file_extension = filename.rsplit('.', 1)[-1].lower() if '.' in filename else ""
    file_bytes.seek(0)
    raw_bytes = file_bytes.read()

    if file_extension in {'txt', 'md', 'csv'}:
        text = _decode_text_bytes(raw_bytes)
    elif file_extension == 'pdf':
        if PdfReader is None:
            raise RuntimeError("Для чтения PDF нужен пакет pypdf.")
        def parse_pdf() -> str:
            reader = PdfReader(io.BytesIO(raw_bytes))
            parts: list[str] = []
            for page in reader.pages:
                extracted = page.extract_text() or ""
                if extracted:
                    parts.append(extracted)
            return "\n".join(parts)
        text = await asyncio.to_thread(parse_pdf)
    elif file_extension == 'docx':
        if Document is None:
            raise RuntimeError("Для чтения DOCX нужен пакет python-docx.")
        def parse_docx() -> str:
            _validate_zip_archive(raw_bytes)
            doc = Document(io.BytesIO(raw_bytes))
            parts: list[str] = []
            for para in doc.paragraphs:
                if para.text and para.text.strip():
                    parts.append(para.text)
            for table in doc.tables:
                for row in table.rows:
                    row_cells = [cell.text.strip() for cell in row.cells if cell.text and cell.text.strip()]
                    if row_cells:
                        parts.append(" | ".join(row_cells))
            return "\n".join(parts)
        text = await asyncio.to_thread(parse_docx)
    elif file_extension == 'xlsx':
        if openpyxl is None:
            raise RuntimeError("Для чтения XLSX нужен пакет openpyxl.")
        def parse_xlsx() -> str:
            _validate_zip_archive(raw_bytes)
            workbook = openpyxl.load_workbook(io.BytesIO(raw_bytes), read_only=True, data_only=True)
            try:
                parts: list[str] = []
                for sheet in workbook.worksheets:
                    for row in sheet.iter_rows(values_only=True):
                        row_vals = [str(cell).strip() for cell in row if cell is not None and str(cell).strip()]
                        if row_vals:
                            parts.append(" ".join(row_vals))
                return "\n".join(parts)
            finally:
                workbook.close()
        text = await asyncio.to_thread(parse_xlsx)

    return text.strip()


async def parse_questions_file(file_bytes: io.BytesIO, filename: str) -> dict[str, list[dict]]:
    import asyncio
    questions = []
    formulas = []
    file_extension = filename.split('.')[-1].lower()

    if file_extension == 'xlsx':
        def parse_xlsx_questions():
            raw_xlsx = file_bytes.read()
            _validate_zip_archive(raw_xlsx)
            if openpyxl is not None:
                workbook = openpyxl.load_workbook(io.BytesIO(raw_xlsx), data_only=False)
                sheets = [(ws.title, list(ws.iter_rows(min_row=1, values_only=True))) for ws in workbook.worksheets]
            else:
                sheets = _read_xlsx_sheets(raw_xlsx)
            rows = next((sheet_rows for title, sheet_rows in sheets if title.strip().lower() not in {"formulas", "формулы"}), [])
            question_rows, inline_formula_rows = _partition_question_and_formula_rows(rows)
            questions.extend(_parse_question_rows(question_rows))
            formulas.extend(_parse_formula_rows(inline_formula_rows))
            formula_rows = next((sheet_rows for title, sheet_rows in sheets if title.strip().lower() in {"formulas", "формулы"}), None)
            if formula_rows:
                formulas.extend(_parse_formula_rows(formula_rows))

        await asyncio.to_thread(parse_xlsx_questions)

    elif file_extension in {'txt', 'csv'}:
        content = _decode_tabular_text(file_bytes.read())
        if file_extension == 'txt' and _looks_like_block_format(content):
            parsed = parse_questions_txt_blocks(content)
            questions.extend(parsed.get("questions", []))
            formulas.extend(parsed.get("formulas", []))
        else:
            rows = _read_delimited_rows(content)
            question_rows, formula_rows = _partition_question_and_formula_rows(rows)
            q_parsed = _parse_question_rows(question_rows)
            if not q_parsed and file_extension == 'txt':
                parsed = parse_questions_txt_blocks(content)
                questions.extend(parsed.get("questions", []))
                formulas.extend(parsed.get("formulas", []))
            else:
                questions.extend(q_parsed)
                formulas.extend(_parse_formula_rows(formula_rows))

    return {"questions": questions, "formulas": formulas}


async def parse_formulas_file(file_bytes: io.BytesIO, filename: str) -> list[dict]:
    import asyncio

    extension = filename.rsplit('.', 1)[-1].lower()
    if extension == 'xlsx':
        def parse_xlsx_formulas():
            raw_xlsx = file_bytes.read()
            _validate_zip_archive(raw_xlsx)
            if openpyxl is not None:
                workbook = openpyxl.load_workbook(io.BytesIO(raw_xlsx), data_only=False)
                sheet = next(
                    (ws for ws in workbook.worksheets if ws.title.strip().lower() in {"formulas", "формулы"}),
                    workbook.active,
                )
                rows = list(sheet.iter_rows(min_row=1, values_only=True))
            else:
                sheets = _read_xlsx_sheets(raw_xlsx)
                rows = next((sheet_rows for title, sheet_rows in sheets if title.strip().lower() in {"formulas", "формулы"}), sheets[0][1] if sheets else [])
            _, formula_rows = _split_formula_section(rows)
            return _parse_formula_rows(formula_rows or rows)

        return await asyncio.to_thread(parse_xlsx_formulas)

    if extension in {'txt', 'csv'}:
        content = _decode_tabular_text(file_bytes.read())
        rows = _read_delimited_rows(content)
        _, formula_rows = _split_formula_section(rows)
        return _parse_formula_rows(formula_rows or rows)

    raise ValueError("Поддерживаются только файлы .xlsx, .csv и .txt.")


def _parse_question_rows(rows) -> list[dict]:
    rows = [tuple(row or []) for row in rows]
    first_real_index = next((index for index, row in enumerate(rows) if any(_cell_text(cell) for cell in row)), None)
    first_real = rows[first_real_index] if first_real_index is not None else ()
    new_format = _looks_like_new_test_format(first_real)
    has_header = _looks_like_question_header(first_real)
    schema = _build_question_schema(first_real) if has_header else None
    result = []
    for row_index, row in enumerate(rows):
        if not any(_cell_text(cell) for cell in row):
            continue
        if has_header and row_index == first_real_index:
            continue
        if new_format:
            parsed = _parse_new_question_row(row, len(result), schema)
        else:
            parsed = _parse_legacy_question_row(row)
        if parsed:
            result.append(parsed)
    return result


def _split_formula_section(rows) -> tuple[list, list]:
    question_rows = []
    formula_rows = []
    target = question_rows
    for row in rows:
        first = str(row[0]).strip().lower() if row else ""
        if first in {"[formulas]", "formulas", "формулы", "[формулы]"}:
            target = formula_rows
            continue
        target.append(row)
    return question_rows, formula_rows


def _partition_question_and_formula_rows(rows) -> tuple[list, list]:
    first_real = next((row for row in rows if row and any(_cell_text(cell) for cell in row)), ())
    if _looks_like_formula_header(first_real):
        return [], list(rows)
    return _split_formula_section(rows)


def _looks_like_formula_header(row) -> bool:
    first = _cell_text(row[0] if len(row) > 0 else None).lower()
    second = _cell_text(row[1] if len(row) > 1 else None).lower()
    return first in {"переменная", "variable", "name", "название"} and second in {"формула", "formula", "expression"}


def _parse_legacy_question_row(row) -> dict | None:
    if not _cell_text(row[0] if len(row) > 0 else None):
        return None
    if _cell_text(row[0]).lower().startswith('вопрос') or _cell_text(row[1] if len(row) > 1 else None).lower().startswith('категория'):
        return None
    return {
        'text': _cell_text(row[0]),
        'category': _cell_text(row[1] if len(row) > 1 else None) or 'general',
        'is_reverse': is_truthy(row[2] if len(row) > 2 else None),
    }


def _parse_new_question_row(row, index: int, schema: dict | None = None) -> dict | None:
    question_text = _cell_text(row[1] if len(row) > 1 else None)
    if not question_text:
        return None
    options = _parse_answer_options_from_row(row, schema) if schema else _parse_answer_options(row[6:])
    type_column = schema.get("type_column") if schema else None
    raw_type = _cell_text(row[type_column]) if type_column is not None and type_column < len(row) else None
    return {
        'text': question_text,
        'category': 'general',
        'is_reverse': False,
        'comment': _cell_text(row[2] if len(row) > 2 else None) or None,
        'variable_name': normalize_variable_name(row[3] if len(row) > 3 else None, f"answer_{index + 1:02d}"),
        'allow_custom_answer': is_truthy(row[4] if len(row) > 4 else None),
        'buttons_layout': 'horizontal' if _cell_text(row[5] if len(row) > 5 else None).lower() in HORIZONTAL_VALUES else 'vertical',
        'answer_options_json': json_dumps(options) if options else None,
        'question_type': normalize_question_type(raw_type, QUESTION_TYPE_CHOICE if options else "text"),
    }


def _parse_answer_options(cells) -> list[dict]:
    values = [_cell_text(cell) for cell in cells if _cell_text(cell)]
    if not values:
        return []

    numbers = [_to_float_or_none(value) for value in values]
    if all(item is not None for item in numbers):
        return [{"text": value, "value": number} for value, number in zip(values, numbers)]

    split_at = None
    for candidate in range(1, len(values)):
        labels = values[:candidate]
        numeric_tail = values[candidate:]
        if (
            len(numeric_tail) == len(labels)
            and all(_to_float_or_none(item) is not None for item in numeric_tail)
            and all(_to_float_or_none(item) is None for item in labels)
        ):
            split_at = candidate
            break

    if split_at is None:
        return [{"text": value, "value": _to_float_or_none(value)} for value in values]

    labels = values[:split_at]
    numeric_tail = values[split_at:]
    return [{"text": label, "value": _to_float_or_none(numeric_tail[index])} for index, label in enumerate(labels)]


def _parse_answer_options_from_row(row, schema: dict) -> list[dict]:
    option_columns = schema.get("option_columns", [])
    value_columns = schema.get("value_columns", [])
    options = []
    for option_index, column in enumerate(option_columns):
        label = _cell_text(row[column] if column < len(row) else None)
        if not label:
            continue
        value_column = value_columns[option_index] if option_index < len(value_columns) else None
        value_text = _cell_text(row[value_column] if value_column is not None and value_column < len(row) else None)
        options.append({"text": label, "value": _to_float_or_none(value_text or label)})
    return options


def _parse_formula_rows(rows) -> list[dict]:
    formulas = []
    for row in rows:
        if not row or not any(_cell_text(cell) for cell in row):
            continue
        first = _cell_text(row[0])
        second = _cell_text(row[1] if len(row) > 1 else None)
        if first.lower() in {"переменная", "variable", "name", "название"}:
            continue
        if first.lower() == "formula" and len(row) > 2:
            first = _cell_text(row[1])
            second = _cell_text(row[2])
        if first and second:
            second = second.lstrip("=").strip()
            formulas.append({"name": normalize_variable_name(first, f"formula_{len(formulas) + 1}"), "formula": second})
    return formulas


def _looks_like_new_test_format(row) -> bool:
    cells = [_cell_text(cell).lower() for cell in row[:6]]
    if any("свой" in cell or "комментар" in cell or "переменн" in cell for cell in cells):
        return True
    first = _cell_text(row[0] if len(row) > 0 else None)
    second = _cell_text(row[1] if len(row) > 1 else None)
    return first.isdigit() and bool(second)


def _looks_like_question_header(row) -> bool:
    cells = [_cell_text(cell).lower() for cell in row[:6]]
    return any(cell == "вопрос" for cell in cells) and any(cell.startswith("номер") for cell in cells)


def _build_question_schema(header) -> dict:
    option_columns = []
    value_columns = []
    type_column = None
    for index, raw_cell in enumerate(header):
        if index < 6:
            continue
        cell = _cell_text(raw_cell).lower().replace("ё", "е")
        if not cell:
            continue
        if "тип" in cell or cell == "type" or cell == "question_type":
            type_column = index
        elif "значен" in cell or "балл" in cell or cell.startswith("value"):
            value_columns.append(index)
        elif "вариант" in cell or cell.startswith("option") or cell.startswith("answer"):
            option_columns.append(index)
    return {"option_columns": option_columns, "value_columns": value_columns, "type_column": type_column}


def _decode_tabular_text(raw: bytes) -> str:
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        try:
            return raw.decode("cp1251")
        except UnicodeDecodeError as exc:
            raise ValueError("Не удалось определить кодировку файла. Сохраните CSV в UTF-8.") from exc


def _read_delimited_rows(content: str) -> list[list[str]]:
    sample = content[:8192]
    try:
        delimiter = csv.Sniffer().sniff(sample, delimiters="|;,\t").delimiter
    except csv.Error:
        delimiter = max(("|", ";", ",", "\t"), key=lambda item: sample.count(item))
    return list(csv.reader(io.StringIO(content, newline=""), delimiter=delimiter))


def _read_xlsx_sheets(raw: bytes) -> list[tuple[str, list[tuple]]]:
    main_ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel_ns = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    package_rel_ns = "http://schemas.openxmlformats.org/package/2006/relationships"

    _validate_zip_archive(raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        shared_strings = []
        if "xl/sharedStrings.xml" in archive.namelist():
            root = ElementTree.fromstring(archive.read("xl/sharedStrings.xml"))
            for item in root.findall(f"{{{main_ns}}}si"):
                shared_strings.append("".join(node.text or "" for node in item.iter(f"{{{main_ns}}}t")))

        workbook = ElementTree.fromstring(archive.read("xl/workbook.xml"))
        relationships = ElementTree.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        targets = {
            item.attrib["Id"]: item.attrib["Target"]
            for item in relationships.findall(f"{{{package_rel_ns}}}Relationship")
        }

        result = []
        for sheet in workbook.findall(f".//{{{main_ns}}}sheet"):
            title = sheet.attrib.get("name", "Sheet")
            relation_id = sheet.attrib.get(f"{{{rel_ns}}}id")
            target = targets.get(relation_id, "")
            path = target.lstrip("/")
            if not path.startswith("xl/"):
                path = f"xl/{path}"
            sheet_root = ElementTree.fromstring(archive.read(path))
            rows = []
            for row in sheet_root.findall(f".//{{{main_ns}}}row"):
                values: list[object] = []
                for cell in row.findall(f"{{{main_ns}}}c"):
                    reference = cell.attrib.get("r", "A1")
                    letters = re.match(r"[A-Z]+", reference)
                    column_index = _xlsx_column_index(letters.group(0) if letters else "A")
                    while len(values) <= column_index:
                        values.append(None)
                    cell_type = cell.attrib.get("t")
                    formula = cell.find(f"{{{main_ns}}}f")
                    value_node = cell.find(f"{{{main_ns}}}v")
                    if formula is not None:
                        value: object = f"={formula.text or ''}"
                    elif cell_type == "inlineStr":
                        value = "".join(node.text or "" for node in cell.iter(f"{{{main_ns}}}t"))
                    elif value_node is None:
                        value = None
                    elif cell_type == "s":
                        value = shared_strings[int(value_node.text or "0")]
                    elif cell_type in {"str", "b"}:
                        value = value_node.text or ""
                    else:
                        raw_value = value_node.text or ""
                        try:
                            number = float(raw_value)
                            value = int(number) if number.is_integer() else number
                        except ValueError:
                            value = raw_value
                    values[column_index] = value
                rows.append(tuple(values))
            result.append((title, rows))
        return result


def _xlsx_column_index(letters: str) -> int:
    result = 0
    for char in letters:
        result = result * 26 + (ord(char) - ord("A") + 1)
    return result - 1


def _cell_text(value) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _to_float_or_none(value):
    try:
        return float(str(value).replace(",", "."))
    except (TypeError, ValueError):
        return None


def _looks_like_block_format(content: str) -> bool:
    lower = content.lower()
    has_q = bool(re.search(r"(?:вопрос\s*\d*|question\s*\d*)\s*[:.-]", lower))
    has_fields = any(k in lower for k in ("переменная:", "variable:", "варианты:", "свой ответ:", "кнопки:"))
    return has_q or has_fields


def parse_questions_txt_blocks(content: str) -> dict[str, list[dict]]:
    lines = content.splitlines()
    questions: list[dict] = []
    formulas: list[dict] = []
    in_formulas_section = False
    formula_lines: list[str] = []

    blocks: list[list[str]] = []
    current_block: list[str] = []

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            if current_block:
                blocks.append(current_block)
                current_block = []
            continue
        if line.upper().startswith("[FORMULA") or line.upper().startswith("[ФОРМУЛ"):
            in_formulas_section = True
            if current_block:
                blocks.append(current_block)
                current_block = []
            continue
        if in_formulas_section:
            formula_lines.append(line)
            continue
        if line.startswith("---"):
            if current_block:
                blocks.append(current_block)
                current_block = []
            continue
        if re.match(r"^(?:вопрос\s*\d*|question\s*\d*)\s*[:.-]", line, re.IGNORECASE) and current_block:
            has_q = any(re.match(r"^(?:вопрос\s*\d*|question\s*\d*)\s*[:.-]", l, re.IGNORECASE) for l in current_block)
            if has_q:
                blocks.append(current_block)
                current_block = []
        current_block.append(line)

    if current_block:
        blocks.append(current_block)

    for block in blocks:
        q_text = ""
        variable_name = None
        category = "general"
        comment = None
        allow_custom_answer = False
        buttons_layout = "vertical"
        question_type = None
        options: list[dict] = []
        in_options = False

        for line in block:
            m_q = re.match(r"^(?:вопрос\s*\d*|question\s*\d*)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_var = re.match(r"^(?:переменная|variable|var)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_cat = re.match(r"^(?:категория|category)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_com = re.match(r"^(?:комментарий|comment)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_cust = re.match(r"^(?:свой ответ|custom(?: answer)?)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_btn = re.match(r"^(?:кнопки|buttons|layout)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_type = re.match(r"^(?:тип|type|question_type)\s*[:.-]?\s*(.*)$", line, re.IGNORECASE)
            m_opts = re.match(r"^(?:варианты(?: ответов)?|options|answers)\s*[:.-]?\s*$", line, re.IGNORECASE)

            if m_var:
                in_options = False
                val = m_var.group(1).strip()
                if val:
                    variable_name = normalize_variable_name(val, f"answer_{len(questions) + 1:02d}")
            elif m_cat:
                in_options = False
                val = m_cat.group(1).strip()
                if val:
                    category = val
            elif m_com:
                in_options = False
                val = m_com.group(1).strip()
                if val:
                    comment = val
            elif m_cust:
                in_options = False
                allow_custom_answer = is_truthy(m_cust.group(1).strip())
            elif m_btn:
                in_options = False
                btn_str = m_btn.group(1).strip().lower()
                buttons_layout = "horizontal" if btn_str in HORIZONTAL_VALUES else "vertical"
            elif m_type:
                in_options = False
                question_type = normalize_question_type(m_type.group(1).strip())
            elif m_opts:
                in_options = True
            elif in_options or re.match(r"^(?:[-*•]|\d+[\.)])\s+", line):
                opt_line = re.sub(r"^(?:[-*•]|\d+[\.)])\s*", "", line).strip()
                m_val = re.search(r"(=|:)\s*(-?\d+(?:[.,]\d+)?)\s*$", opt_line)
                if m_val:
                    opt_text = opt_line[:m_val.start()].strip()
                    opt_val = _to_float_or_none(m_val.group(2))
                else:
                    opt_text = opt_line
                    opt_val = None
                if opt_text:
                    options.append({"text": opt_text, "value": opt_val})
            elif m_q and m_q.group(1).strip():
                in_options = False
                q_text = m_q.group(1).strip()
            elif not q_text and not in_options:
                q_text = line

        if q_text:
            var_name = variable_name or f"answer_{len(questions) + 1:02d}"
            questions.append({
                "text": q_text,
                "category": category,
                "variable_name": var_name,
                "comment": comment,
                "allow_custom_answer": allow_custom_answer,
                "buttons_layout": buttons_layout,
                "answer_options_json": json_dumps(options) if options else None,
                "question_type": question_type or (QUESTION_TYPE_CHOICE if options else "text"),
            })

    for f_line in formula_lines:
        m = re.match(r"^([^=:]+)[=:](.+)$", f_line)
        if m:
            name = normalize_variable_name(m.group(1).strip(), f"formula_{len(formulas) + 1}")
            expr = m.group(2).strip()
            if name and expr:
                formulas.append({"name": name, "formula": expr})

    return {"questions": questions, "formulas": formulas}

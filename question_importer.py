
from __future__ import annotations

from pathlib import Path
from typing import Any, TYPE_CHECKING

from gift_parser import GiftParseError, parse_gift_file_with_report
from csv_importer import parse_csv_file, CSVImportError

if TYPE_CHECKING:
    from db_manager import ExamDatabase



class QuestionImportError(Exception):
    """Lỗi khi import câu hỏi vào ngân hàng."""


def import_questions(
    db: ExamDatabase,
    session_id: str,
    file_path: str | Path,
) -> dict[str, Any]:
    """
    Đọc file GIFT hoặc CSV và lưu toàn bộ câu hỏi vào SQLite
    trong một transaction.
    """

    if not session_id or not session_id.strip():
        raise QuestionImportError("Mã ca thi không được để trống.")

    if not hasattr(db, "add_questions_batch"):
        raise QuestionImportError(
            "Database chưa hỗ trợ import câu hỏi hàng loạt."
        )

    path = Path(file_path)

    if not path.is_file():
        raise QuestionImportError(f"Không tìm thấy file: {path}")

    extension = path.suffix.lower()
    skipped_notes: list[str] = []

    try:
        if extension == ".gift":
            report = parse_gift_file_with_report(str(path))
            questions = report["questions"]
            skipped_notes = list(report.get("skipped") or [])
        elif extension == ".csv":
            questions = parse_csv_file(path)
        else:
            raise QuestionImportError(
                "Chỉ hỗ trợ file .gift và .csv."
            )

    except (GiftParseError, CSVImportError) as exc:
        raise QuestionImportError(str(exc)) from exc

    if not questions:
        raise QuestionImportError("File không có câu hỏi hợp lệ.")

    try:
        if session_id.strip().upper() == "BANK" and hasattr(db, "add_bank_questions"):
            inserted_ids = db.add_bank_questions(questions)
        else:
            inserted_ids = db.add_questions_batch(
                session_id=session_id,
                questions=questions,
            )
    except Exception as exc:
        raise QuestionImportError(
            f"Không thể import câu hỏi: {exc}"
        ) from exc

    imported = len(inserted_ids)

    return {
        "total": len(questions),
        "imported": imported,
        "failed": len(questions) - imported,
        "skipped": len(skipped_notes),
        "warnings": skipped_notes,
        "question_ids": inserted_ids,
    }

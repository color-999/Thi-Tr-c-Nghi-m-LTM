
import csv
from pathlib import Path
from typing import Any


class CSVImportError(Exception):
    """Lỗi khi đọc hoặc kiểm tra file CSV."""


REQUIRED_COLUMNS = [
    "content",
    "options",
    "correct",
]


def parse_csv(text: str) -> list[dict[str, Any]]:
    """
    Đọc nội dung CSV và chuyển thành danh sách câu hỏi.

    Các cột bắt buộc:
    content, options, correct

    Các cột tùy chọn:
    chapter, level, q_type, points, weights
    """

    if not isinstance(text, str) or not text.strip():
        raise CSVImportError("File CSV đang trống.")

    reader = csv.DictReader(text.splitlines())

    if not reader.fieldnames:
        raise CSVImportError("CSV không có dòng tiêu đề.")

    reader.fieldnames = [
        name.strip().lower() if name else ""
        for name in reader.fieldnames
    ]

    missing = [
        column for column in REQUIRED_COLUMNS
        if column not in reader.fieldnames
    ]

    if missing:
        raise CSVImportError(
            "Thiếu cột bắt buộc: " + ", ".join(missing)
        )

    questions = []

    for line_number, row in enumerate(reader, start=2):
        try:
            content = (row.get("content") or "").strip()
            options_raw = (row.get("options") or "").strip()
            correct_raw = (row.get("correct") or "").strip()

            if not content:
                raise ValueError("Nội dung câu hỏi bị trống.")

            if not options_raw:
                raise ValueError("Chưa có lựa chọn.")

            if not correct_raw:
                raise ValueError("Chưa có đáp án đúng.")

            options = {}

            for item in options_raw.split("|"):
                if ":" not in item:
                    raise ValueError(
                        "Lựa chọn phải có dạng A:Nội dung."
                    )

                label, value = item.split(":", 1)
                label = label.strip().upper()
                value = value.strip()

                if not label or not value:
                    raise ValueError("Lựa chọn không hợp lệ.")

                if label in options:
                    raise ValueError(
                        f"Lựa chọn {label} bị trùng."
                    )

                options[label] = value

            correct = [
                item.strip().upper()
                for item in correct_raw.split("|")
                if item.strip()
            ]

            if not correct:
                raise ValueError("Chưa xác định đáp án đúng.")

            for answer in correct:
                if answer not in options:
                    raise ValueError(
                        f"Đáp án {answer} không tồn tại trong lựa chọn."
                    )

            q_type = (
                row.get("q_type") or
                ("multiple" if len(correct) > 1 else "single")
            ).strip().lower()

            if q_type not in ("single", "multiple", "weighted"):
                raise ValueError("Loại câu hỏi không hợp lệ.")

            points_raw = (row.get("points") or "1").strip()
            points = float(points_raw)

            if points <= 0:
                raise ValueError("Điểm câu hỏi phải lớn hơn 0.")

            weights = None
            weights_raw = (row.get("weights") or "").strip()

            if weights_raw:
                weights = {}

                for item in weights_raw.split("|"):
                    if ":" not in item:
                        raise ValueError(
                            "Trọng số phải có dạng A:0.5."
                        )

                    label, value = item.split(":", 1)
                    label = label.strip().upper()
                    weight = float(value.strip())

                    if label not in options:
                        raise ValueError(
                            f"Trọng số của đáp án {label} không hợp lệ."
                        )

                    if weight < -1.0 or weight > 1.0:
                        raise ValueError("Trọng số phải nằm trong khoảng [-1.0, 1.0].")

                    weights[label] = weight

            if q_type == "weighted" and weights is None:
                raise ValueError(
                    "Câu hỏi có trọng số phải khai báo weights."
                )

            questions.append({
                "content": content,
                "options": options,
                "correct": correct,
                "q_type": q_type,
                "chapter": (row.get("chapter") or "").strip(),
                "level": (row.get("level") or "").strip(),
                "points": points,
                "weights": weights,
            })

        except (ValueError, TypeError) as exc:
            raise CSVImportError(
                f"Lỗi tại dòng {line_number}: {exc}"
            ) from exc

    if not questions:
        raise CSVImportError("CSV không chứa câu hỏi nào.")

    return questions


def parse_csv_file(file_path: str | Path) -> list[dict[str, Any]]:
    """Đọc và phân tích câu hỏi từ file CSV."""

    path = Path(file_path)

    if not path.exists():
        raise CSVImportError(f"Không tìm thấy file: {path}")

    try:
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError) as exc:
        raise CSVImportError(f"Không đọc được file CSV: {exc}") from exc

    return parse_csv(text)

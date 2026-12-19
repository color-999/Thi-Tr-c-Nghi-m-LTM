
import random
from typing import Any


class ExamGenerationError(Exception):
    """Lỗi khi sinh đề thi theo ma trận."""
    pass


def validate_matrix(matrix: dict[str, dict[str, int]]) -> int:
    """
    Kiểm tra ma trận đề thi.

    Ví dụ:
    {
        "Chương 1": {
            "de": 2,
            "trung_binh": 1,
            "kho": 1
        },
        "Chương 2": {
            "de": 1,
            "trung_binh": 2,
            "kho": 0
        }
    }
    """
    if not isinstance(matrix, dict) or not matrix:
        raise ExamGenerationError("Ma trận đề thi không được để trống.")

    total = 0

    for chapter, levels in matrix.items():
        if not isinstance(chapter, str) or not chapter.strip():
            raise ExamGenerationError("Tên chương không hợp lệ.")

        if not isinstance(levels, dict) or not levels:
            raise ExamGenerationError(
                f"Chương '{chapter}' chưa có mức độ câu hỏi."
            )

        for level, quantity in levels.items():
            if not isinstance(level, str) or not level.strip():
                raise ExamGenerationError("Tên mức độ không hợp lệ.")

            if isinstance(quantity, bool) or not isinstance(quantity, int):
                raise ExamGenerationError(
                    f"Số lượng câu hỏi ở {chapter} - {level} phải là số nguyên."
                )

            if quantity < 0:
                raise ExamGenerationError(
                    f"Số lượng câu hỏi ở {chapter} - {level} không được âm."
                )

            total += quantity

    if total == 0:
        raise ExamGenerationError("Tổng số câu hỏi phải lớn hơn 0.")

    return total


def generate_exam(
    questions: list[dict[str, Any]],
    matrix: dict[str, dict[str, int]],
    seed: int | None = None
) -> dict[str, Any]:
    """
    Chọn câu hỏi từ ngân hàng theo ma trận chương và mức độ.

    Không thực hiện xáo trộn đề thi cuối cùng.
    Phần xáo trộn được giao cho exam_logic.py của TV4.
    """
    total_required = validate_matrix(matrix)

    if not questions:
        raise ExamGenerationError("Ngân hàng câu hỏi đang trống.")

    rng = random.Random(seed)
    selected_questions = []
    breakdown = {}

    for chapter, levels in matrix.items():
        breakdown[chapter] = {}

        for level, quantity in levels.items():
            if quantity == 0:
                breakdown[chapter][level] = 0
                continue

            ch_filter = chapter.strip()
            lv_filter = level.strip().lower()
            candidates = [
                question for question in questions
                if (ch_filter == "*" or str(question.get("chapter", "")).strip() == ch_filter)
                and (lv_filter == "*" or str(question.get("level", "")).strip().lower() == lv_filter)
            ]

            if len(candidates) < quantity:
                raise ExamGenerationError(
                    f"Không đủ câu hỏi cho {chapter} - {level}. "
                    f"Cần {quantity}, hiện có {len(candidates)}."
                )

            chosen = rng.sample(candidates, quantity)

            selected_questions.extend(chosen)
            breakdown[chapter][level] = len(chosen)

    if len(selected_questions) != total_required:
        raise ExamGenerationError("Số lượng câu hỏi được chọn không chính xác.")

    # Chuẩn hóa điểm: giữ tỷ lệ điểm gốc của từng câu và đảm bảo tổng tối đa = 10.
    selected_questions = [dict(q) for q in selected_questions]
    raw_total = sum(max(0.0, float(q.get("points") or 1.0)) for q in selected_questions)
    if raw_total <= 0:
        each = round(10.0 / total_required, 4)
        for question in selected_questions:
            question["points"] = each
    else:
        for question in selected_questions:
            weight = max(0.0, float(question.get("points") or 1.0))
            question["points"] = round((weight / raw_total) * 10.0, 4)

    # Bù sai số làm tròn vào câu cuối để tổng điểm tối đa chính xác bằng 10.
    rounding_delta = round(10.0 - sum(float(q["points"]) for q in selected_questions), 4)
    selected_questions[-1]["points"] = round(
        float(selected_questions[-1]["points"]) + rounding_delta, 4
    )

    return {
        "total": len(selected_questions),
        "questions": selected_questions,
        "breakdown": breakdown
    }

def generate_exam_from_database(
    db,
    session_id: str,
    matrix: dict[str, dict[str, int]],
    seed: int | None = None
) -> dict[str, Any]:
    """
    Lấy câu hỏi từ SQLite và sinh đề theo ma trận.

    db: đối tượng ExamDatabase đã khởi tạo.
    session_id: mã ca thi.
    matrix: ma trận chương và mức độ.
    seed: hạt giống để tái lập kết quả chọn câu hỏi.
    """
    if not hasattr(db, "get_questions_for_generation"):
        raise ExamGenerationError(
            "Database chưa hỗ trợ lấy ngân hàng câu hỏi."
        )

    questions = db.get_questions_for_generation(session_id)

    if not questions:
        raise ExamGenerationError(
            f"Ca thi '{session_id}' chưa có câu hỏi."
        )

    return generate_exam(
        questions=questions,
        matrix=matrix,
        seed=seed
    )

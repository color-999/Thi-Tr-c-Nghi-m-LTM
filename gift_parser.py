
"""
GIFT Parser - TV2
Đọc câu hỏi trắc nghiệm từ file GIFT và chuyển thành dữ liệu
phù hợp với hàm ExamDatabase.add_question().

Hỗ trợ:
- Câu hỏi một đáp án.
- Câu hỏi nhiều đáp án.
- Câu hỏi có trọng số cho từng đáp án.
- Metadata: chapter, level, points.
- Báo lỗi theo số thứ tự câu hỏi.
"""

import re
from typing import Any


class GiftParseError(Exception):
    """Lỗi khi phân tích nội dung file GIFT."""


class UnsupportedGiftQuestion(Exception):
    """Dạng câu hỏi GIFT chưa hỗ trợ (sẽ bỏ qua và báo rõ)."""


def _strip_comments_and_categories(text: str) -> str:
    """Loại bỏ dòng chú thích (//...) và chỉ thị $CATEGORY: chuẩn GIFT."""
    cleaned_lines: list[str] = []
    for line in text.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("//") or stripped.startswith("$CATEGORY:"):
            cleaned_lines.append("")
            continue
        cleaned_lines.append(line)
    return "\n".join(cleaned_lines)


def _split_questions(text: str) -> tuple[list[str], list[str]]:
    """Tách từng khối câu hỏi GIFT, bỏ qua khối mô tả không có {...} và báo rõ."""
    cleaned = _strip_comments_and_categories(text)
    questions: list[str] = []
    skipped: list[str] = []
    current: list[str] = []
    depth = 0
    escaped = False

    for char in cleaned:
        if escaped:
            current.append(char)
            escaped = False
            continue

        if char == "\\":
            current.append(char)
            escaped = True
            continue

        if char == "{":
            depth += 1

        current.append(char)

        if char == "}":
            depth -= 1

            if depth < 0:
                raise GiftParseError("Xuất hiện dấu } không hợp lệ.")

            if depth == 0:
                block = "".join(current).strip()
                if block:
                    # Nếu trước phần câu hỏi có đoạn mô tả đứng riêng (ngăn bởi dòng trống), tách cảnh báo
                    parts = re.split(r"\n\s*\n+", block)
                    if len(parts) > 1 and "{" not in parts[0]:
                        for desc in parts[:-1]:
                            if desc.strip():
                                skipped.append(f"Bỏ qua khối mô tả không có đáp án: '{desc.strip()[:40]}...'")
                        block = parts[-1].strip()
                    if block:
                        questions.append(block)
                current = []

    if depth != 0:
        raise GiftParseError("Câu hỏi chưa đóng dấu }.")

    leftover = "".join(current).strip()
    if leftover:
        skipped.append(f"Bỏ qua khối văn bản không có phần đáp án {{...}}: '{leftover[:40]}'")

    return questions, skipped



def _unescape(text: str) -> str:
    """Giải mã các ký tự đặc biệt trong GIFT."""
    return (
        text.replace(r"\~", "~")
        .replace(r"\=", "=")
        .replace(r"\#", "#")
        .replace(r"\{", "{")
        .replace(r"\}", "}")
        .replace(r"\\", "\\")
    )


def _extract_metadata(raw: str) -> tuple[str, dict[str, Any]]:
    """
    Đọc metadata tùy chọn trong tiêu đề câu hỏi.

    Ví dụ:
    ::[chapter=Chương 1; level=Dễ; points=2] Tiêu đề::
    """
    metadata = {
        "chapter": "",
        "level": "",
        "points": 1.0,
    }

    match = re.match(r"\s*::(.*?)::", raw, flags=re.DOTALL)
    if not match:
        return raw.strip(), metadata

    title = match.group(1).strip()
    meta_match = re.search(r"\[(.*?)\]", title)

    if meta_match:
        for item in meta_match.group(1).split(";"):
            if "=" not in item:
                continue

            key, value = item.split("=", 1)
            key = key.strip().lower()
            value = value.strip()

            if key == "chapter":
                metadata["chapter"] = value
            elif key == "level":
                metadata["level"] = value
            elif key == "points":
                try:
                    metadata["points"] = float(value)
                except ValueError:
                    raise GiftParseError(
                        f"Điểm câu hỏi không hợp lệ: {value}"
                    )

        title = title.replace(meta_match.group(0), "").strip()

    return title, metadata


def _parse_question(block: str) -> dict[str, Any]:
    """Phân tích một câu hỏi trắc nghiệm GIFT."""

    match = re.search(r"\{(.*)\}", block, flags=re.DOTALL)
    if not match:
        raise UnsupportedGiftQuestion("Không tìm thấy phần đáp án {...}.")

    question_part = block[:match.start()].strip()
    answer_part = match.group(1).strip()

    if not answer_part:
        raise UnsupportedGiftQuestion("Câu hỏi tự luận {} chưa được hỗ trợ.")
    if answer_part.startswith("#"):
        raise UnsupportedGiftQuestion("Câu hỏi điền số {#...} chưa được hỗ trợ.")
    if answer_part.upper() in {"T", "F", "TRUE", "FALSE"}:
        raise UnsupportedGiftQuestion(f"Câu hỏi Đúng/Sai {{{answer_part}}} chưa được hỗ trợ.")
    if "->" in answer_part:
        raise UnsupportedGiftQuestion("Câu hỏi ghép đôi (->) chưa được hỗ trợ.")

    title, metadata = _extract_metadata(question_part)

    # Bỏ phần tiêu đề ::...::, lấy nội dung câu hỏi
    content = re.sub(
        r"^\s*::.*?::",
        "",
        question_part,
        count=1,
        flags=re.DOTALL,
    ).strip()

    if not content:
        content = title

    if not content:
        raise GiftParseError("Nội dung câu hỏi đang bị trống.")

    # Tách đáp án theo ký hiệu = hoặc ~ (loại bỏ ghi chú phản hồi sau dấu # nếu có)
    tokens = re.split(r"(?<!\\)([=~])", answer_part)

    if len(tokens) < 3:
        raise UnsupportedGiftQuestion("Không phải câu trắc nghiệm chuẩn {=đúng ~sai}.")

    options = {}
    correct = []
    weights = {}

    answer_count = 0
    has_weight = False

    for i in range(1, len(tokens), 2):
        marker = tokens[i]
        answer_text = tokens[i + 1].strip()
        if "#" in answer_text:
            answer_text = re.split(r"(?<!\\)#", answer_text, maxsplit=1)[0].strip()

        if not answer_text:
            continue

        weight_match = re.match(
            r"%(-?\d+(?:\.\d+)?)%(.*)",
            answer_text,
            flags=re.DOTALL,
        )

        weight = None
        if weight_match:
            weight = float(weight_match.group(1))
            answer_text = weight_match.group(2).strip()
            has_weight = True

        answer_text = _unescape(answer_text)

        if not answer_text:
            raise GiftParseError("Có đáp án bị trống.")

        label = chr(ord("A") + answer_count)
        options[label] = answer_text
        answer_count += 1

        if marker == "=":
            correct.append(label)
            if weight is not None:
                weights[label] = weight / 100.0
        elif weight is not None:
            weights[label] = weight / 100.0
            if weight > 0:
                correct.append(label)

    if len(options) < 2 and "~" not in answer_part:
        raise UnsupportedGiftQuestion("Câu hỏi điền từ ngắn (chỉ có '=', không có phương án nhiễu '~') chưa hỗ trợ.")

    if not options:
        raise GiftParseError("Câu hỏi chưa có lựa chọn.")

    if not correct:
        raise GiftParseError("Câu hỏi chưa xác định đáp án đúng.")

    if has_weight:
        q_type = "weighted"
    elif len(correct) > 1:
        q_type = "multiple"
    else:
        q_type = "single"

    if has_weight:
        for label in options:
            weights.setdefault(label, 0.0)

    return {
        "content": _unescape(content),
        "options": options,
        "correct": correct,
        "q_type": q_type,
        "chapter": metadata["chapter"],
        "level": metadata["level"],
        "points": metadata["points"],
        "weights": weights if has_weight else None,
    }


def parse_gift_with_report(text: str) -> dict[str, Any]:
    """
    Phân tích nội dung GIFT: bỏ qua các dạng câu chưa hỗ trợ và báo rõ lý do.
    Trả về {"questions": [...], "skipped": [...], "total_blocks": N}.
    """
    if not isinstance(text, str) or not text.strip():
        raise GiftParseError("File GIFT đang trống.")

    blocks, skipped = _split_questions(text)

    if not blocks and not skipped:
        raise GiftParseError("Không tìm thấy câu hỏi nào trong file.")

    result: list[dict[str, Any]] = []
    for index, block in enumerate(blocks, start=1):
        try:
            result.append(_parse_question(block))
        except UnsupportedGiftQuestion as exc:
            skipped.append(f"Câu thứ {index} bị bỏ qua (không hỗ trợ): {exc}")
        except GiftParseError as exc:
            raise GiftParseError(f"Lỗi ở câu hỏi thứ {index}: {exc}") from exc

    if not result:
        detail = "; ".join(skipped) if skipped else "Không có câu trắc nghiệm hợp lệ."
        raise GiftParseError(f"Không trích xuất được câu hỏi hợp lệ nào. Chi tiết: {detail}")

    return {
        "questions": result,
        "skipped": skipped,
        "total_blocks": len(blocks),
    }


def parse_gift(text: str) -> list[dict[str, Any]]:
    """
    Phân tích toàn bộ nội dung GIFT.

    Trả về danh sách câu hỏi hợp lệ (tự động bỏ qua dạng chưa hỗ trợ).
    """
    return parse_gift_with_report(text)["questions"]


def parse_gift_file_with_report(file_path: str) -> dict[str, Any]:
    """Đọc và phân tích trực tiếp file GIFT, trả kèm danh sách câu bị bỏ qua."""
    try:
        with open(file_path, "r", encoding="utf-8-sig") as file:
            content = file.read()
    except OSError as exc:
        raise GiftParseError(f"Không thể đọc file: {exc}") from exc

    return parse_gift_with_report(content)


def parse_gift_file(file_path: str) -> list[dict[str, Any]]:
    """Đọc và phân tích trực tiếp file GIFT."""
    return parse_gift_file_with_report(file_path)["questions"]

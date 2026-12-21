"""텍스트 정리 공용 함수 (순수 함수)

- clean_text: DB에 넣을 문자열에서 괄호·따옴표·가운뎃점 등을 지우고 공백을 하나로 합침
  (예: "바이오·의료(R&D)" → "바이오의료R&D"), 필요하면 최대 길이로 자름
- normalize_for_matching: PLAN_ID 매칭 비교용 키. 특수문자를 공백으로 바꾼 뒤 공백을 모두 제거
  (예: "바이오 의료(R&D)" 와 "바이오의료 R&D" → 둘 다 "바이오의료R&D")
- extract_bracket_text: 본문의 『부처명』 형태에서 부처명을 꺼냄
- table_header_text: 표 첫 행을 이어 붙여 소문자로 만든 "표 종류 판별용" 문자열
- read_text_utf8_or_cp949: 사람이 엑셀로 고칠 수 있는 CSV(대응표, 검토 파일)를 utf-8-sig → cp949 순으로 읽음
"""
import re
from pathlib import Path
from typing import List, Optional, Tuple

# 사람이 고치는 CSV의 인코딩 시도 순서 (엑셀 "CSV UTF-8" → 엑셀 기본 "CSV"(한글 Windows = cp949))
CSV_ENCODINGS = ('utf-8-sig', 'cp949')

# 본문의 『부처명』 패턴
_BRACKET_RE = re.compile(r'『\s*([^』]+)\s*』')


def clean_text(value: str, max_length: int = None):
    """텍스트 정리 - 특수문자 제거 (DB 적재용)"""
    if not value:
        return ""  # None 대신 빈 문자열 반환
    # 특수문자 제거: (), {}, [], <>, 「」, 『』, "', `, ‧ (가운뎃점), · (중점), ∙ (bullet operator) 등
    cleaned = re.sub(r'[(){}\[\]<>「」『』"\'`‧·∙・]', '', value)
    # 연속된 공백을 하나로
    cleaned = re.sub(r'\s+', ' ', cleaned).strip()
    if max_length:
        return cleaned[:max_length]
    return cleaned


def normalize_for_matching(value: str):
    """
    매칭용 텍스트 정규화 - 개선 버전 (정보 손실 최소화)
    - 특수문자 통일
    - 괄호 내용은 제거하지 않고 공백으로 변환 (정보 보존)
    - 공백을 완전히 제거 (매칭 정확도 향상)
    - 접미사는 제거하지 않음 (정보 보존)
    """
    if not value:
        return ""

    # 1. 특수문자를 공백으로 통일 (∙, ·, ・, /, -, 등)
    text = value.replace('∙', ' ').replace('·', ' ').replace('・', ' ')
    text = text.replace('/', ' ').replace('-', ' ')

    # 2. 괄호는 제거하지 않고 공백으로 변환 (내용 보존)
    # 예: "바이오의료(R&D)" → "바이오의료 R&D"
    text = text.replace('(', ' ').replace(')', ' ')
    text = text.replace('[', ' ').replace(']', ' ')
    text = text.replace('{', ' ').replace('}', ' ')
    text = text.replace('「', ' ').replace('」', ' ')
    text = text.replace('『', ' ').replace('』', ' ')

    # 3. 따옴표와 기타 특수문자 제거
    text = text.replace('"', '').replace("'", '').replace('`', '')
    text = text.replace('‧', '').replace('·', '').replace('∙', '')

    # 4.  공백을 완전히 제거 (띄어쓰기 차이로 인한 매칭 실패 방지)
    # "바이오 의료" vs "바이오의료" → 둘 다 "바이오의료"로 통일
    text = text.replace(' ', '')

    # 5. 접미사는 제거하지 않음 (원본 정보 보존)
    # 기존에 접미사를 제거하면서 정보가 손실되었던 문제 해결

    return text


def extract_bracket_text(text: str) -> Optional[str]:
    """본문에서 첫 번째 『...』 안의 문자열(앞뒤 공백 제거) 반환, 없으면 None"""
    bracket_match = _BRACKET_RE.search(text)
    if bracket_match:
        return bracket_match.group(1).strip()
    return None


def read_text_utf8_or_cp949(path) -> Tuple[str, str]:
    """파일 내용과 인코딩 (utf-8-sig → cp949 순으로 시도). 둘 다 실패하면 UnicodeDecodeError"""
    raw = Path(path).read_bytes()
    last_error = None
    for encoding in CSV_ENCODINGS:
        try:
            return raw.decode(encoding), encoding
        except UnicodeDecodeError as e:
            last_error = e
    raise last_error


def table_header_text(rows: List[List]) -> str:
    """표 종류 판별용: 첫 행의 셀을 공백으로 이어 붙여 소문자로"""
    return ' '.join(str(c) for c in rows[0]).lower()

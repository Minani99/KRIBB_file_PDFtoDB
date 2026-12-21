"""추진실적 → TB_PLAN_PERFORMANCE / TB_PLAN_ACHIEVEMENTS 레코드 (순수 함수)

- 성과 표(normalize_performance_rows): 헤더 키워드로 표 종류를 정하고 마지막 행의 정해진 열을 읽음
  특허+논문 → 특허 4지표·논문 4지표 / 기술이전·기술료 → 기술이전 / 국제협력·해외연구자 → 국제협력
  / 학위배출·박사 → 인력양성. 값이 0, '-', 빈칸, 숫자 아님이면 레코드를 만들지 않음
- 본문 정성 실적(extract_qualitative_achievements): '추진실적'/'주요성과' 뒤 문단에서
  '•', '-', 숫자 등으로 시작하는 줄을 1건씩 PERFORMANCE_TYPE='정성적실적'으로
  (두 패턴이 같은 문단에 모두 맞을 수 있어 한 번 호출 안에서 같은 줄은 1번만, 처음 나온 순서대로)
- 대표성과(extract_key_achievements): '① 대표성과' ~ 다음 ②/③ 사이를 '○' 단위로 나눠
  '○' 기호를 뗀 뒤 10자 넘는 항목만 TB_PLAN_ACHIEVEMENTS로 (ACHIEVEMENT_ORDER = 실제로 담긴 순번 1, 2, 3...)
"""
import re
from typing import Dict, Iterable, List, Tuple


def append_indicator_values(normalized: List[Dict], data_row: List, indicators: Iterable[Tuple[str, int, str]],
                            performance_type: str, plan_id: str, year: int, original_text: str) -> None:
    """
    성과 테이블 데이터 행에서 지표별 값을 읽어 레코드로 추가 (값이 0보다 클 때만)

    Args:
        indicators: [(CATEGORY, 열 인덱스, 단위), ...]
    """
    for category, idx, unit in indicators:
        if idx < len(data_row):
            try:
                val_str = str(data_row[idx]).replace(',', '').strip()
                if val_str and val_str != '-':
                    val = float(val_str)
                    if val > 0:
                        normalized.append({
                            'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
                            'PERFORMANCE_YEAR': year,
                            'PERFORMANCE_TYPE': performance_type,
                            'CATEGORY': category,
                            'VALUE': val,
                            'UNIT': unit,
                            'ORIGINAL_TEXT': original_text
                        })
            except (ValueError, TypeError):
                pass


def normalize_performance_rows(rows: List[List], plan_id: str, year: int) -> List[Dict]:
    """성과 테이블 정규화 - PLAN_ID만 사용 (year: 실적연도)"""
    normalized = []

    if not rows or len(rows) < 2:
        return []

    # 테이블 타입 감지
    header_text = ' '.join(str(c) for c in rows[0]).lower()
    original_text = str(rows)[:4000]

    def add(indicators, performance_type):
        append_indicator_values(normalized, rows[-1], indicators,
                                performance_type, plan_id, year, original_text)

    # 1. 특허/논문 복합 테이블
    if '특허성과' in header_text and '논문성과' in header_text:
        if len(rows) >= 4:
            # 특허 데이터
            add([('국내출원', 0, '건'), ('국내등록', 1, '건'), ('국외출원', 2, '건'), ('국외등록', 3, '건')], '특허')
            # 논문 데이터
            add([('IF20이상', 4, '편'), ('IF10이상', 5, '편'), ('SCIE', 6, '편'), ('비SCIE', 7, '편')], '논문')

    # 2. 기술이전 테이블
    elif '기술이전' in header_text or '기술료' in header_text:
        if len(rows) >= 3:
            add([('기술지도', 0, '건'), ('기술이전', 1, '건'), ('기술료', 3, '백만원')], '기술이전')

    # 3. 국제협력 테이블
    elif '국제협력' in header_text or '해외연구자' in header_text:
        if len(rows) >= 3:
            add([('해외연구자유치', 0, '명'), ('국내연구자파견', 1, '명'), ('국제학술회의개최', 2, '건')], '국제협력')

    # 4. 인력양성 테이블
    elif '학위배출' in header_text or '박사' in header_text:
        if len(rows) >= 3:
            add([('박사배출', 0, '명'), ('석사배출', 1, '명'), ('연구과제참여인력', 4, '명')], '인력양성')

    return normalized


def extract_qualitative_achievements(full_text: str, plan_id: str, year: int) -> List[Dict]:
    """정성적 성과 추출 (텍스트 기반)"""
    normalized = []
    seen = set()  # 이미 담은 ORIGINAL_TEXT (두 패턴이 같은 문단을 모두 잡는 경우 중복 방지)

    # "추진실적", "주요성과" 섹션 찾기
    patterns = [
        r'(?:추진실적|주요성과)\s*[:\n]?\s*(.*?)(?=\n\n|$|\(2\)|②)',
        r'○\s*(?:추진실적|주요성과)\s*(.*?)(?=○|$)',
    ]

    for pattern in patterns:
        matches = re.findall(pattern, full_text, re.DOTALL)
        for match in matches:
            content = match.strip()
            if len(content) > 10:  # 최소 길이 체크
                # 줄바꿈으로 분리하여 여러 항목 추출
                items = [item.strip() for item in content.split('\n') if item.strip()]

                for item in items:
                    # 불릿 포인트나 숫자로 시작하는 항목
                    if re.match(r'^[•\-\d).]\s*', item):
                        original_text = item[:4000]
                        if original_text in seen:
                            continue
                        seen.add(original_text)
                        normalized.append({
                            'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
                            'PERFORMANCE_YEAR': year,
                            'PERFORMANCE_TYPE': '정성적실적',
                            'CATEGORY': '추진실적',
                            'VALUE': None,
                            'UNIT': None,
                            'ORIGINAL_TEXT': original_text
                        })

    return normalized


def extract_key_achievements(full_text: str, plan_id: str, year: int) -> List[Dict]:
    """대표성과 추출 - TB_PLAN_ACHIEVEMENTS용 (year: 실적연도)"""
    achievements = []

    # "① 대표성과" 섹션 찾기
    match = re.search(r'①\s*대표성과(.*?)(?:②|③|\(2\)|\(3\)|$)', full_text, re.DOTALL)
    if not match:
        return achievements

    achievement_text = match.group(1).strip()

    # "○" 기호로 개별 성과 분리
    individual_achievements = re.split(r'\n○\s+', achievement_text)

    for achievement in individual_achievements:
        # 첫 항목은 split 구분자 앞이라 '○ ' 접두가 남아 있으므로 제거
        achievement = re.sub(r'^○\s*', '', achievement.strip())
        if achievement and len(achievement) > 10:  # 최소 길이 체크
            achievements.append({
                'PLAN_ID': plan_id,
                'ACHIEVEMENT_YEAR': year,
                'ACHIEVEMENT_ORDER': len(achievements) + 1,  # 짧아서 건너뛴 항목은 순번에서 빠짐
                'DESCRIPTION': achievement[:4000]  # VARCHAR2(4000) 제한
            })

    return achievements

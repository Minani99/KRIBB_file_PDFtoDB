"""사업비 표 → TB_PLAN_BUDGET 레코드 (순수 함수)

- 입력: '사업비/예산' 표의 행 목록. 첫 행(헤더)의 셀에서 연도(20XX)와 '실적'/'계획'을 읽어
  "어느 열이 몇 년도 실적/계획인지" 정함 (연도 열이 하나도 없으면 빈 결과)
- 각 데이터 행의 '구분' 열(헤더에 '구분'이 없으면 3번째 열)로 재원을 판별:
  정부/국비 → GOV, 민간 → PRIVATE, 지방 → LOCAL, 그 외 → ETC. 소계/합계/총계 행은 제외
- 같은 (연도, 실적/계획)끼리 재원별 금액을 합산해 1건의 레코드로 만듦
  (0 이하, '-', 숫자가 아닌 칸은 무시. 금액 단위는 표 그대로 - 보통 백만원)
- 출력 컬럼: PLAN_ID, BUDGET_YEAR, CATEGORY, TOTAL/GOV/PRIVATE/LOCAL/ETC_AMOUNT, PERFORM_PRC, PLAN_PRC
"""
import re
from typing import Dict, List


def parse_year_columns(first_row: List) -> Dict[int, tuple]:
    """헤더 행에서 {열 인덱스: (연도, '실적'|'계획')} 추출 (연도가 없는 열은 제외)"""
    year_columns = {}  # {컬럼 인덱스: (연도, 실적/계획)}

    for col_idx, cell in enumerate(first_row):
        cell_str = str(cell).strip()
        lines = cell_str.split('\n')
        year = None
        category = '계획'

        for line in lines:
            line = line.strip()
            year_match = re.search(r'(20\d{2})', line)
            if year_match:
                year = int(year_match.group(1))
            if '실적' in line:
                category = '실적'
            elif '계획' in line:
                category = '계획'

        if year:
            year_columns[col_idx] = (year, category)

    return year_columns


def budget_type_key(budget_type_text: str) -> str:
    """'구분' 셀 문자열 → 재원 키 ('gov' | 'private' | 'local' | 'etc')"""
    if '정부' in budget_type_text or '국비' in budget_type_text:
        return 'gov'
    elif '민간' in budget_type_text:
        return 'private'
    elif '지방' in budget_type_text:
        return 'local'
    return 'etc'


def normalize_budget_rows(rows: List[List], plan_id: str) -> List[Dict]:
    """예산 데이터 정규화 - Oracle TB_PLAN_BUDGET 스키마에 맞춤"""
    normalized = []

    if not rows or len(rows) < 2:
        return []

    # 1단계: 연도 컬럼 파싱
    first_row = rows[0]
    year_columns = parse_year_columns(first_row)

    if not year_columns:
        return []

    # 2단계: 예산 타입별로 금액 집계 (연도별로 그룹화)
    budget_by_year = {}  # {(year, category): {gov: amount, private: amount, ...}}

    # 예산 타입 열 위치 (헤더의 "구분" 열, 없으면 보통 3번째 컬럼)
    budget_type_col_idx = 2
    for idx, cell in enumerate(first_row):
        if '구 분' in str(cell) or '구분' in str(cell):
            budget_type_col_idx = idx
            break

    for row in rows[1:]:
        if not any(cell for cell in row if cell and str(cell).strip()):
            continue

        if budget_type_col_idx >= len(row):
            continue

        budget_type_text = str(row[budget_type_col_idx]).strip()

        # 스킵 키워드
        if any(kw in budget_type_text for kw in ['소계', '합계', '총계', '사업명', '구분']):
            continue

        # 예산 타입 매핑
        type_key = budget_type_key(budget_type_text)

        # 각 연도 컬럼의 금액 추출
        for col_idx, (year, category) in year_columns.items():
            if col_idx >= len(row):
                continue

            cell_str = str(row[col_idx]).strip()
            if not cell_str or cell_str in ['-', '', 'nan']:
                continue

            try:
                amount = float(cell_str.replace(',', '').replace('백만원', '').strip().split('\n')[0])
                if amount <= 0:
                    continue

                key = (year, category)
                if key not in budget_by_year:
                    budget_by_year[key] = {'gov': 0, 'private': 0, 'local': 0, 'etc': 0}
                budget_by_year[key][type_key] += amount

            except (ValueError, TypeError):
                continue

    # 3단계: Oracle 스키마에 맞게 레코드 생성
    for (year, category), amounts in budget_by_year.items():
        total = amounts['gov'] + amounts['private'] + amounts['local'] + amounts['etc']

        record = {
            'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
            'BUDGET_YEAR': year,
            'CATEGORY': category,
            'TOTAL_AMOUNT': total if total > 0 else None,
            'GOV_AMOUNT': amounts['gov'] if amounts['gov'] > 0 else None,
            'PRIVATE_AMOUNT': amounts['private'] if amounts['private'] > 0 else None,
            'LOCAL_AMOUNT': amounts['local'] if amounts['local'] > 0 else None,
            'ETC_AMOUNT': amounts['etc'] if amounts['etc'] > 0 else None,
            'PERFORM_PRC': total if category == '실적' else None,
            'PLAN_PRC': total if category == '계획' else None
        }
        normalized.append(record)

    return normalized

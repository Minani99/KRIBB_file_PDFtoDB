"""추진일정 표 → TB_PLAN_SCHEDULE 레코드 (순수 함수)

- 입력: 일정 표의 한 행 = (추진기간 period, 추진내용 task, 세부일정 detail). 헤더 행은 iter_schedule_rows가 거름
- task+detail을 '•' 기준으로 항목별로 나누고, 항목마다 날짜를 정함
  1순위: 본문 날짜 "'24.1월~3월" / "1월~12월" / "2024.3~11" / "24년 2월" (월이 1~12 밖이면 다음 패턴)
  2순위: period의 분기 "2/4분기", "1/4분기 ~ 3/4분기"(분기마다 1건), "연중"(1~4분기)
  그 외: 계획연도 연중(1/1~12/31)
- 출력 컬럼: PLAN_ID, SCHEDULE_YEAR, QUARTER, TASK_NAME('•' 첫 줄), TASK_CONTENT, START_DATE, END_DATE
"""
import calendar
import re
from typing import Dict, Iterator, List, Optional, Tuple

# 일정 표의 헤더성 period 값 (레코드로 만들지 않음)
_HEADER_PERIODS = ['구분', '추진일정', '추진사항', '항목', '주요내용']


def iter_schedule_rows(rows: List[List]) -> Iterator[Tuple[str, str, str]]:
    """일정 표의 데이터 행(헤더 제외)에서 (period, task, detail) 문자열을 차례로 반환"""
    for row in rows[1:]:
        if len(row) >= 2:
            period = str(row[0]).strip()
            task = str(row[1]).strip() if len(row) > 1 else ""
            detail = str(row[2]).strip() if len(row) > 2 else ""

            if period and '구분' not in period:
                yield period, task, detail


def quarter_end_date(year: int, quarter: int) -> str:
    """분기 마지막 날 'YYYY-MM-DD'"""
    month_end = quarter * 3
    return f"{year}-{month_end:02d}-{[31,30,30,31][quarter-1]:02d}"


def _is_valid(start_month: int, end_month: int) -> bool:
    """월이 1~12 범위인지
    (예: 'IF 12.5~15' 같은 수치를 2012년 5~15월로 오인해 calendar 오류가 나는 것 방지)"""
    return 1 <= start_month <= 12 and 1 <= end_month <= 12


def extract_month_range(text: str, default_year: int) -> Optional[Tuple[int, int, int]]:
    """
    세부일정에서 실제 날짜 추출 → (연도, 시작월, 종료월) 또는 None:
    - '20.1월~12월
    - 1월~3월           (연도가 없으면 default_year)
    - 21년 1월
    월이 1~12 범위를 벗어나면 그 패턴은 매칭 실패로 보고 다음 패턴으로 넘어감
    """
    # 패턴 1: "'20.1월~12월", "'21.1월~3월"
    match1 = re.search(r"'(\d{2})\.(\d+)월\s*[~\-]\s*(\d+)월", text)
    if match1:
        year_short = int(match1.group(1))
        start_month = int(match1.group(2))
        end_month = int(match1.group(3))
        full_year = 2000 + year_short
        if _is_valid(start_month, end_month):
            return (full_year, start_month, end_month)

    # 패턴 2: "1월~12월", "1월 ~ 3월"
    match2 = re.search(r'(\d+)월\s*[~\-]\s*(\d+)월', text)
    if match2:
        start_month = int(match2.group(1))
        end_month = int(match2.group(2))
        if _is_valid(start_month, end_month):
            return (default_year, start_month, end_month)

    # 패턴 3: "'20.1~12", "2020.1~12"
    match3 = re.search(r"'?(\d{2,4})\.(\d+)\s*[~\-]\s*(\d+)", text)
    if match3:
        year_str = match3.group(1)
        full_year = 2000 + int(year_str) if len(year_str) == 2 else int(year_str)
        start_month = int(match3.group(2))
        end_month = int(match3.group(3))
        if _is_valid(start_month, end_month):
            return (full_year, start_month, end_month)

    # 패턴 4: "21년 1월" (단일 월)
    match4 = re.search(r'(\d{2})년\s*(\d+)월', text)
    if match4:
        year_short = int(match4.group(1))
        month = int(match4.group(2))
        full_year = 2000 + year_short
        if _is_valid(month, month):
            return (full_year, month, month)

    return None


def extract_quarters(period_text: str) -> List[int]:
    """period 문자열 → 분기 번호 목록 ('2/4분기 ~ 3/4분기' → [2, 3], '연중' → [1, 2, 3, 4])"""
    quarters = []
    if '~' in period_text and '분기' in period_text:
        quarter_match = re.search(r'(\d)/4\s*분기\s*~\s*(\d)/4\s*분기', period_text)
        if quarter_match:
            start_q = int(quarter_match.group(1))
            end_q = int(quarter_match.group(2))
            quarters = list(range(start_q, end_q + 1))
    elif '연중' in period_text:
        quarters = [1, 2, 3, 4]
    elif '분기' in period_text:
        quarter_match = re.search(r'(\d)/4\s*분기', period_text)
        if quarter_match:
            quarters = [int(quarter_match.group(1))]
    return quarters


def split_task_items(task: str, detail: str) -> List[str]:
    """task와 detail을 합쳐 '•' 기준 개별 항목으로 분리 ('•'가 없으면 통째로 1개)"""
    #  task와 detail을 합쳐서 전체 텍스트로 처리
    full_task_text = f"{task}\n{detail}" if detail else task

    # task를 개별 항목으로 분리
    task_items = []
    if '•' in full_task_text:
        parts = full_task_text.split('•')
        for part in parts:
            part = part.strip()
            if part:
                task_items.append('• ' + part)
    else:
        task_items = [full_task_text]
    return task_items


def normalize_schedule_row(period: str, task: str, detail: str, plan_id: str, year: int) -> List[Dict]:
    """일정 데이터 정규화 - 세부일정(task/detail)에서 실제 날짜 추출 (year: 계획연도)"""
    normalized = []

    if not period or not task or period in _HEADER_PERIODS:
        return []

    for task_item in split_task_items(task, detail):
        task_item = task_item.strip()
        if not task_item:
            continue

        task_category = ""
        if '•' in task_item:
            first_line = task_item.split('\n')[0].replace('•', '').strip()
            task_category = first_line

        #  1순위: 세부일정에서 실제 날짜 추출
        month_info = extract_month_range(task_item, year)

        if month_info:
            parsed_year, start_month, end_month = month_info
            last_day = calendar.monthrange(parsed_year, end_month)[1]

            record = {
                'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
                'SCHEDULE_YEAR': parsed_year,
                'QUARTER': f"{start_month}월~{end_month}월",
                'TASK_NAME': task_category[:768] if task_category else None,
                'TASK_CONTENT': task_item[:4000] if task_item else None,
                'START_DATE': f"{parsed_year}-{start_month:02d}-01",
                'END_DATE': f"{parsed_year}-{end_month:02d}-{last_day:02d}"
            }
            normalized.append(record)
        else:
            #  2순위: period의 분기로 대체
            quarters = extract_quarters(period)

            if quarters:
                for quarter in quarters:
                    record = {
                        'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
                        'SCHEDULE_YEAR': year,
                        'QUARTER': f"{quarter}/4분기",
                        'TASK_NAME': task_category[:768] if task_category else None,
                        'TASK_CONTENT': task_item[:4000] if task_item else None,
                        'START_DATE': f"{year}-{(quarter-1)*3+1:02d}-01",
                        'END_DATE': quarter_end_date(year, quarter)
                    }
                    normalized.append(record)
            else:
                record = {
                    'PLAN_ID': plan_id,  #  매칭된 PLAN_ID 사용
                    'SCHEDULE_YEAR': year,
                    'QUARTER': '연중',
                    'TASK_NAME': task_category[:768] if task_category else None,
                    'TASK_CONTENT': task_item[:4000] if task_item else None,
                    'START_DATE': f"{year}-01-01",
                    'END_DATE': f"{year}-12-31"
                }
                normalized.append(record)

    return normalized

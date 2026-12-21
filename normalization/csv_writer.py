"""정규화 결과 → CSV 6종 저장, TB_PLAN_DATA 집계, 통계 출력

- 컬럼 상수: 각 CSV의 열 순서 (= DB 테이블 컬럼). 하위 테이블은 PLAN_ID가 첫 열
- aggregate_plan_data_fields: 하위 테이블 → TB_PLAN_DATA 합계 칸 채우기
  TB_PLAN_BUDGET 합산 → TOTAL/CUR_RESPRC(_GOV/_CIV), PERFORM_PRC, PLAN_PRC, RESPERIOD(최소~최대 연도)
  TB_PLAN_SCHEDULE의 최소 START_DATE/최대 END_DATE → BIZ_SDT/BIZ_EDT
- write_all_csv: TB_PLAN_DATA/BUDGET/SCHEDULE/PERFORMANCE/ACHIEVEMENTS + raw_data(감사용) 저장
  0건이어도 헤더만 있는 파일을 써서 이전 실행 결과가 남지 않게 함. '_'로 시작하는 내부 키는 제외
"""
import csv
import logging
from pathlib import Path
from typing import Any, Dict, List

logger = logging.getLogger(__name__)

# TB_PLAN_DATA CSV 컬럼 (overview.new_plan_record의 레코드 키 순서와 동일, '_' 내부 키 제외)
# 레코드가 0건일 때도 같은 헤더로 CSV를 쓰기 위해 사용
PLAN_DATA_COLUMNS = [
    'PLAN_ID', 'YEAR', 'NUM', 'NATION_ORGAN_NM', 'BIZ_NM', 'DETAIL_BIZ_NM',
    'BIZ_TYPE', 'AREA', 'REP_FLD', 'BIOLOGY_WEI', 'RED_WEI', 'GREEN_WEI',
    'WHITE_WEI', 'FUSION_WEI', 'LEAD_ORGAN_NM', 'MNG_ORGAN_NM', 'BIZ_SDT',
    'BIZ_EDT', 'RESPERIOD', 'CUR_RESPERIOD', 'TOTAL_RESPRC', 'TOTAL_RESPRC_GOV',
    'TOTAL_RESPRC_CIV', 'CUR_RESPRC', 'CUR_RESPRC_GOV', 'CUR_RESPRC_CIV',
    'LAST_GOAL', 'BIZ_CONTENTS', 'BIZ_CONTENTS_KEYWORD', 'REGUL_WEI', 'WEI',
    'PERFORM_PRC', 'PLAN_PRC',
]

# 하위 테이블 CSV 컬럼
BUDGET_COLUMNS = ['PLAN_ID', 'BUDGET_YEAR', 'CATEGORY', 'TOTAL_AMOUNT',
                  'GOV_AMOUNT', 'PRIVATE_AMOUNT', 'LOCAL_AMOUNT', 'ETC_AMOUNT',
                  'PERFORM_PRC', 'PLAN_PRC']
SCHEDULE_COLUMNS = ['PLAN_ID', 'SCHEDULE_YEAR', 'QUARTER', 'TASK_NAME',
                    'TASK_CONTENT', 'START_DATE', 'END_DATE']
PERFORMANCE_COLUMNS = ['PLAN_ID', 'PERFORMANCE_YEAR', 'PERFORMANCE_TYPE', 'CATEGORY',
                       'INDICATOR_NAME', 'TARGET_VALUE', 'ACTUAL_VALUE', 'UNIT',
                       'ORIGINAL_TEXT', 'VALUE']
ACHIEVEMENT_COLUMNS = ['PLAN_ID', 'ACHIEVEMENT_YEAR', 'ACHIEVEMENT_ORDER', 'ACHIEVEMENT_TYPE',
                       'TITLE', 'DESCRIPTION', 'PAGE_NUMBER']
RAW_DATA_COLUMNS = ['id', 'data_type', 'data_year', 'raw_content',
                    'page_number', 'table_index', 'created_at']


def group_by_plan_id(records: List[Dict]) -> Dict[Any, List[Dict]]:
    """레코드를 PLAN_ID별로 묶음 (각 그룹 안의 순서는 원래 순서 유지)"""
    grouped: Dict[Any, List[Dict]] = {}
    for record in records:
        grouped.setdefault(record['PLAN_ID'], []).append(record)
    return grouped


def aggregate_plan_data_fields(plan_data_records: List[Dict], budgets: List[Dict],
                               schedules: List[Dict]) -> None:
    """
    하위 테이블(BUDGET, SCHEDULE)에서 계산한 데이터를 TB_PLAN_DATA 집계 필드에 채우기 (제자리 수정)
    - RESPERIOD, CUR_RESPERIOD (연구기간)
    - BIZ_SDT, BIZ_EDT (사업 시작일/종료일)
    - TOTAL_RESPRC, TOTAL_RESPRC_GOV, TOTAL_RESPRC_CIV (총 연구비)
    - CUR_RESPRC, CUR_RESPRC_GOV, CUR_RESPRC_CIV (당해연도 연구비)
    - PERFORM_PRC, PLAN_PRC (실적/계획 비용)
    """
    logger.info("TB_PLAN_DATA 집계 필드 계산 중...")

    # PLAN_ID별로 한 번만 그룹핑 (원래 순서 유지)
    budgets_by_plan = group_by_plan_id(budgets)
    schedules_by_plan = group_by_plan_id(schedules)

    for plan_data in plan_data_records:
        plan_id = plan_data['PLAN_ID']
        doc_year = plan_data['YEAR']

        # ============================================================
        # 1. 예산 데이터로부터 집계 (TB_PLAN_BUDGET)
        # ============================================================
        plan_budgets = budgets_by_plan.get(plan_id, [])

        if plan_budgets:
            # 총 연구비 집계 (모든 연도 합산)
            total_gov = sum(b.get('GOV_AMOUNT') or 0 for b in plan_budgets)
            total_private = sum(b.get('PRIVATE_AMOUNT') or 0 for b in plan_budgets)
            total_local = sum(b.get('LOCAL_AMOUNT') or 0 for b in plan_budgets)
            total_etc = sum(b.get('ETC_AMOUNT') or 0 for b in plan_budgets)
            total_all = total_gov + total_private + total_local + total_etc

            plan_data['TOTAL_RESPRC'] = f"{total_all:,.0f}" if total_all > 0 else None
            plan_data['TOTAL_RESPRC_GOV'] = total_gov if total_gov > 0 else None
            plan_data['TOTAL_RESPRC_CIV'] = total_private if total_private > 0 else None

            # 당해연도 연구비 집계 (문서 연도만)
            cur_year_budgets = [b for b in plan_budgets if b.get('BUDGET_YEAR') == doc_year]
            cur_gov = sum(b.get('GOV_AMOUNT') or 0 for b in cur_year_budgets)
            cur_private = sum(b.get('PRIVATE_AMOUNT') or 0 for b in cur_year_budgets)
            cur_local = sum(b.get('LOCAL_AMOUNT') or 0 for b in cur_year_budgets)
            cur_etc = sum(b.get('ETC_AMOUNT') or 0 for b in cur_year_budgets)
            cur_all = cur_gov + cur_private + cur_local + cur_etc

            plan_data['CUR_RESPRC'] = f"{cur_all:,.0f}" if cur_all > 0 else None
            plan_data['CUR_RESPRC_GOV'] = cur_gov if cur_gov > 0 else None
            plan_data['CUR_RESPRC_CIV'] = cur_private if cur_private > 0 else None

            # 실적 비용 (실적 연도 합산)
            perform_budgets = [b for b in plan_budgets if b.get('CATEGORY') == '실적']
            perform_total = sum(b.get('TOTAL_AMOUNT') or 0 for b in perform_budgets)
            plan_data['PERFORM_PRC'] = perform_total if perform_total > 0 else None

            # 계획 비용 (계획 연도 합산)
            plan_budgets_only = [b for b in plan_budgets if b.get('CATEGORY') == '계획']
            plan_total = sum(b.get('TOTAL_AMOUNT') or 0 for b in plan_budgets_only)
            plan_data['PLAN_PRC'] = plan_total if plan_total > 0 else None

            # 연구기간 계산 (예산 테이블의 최소~최대 연도)
            all_years = [b['BUDGET_YEAR'] for b in plan_budgets if b.get('BUDGET_YEAR')]
            if all_years:
                min_year = min(all_years)
                max_year = max(all_years)
                plan_data['RESPERIOD'] = f"{min_year}~{max_year}"

                # 당해연도 연구기간 (문서 연도만)
                if doc_year in all_years:
                    plan_data['CUR_RESPERIOD'] = f"{doc_year}"

        # ============================================================
        # 2. 일정 데이터로부터 사업 시작일/종료일 (TB_PLAN_SCHEDULE)
        # ============================================================
        plan_schedules = schedules_by_plan.get(plan_id, [])

        if plan_schedules:
            # START_DATE가 있는 레코드에서 최소값
            start_dates = [s.get('START_DATE') for s in plan_schedules if s.get('START_DATE')]
            if start_dates:
                plan_data['BIZ_SDT'] = min(start_dates)

            # END_DATE가 있는 레코드에서 최대값
            end_dates = [s.get('END_DATE') for s in plan_schedules if s.get('END_DATE')]
            if end_dates:
                plan_data['BIZ_EDT'] = max(end_dates)

    logger.info(" TB_PLAN_DATA 집계 완료")


def write_csv(csv_path: Path, fieldnames: List[str], records: List[Dict]) -> None:
    """CSV 저장 (0건이어도 헤더만 있는 파일을 써서 이전 실행 결과가 남지 않게 함)"""
    with open(csv_path, 'w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(records)
    logger.info(f" {csv_path.name} 저장 ({len(records)}건)")


def write_all_csv(output_dir: Path, data: Dict[str, List[Dict]]) -> None:
    """정규화 결과(data)를 테이블별 CSV로 저장 (집계는 호출 전에 끝나 있어야 함)"""
    # TB_PLAN_DATA (회사 기존 컬럼, '_'로 시작하는 내부 키 제외)
    if data['plan_data']:
        plan_fieldnames = [k for k in data['plan_data'][0].keys() if not k.startswith('_')]
    else:
        plan_fieldnames = list(PLAN_DATA_COLUMNS)
    plan_rows = [{k: v for k, v in record.items() if not k.startswith('_')}
                 for record in data['plan_data']]
    write_csv(output_dir / "TB_PLAN_DATA.csv", plan_fieldnames, plan_rows)

    # 하위 테이블 (PLAN_ID를 첫 번째 컬럼으로)
    write_csv(output_dir / "TB_PLAN_BUDGET.csv", BUDGET_COLUMNS, data['budgets'])
    write_csv(output_dir / "TB_PLAN_SCHEDULE.csv", SCHEDULE_COLUMNS, data['schedules'])
    write_csv(output_dir / "TB_PLAN_PERFORMANCE.csv", PERFORMANCE_COLUMNS, data['performances'])
    write_csv(output_dir / "TB_PLAN_ACHIEVEMENTS.csv", ACHIEVEMENT_COLUMNS, data['achievements'])

    # 원본 데이터 (감사용, DB 적재 안함)
    write_csv(output_dir / "raw_data.csv", RAW_DATA_COLUMNS, data['raw_data'])


def print_statistics(data: Dict[str, List[Dict]], validation_stats: Dict[str, Any]) -> None:
    """통계 출력"""
    print("\n" + "="*80)
    print("정부 표준 정규화 완료 (TB_PLAN_DATA + 하위 테이블)")
    print("="*80)

    print(f"\n내역사업 (TB_PLAN_DATA): {len(data['plan_data'])}개")
    for plan_data in data['plan_data'][:10]:  # 처음 10개만 표시
        print(f"  - {plan_data['BIZ_NM']} (PLAN_ID: {plan_data['PLAN_ID']})")
    if len(data['plan_data']) > 10:
        print(f"  ... 외 {len(data['plan_data']) - 10}개")

    print(f"\nOracle 테이블별 데이터 통계:")
    print(f"  TB_PLAN_DATA:        {len(data['plan_data'])}건")
    print(f"  TB_PLAN_BUDGET:      {len(data['budgets'])}건")
    print(f"  TB_PLAN_SCHEDULE:    {len(data['schedules'])}건")
    print(f"  TB_PLAN_PERFORMANCE: {len(data['performances'])}건")
    print(f"  TB_PLAN_ACHIEVEMENTS: {len(data['achievements'])}건")
    print(f"  raw_data (감사용):    {len(data['raw_data'])}건")

    errors = validation_stats['errors']
    if errors:
        print(f"\n⚠️ 오류로 건너뛴 페이지: {len(errors)}개")
        for page_num, message in errors[:10]:
            print(f"  - 페이지 {page_num}: {message}")
        if len(errors) > 10:
            print(f"  ... 외 {len(errors) - 10}개")

    print("="*80 + "\n")
